"""Regression tests for the independent SMART and VALCAP response pipelines."""
import json
import os
import re
import tempfile
from unittest.mock import patch

import app as app_module


def _write_profiles(path):
    row = {field: "" for field in app_module.PROFILE_FIELDS}
    row.update({
        "profile_id": "TEST001",
        "name": "Test",
        "surname": "Child",
        "dob": "2021-01-01",
        "gender": "Female",
        "school": "Test School",
    })
    app_module.write_dict_list_to_csv(path, [row], app_module.PROFILE_FIELDS)


def test_smart_and_valcap_never_share_answers():
    """Saving one instrument must neither populate nor overwrite the other."""
    with tempfile.TemporaryDirectory() as directory:
        originals = {
            name: getattr(app_module, name)
            for name in (
                "PROFILE_CSV", "RESPONSE_CSV", "RESPONSE_HISTORY_CSV",
                "VALCAP_RESPONSE_CSV", "PROFILE_XLSX", "RESPONSE_XLSX",
                "VALCAP_RESPONSE_XLSX", "RESPONSE_SAVE_AUDIT_CSV",
            )
        }
        try:
            for name, filename in {
                "PROFILE_CSV": "profiles.csv",
                "RESPONSE_CSV": "smart.csv",
                "RESPONSE_HISTORY_CSV": "smart_history.csv",
                "VALCAP_RESPONSE_CSV": "valcap.csv",
                "PROFILE_XLSX": "profiles.xlsx",
                "RESPONSE_XLSX": "smart.xlsx",
                "VALCAP_RESPONSE_XLSX": "valcap.xlsx",
                "RESPONSE_SAVE_AUDIT_CSV": "smart_audit.csv",
            }.items():
                setattr(app_module, name, os.path.join(directory, filename))
            _write_profiles(app_module.PROFILE_CSV)

            client = app_module.app.test_client()
            with client.session_transaction() as session:
                session["profile_id"] = "TEST001"
                session["investigator_logged_in"] = True
                session["investigator_username"] = "tester"

            smart = client.post("/form", data={
                "submit_action": "save_progress",
                "masimo_device_model": "smart-only-device",
                "clinical_symptoms": "Fatigue",
            })
            assert smart.status_code == 302
            smart_rows = app_module.read_csv_as_dict_list(app_module.RESPONSE_CSV)
            assert smart_rows[0]["masimo_device_model"] == "smart-only-device"
            assert app_module.read_csv_as_dict_list(app_module.VALCAP_RESPONSE_CSV) == []

            valcap = client.post("/valcap", data={
                "submit_action": "save_progress",
                "height_cms": "101",
                "hb_previously_tested": "Yes",
            })
            assert valcap.status_code == 302
            valcap_rows = app_module.read_csv_as_dict_list(app_module.VALCAP_RESPONSE_CSV)
            assert valcap_rows[0]["hb_previously_tested"] == "Yes"
            assert valcap_rows[0]["masimo_device_model"] == ""
            assert app_module.read_csv_as_dict_list(app_module.RESPONSE_CSV)[0]["masimo_device_model"] == "smart-only-device"

            reopened_smart = client.get("/form")
            reopened_valcap = client.get("/valcap")
            assert b"smart-only-device" in reopened_smart.data
            assert b"smart-only-device" not in reopened_valcap.data
        finally:
            for name, value in originals.items():
                setattr(app_module, name, value)


def test_every_smart_form_question_has_a_storage_column():
    """A new SMART input cannot silently disappear from reloads or exports."""
    template_path = os.path.join(os.path.dirname(__file__), "templates", "form.html")
    with open(template_path, encoding="utf-8") as template_file:
        template = template_file.read()
    form_markup = template.split("<form", 1)[1].split("</form>", 1)[0]
    names = set(re.findall(r'name="([^"]+)"', form_markup)) - {"submit_action"}
    names.remove("freq_{{ item }}")
    names.update({
        "freq_green_leafy", "freq_jaggery", "freq_dates", "freq_eggs",
        "freq_meat", "freq_fruits",
    })
    assert names <= set(app_module.RESPONSE_FIELDS), sorted(names - set(app_module.RESPONSE_FIELDS))


def test_history_append_uses_one_supabase_insert():
    response_row = {"response_id": "response-123", "profile_id": "TEST001"}

    with patch.object(app_module, "supabase_collection_enabled", return_value=True), \
            patch.object(app_module.supabase_storage, "append_record") as append_record, \
            patch.object(app_module, "read_csv_as_dict_list", side_effect=AssertionError("history was read")), \
            patch.object(app_module, "write_dict_list_to_csv", side_effect=AssertionError("collection was replaced")):
        app_module.append_response_history_row(response_row)

    append_record.assert_called_once_with(
        os.path.basename(app_module.RESPONSE_HISTORY_CSV),
        "response-123",
        response_row,
    )


def test_profile_save_appends_without_replacing_collection():
    profile_row = {field: "" for field in app_module.PROFILE_FIELDS}
    profile_row.update({"profile_id": "TEST001", "name": "Test"})
    with patch.object(app_module, "supabase_collection_enabled", return_value=True), \
            patch.object(app_module.supabase_storage, "append_record") as append_record, \
            patch.object(app_module, "write_dict_list_to_csv", side_effect=AssertionError("collection was replaced")):
        app_module.save_profile_row(profile_row, [])

    append_record.assert_called_once_with(
        os.path.basename(app_module.PROFILE_CSV),
        "TEST001",
        profile_row,
    )


def test_supabase_append_posts_a_single_record():
    class EmptyResponse:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            return b""

    response_row = {"response_id": "response-123", "profile_id": "TEST001"}
    with patch.dict(os.environ, {
        "SUPABASE_URL": "https://example.supabase.co",
        "SUPABASE_SECRET_KEY": "sb_secret_test",
    }), patch.object(
        app_module.supabase_storage.urllib.request,
        "urlopen",
        return_value=EmptyResponse(),
    ) as urlopen:
        app_module.supabase_storage.append_record(
            "responses_history.csv",
            "response-123",
            response_row,
        )

    request = urlopen.call_args.args[0]
    headers = {key.casefold(): value for key, value in request.header_items()}
    assert request.full_url == "https://example.supabase.co/rest/v1/app_records"
    assert request.method == "POST"
    assert headers["prefer"] == "return=minimal"
    assert len(json.loads(request.data.decode("utf-8"))) == 1
    assert json.loads(request.data.decode("utf-8"))[0] == {
        "dataset": "responses_history.csv",
        "record_key": "response-123",
        "data": response_row,
    }


if __name__ == "__main__":
    test_smart_and_valcap_never_share_answers()
    test_every_smart_form_question_has_a_storage_column()
    test_history_append_uses_one_supabase_insert()
    test_profile_save_appends_without_replacing_collection()
    test_supabase_append_posts_a_single_record()
    print("Questionnaire separation test passed.")
