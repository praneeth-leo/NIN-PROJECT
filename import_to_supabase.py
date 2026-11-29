"""Import the app's current CSV datasets into a newly created Supabase project.

Usage: set SUPABASE_URL and SUPABASE_SECRET_KEY in .env, then run
`python import_to_supabase.py [directory-with-current-csv-files]`.
This replaces the matching Supabase collection contents with the CSV contents.
"""
import csv
import os
import re
import sys

from dotenv import load_dotenv

import supabase_storage


DATASETS = (
    "profiles.csv",
    "responses.csv",
    "responses_history.csv",
    "valcap_responses.csv",
    "linked_data.csv",
    "response_save_audit.csv",
)


def read_rows(base_dir, filename):
    path = os.path.join(base_dir, filename)
    if not os.path.isfile(path):
        return None
    with open(path, "r", newline="", encoding="utf-8-sig") as source:
        return list(csv.DictReader(source))


def normalize_profile_id(value):
    return re.sub(r"[^A-Za-z0-9]", "", str(value or "")).upper()


def complete_profiles(profiles, responses, valcap_responses):
    """Add profile rows for response participants missing from profiles.csv."""
    profile_fields = list(profiles[0].keys()) if profiles else [
        "profile_id", "created_at", "name", "surname", "dob", "age", "age_full",
        "gender", "school", "location", "class", "section",
    ]
    known = {normalize_profile_id(row.get("profile_id")) for row in profiles}
    inferred = {}
    for response in responses + valcap_responses:
        profile_id = normalize_profile_id(response.get("profile_id"))
        if not profile_id or profile_id in known:
            continue
        participant_name = " ".join((response.get("participant_name") or "").split())
        name_parts = participant_name.split(" ", 1)
        candidate = {
            "profile_id": profile_id,
            "created_at": response.get("submitted_at", "") or "",
            "name": name_parts[0] if name_parts else "",
            "surname": name_parts[1] if len(name_parts) > 1 else "",
            "dob": response.get("dob", "") or "",
            "age": response.get("age_completed", "") or "",
            "age_full": response.get("age_full", "") or "",
            "gender": response.get("sex", "") or "",
            "school": response.get("school_anganwadi_name", "") or "",
            "location": response.get("location_type", "") or "",
            "class": response.get("class", "") or "",
            "section": response.get("section", "") or "",
        }
        current = inferred.setdefault(profile_id, {field: "" for field in profile_fields})
        for field in profile_fields:
            if not current.get(field) and candidate.get(field):
                current[field] = candidate[field]
    added = list(inferred.values())
    return profiles + added, len(added)


def main():
    base_dir = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(__file__))
    load_dotenv(os.path.join(os.path.dirname(__file__), ".env"))
    external_env = os.path.join(base_dir, ".env")
    if os.path.isfile(external_env):
        load_dotenv(external_env, override=True)
    if not supabase_storage.configured():
        raise SystemExit("Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY in the .env file first.")

    collections = {filename: read_rows(base_dir, filename) for filename in DATASETS}
    if collections.get("responses_history.csv") is None and collections.get("responses.csv") is not None:
        # When only the current SMART export is supplied, seed its available
        # records as the starting history so the history download is not stale.
        collections["responses_history.csv"] = [dict(row) for row in collections["responses.csv"]]
        print("Seeded response history from the current SMART response export")
    for filename, rows in collections.items():
        if rows is None:
            print(f"Skipping {filename}: file not found")
            continue
        if filename == "profiles.csv":
            profiles, added = complete_profiles(
                rows,
                collections.get("responses.csv") or [],
                collections.get("valcap_responses.csv") or [],
            )
            rows = profiles
            print(f"Added {added} missing profile rows from questionnaire response data")
        supabase_storage.replace_collection(filename, rows)
        print(f"Imported {len(rows)} rows from {filename}")


if __name__ == "__main__":
    main()
