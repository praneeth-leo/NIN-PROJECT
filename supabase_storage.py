"""Small Supabase PostgREST adapter for the app's CSV-shaped collections.

The application keeps its existing row-oriented workflow. Supabase stores each
collection as JSONB records so questionnaire columns can evolve without a schema
migration every time the form changes. CSVs are still generated for downloads.
"""
import json
import os
import urllib.error
import urllib.parse
import urllib.request


TABLE = "app_records"


def configured():
    return bool(
        (os.getenv("SUPABASE_URL") or "").strip()
        and (os.getenv("SUPABASE_SECRET_KEY") or os.getenv("SUPABASE_SERVICE_ROLE_KEY") or "").strip()
    )


def _request(path, method="GET", payload=None, prefer=None):
    base_url = (os.getenv("SUPABASE_URL") or "").strip().rstrip("/")
    api_key = (os.getenv("SUPABASE_SECRET_KEY") or os.getenv("SUPABASE_SERVICE_ROLE_KEY") or "").strip()
    if not base_url or not api_key:
        raise RuntimeError("Supabase is enabled only when SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are set.")
    body = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = {
        "apikey": api_key,
        "Accept": "application/json",
    }
    # Current Supabase sb_secret keys are API keys, not JWTs, and must not be
    # sent as Bearer tokens. Legacy service_role keys are JWTs and need both.
    if api_key.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {api_key}"
    if body is not None:
        headers["Content-Type"] = "application/json"
    if prefer:
        headers["Prefer"] = prefer
    request = urllib.request.Request(base_url + "/rest/v1/" + path, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            data = response.read()
            return json.loads(data.decode("utf-8")) if data else None
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Supabase request failed ({error.code}): {detail[:1000]}") from error
    except urllib.error.URLError as error:
        raise RuntimeError(f"Could not connect to Supabase: {error.reason}") from error


def read_collection(name):
    encoded = urllib.parse.quote(name, safe="")
    rows = []
    offset = 0
    while True:
        page = _request(
            f"{TABLE}?select=record_key,data&dataset=eq.{encoded}&order=record_key.asc&limit=1000&offset={offset}"
        ) or []
        rows.extend(item.get("data") or {} for item in page)
        if len(page) < 1000:
            return rows
        offset += len(page)


def replace_collection(name, rows):
    _request("rpc/replace_app_collection", method="POST", payload={"collection_name": name, "rows": rows}, prefer="return=minimal")


def append_record(name, record_key, row):
    _request(
        TABLE,
        method="POST",
        payload=[{"dataset": name, "record_key": record_key, "data": row}],
        prefer="return=minimal",
    )
