# Supabase setup

The Flask app continues to serve the same pages and produce the same CSV downloads. Supabase is required by default and is the source of truth for profiles, SMART and VALCAP responses, response history, linked data, and response-save audit. Investigator login audit events remain in the local audit CSV. For an intentionally offline local run only, set `SUPABASE_REQUIRED=0` to allow CSV storage.

## Create a new Supabase project

1. In the Supabase dashboard, open **SQL Editor** and run [`supabase_schema.sql`](supabase_schema.sql).
2. Copy the project URL and its **secret** API key into a private `.env` file based on [`.env.example`](.env.example). The secret key bypasses row level security, so keep it only in the Flask server environment. Never put it in the browser or frontend environment. Legacy projects may use the `service_role` key under `SUPABASE_SERVICE_ROLE_KEY`.
3. Add the existing application admin username and a Werkzeug password hash to the same server environment. Set `FLASK_SECRET_KEY` to a long random secret. Investigator accounts can continue to use the numbered environment variables.
4. Import the current CSV snapshot with `python import_to_supabase.py`. To import exported files from the live platform, put the current operational CSV exports together in a directory and pass its path: `python import_to_supabase.py path/to/live-exports`. If the responses contain profile IDs missing from `profiles.csv`, the importer adds those profile records using the available questionnaire identity fields.
5. Restart the Flask app. Its normal reads and writes now use Supabase. The admin's CSV download links are still generated in CSV format from Supabase data.

The importer replaces each matching collection in the target Supabase project. It does not erase other collections. Confirm the selected CSV directory contains the intended source data before importing. The live website is not connected or modified by this setup; its data must first be exported from its admin interface and then imported into the new project.

For deployment, set `SUPABASE_URL`, `SUPABASE_SECRET_KEY`, and `SUPABASE_REQUIRED=1` in the hosting provider's secret/environment settings rather than committing `.env`. The app refuses to start without Supabase by default, preventing a live deployment from silently saving only to local CSV files.
