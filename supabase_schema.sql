-- Run this once in the Supabase SQL Editor for a new project.
-- The app uses one JSONB collection table so existing CSV-shaped records and
-- questionnaire fields can be stored without changing the user workflow.
create table if not exists public.app_records (
  dataset text not null,
  record_key text not null,
  data jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now(),
  primary key (dataset, record_key)
);

alter table public.app_records enable row level security;
-- No anon/authenticated policies: only the Flask server's service role accesses this table.

create or replace function public.replace_app_collection(collection_name text, rows jsonb)
returns void
language plpgsql
security invoker
set search_path = public
as $$
begin
  if collection_name is null or collection_name = '' or rows is null or jsonb_typeof(rows) <> 'array' then
    raise exception 'collection_name and a JSON array are required';
  end if;

  delete from public.app_records where dataset = collection_name;

  insert into public.app_records (dataset, record_key, data)
  select collection_name, lpad((entry.ordinality - 1)::text, 12, '0'), entry.value
  from jsonb_array_elements(rows) with ordinality as entry(value, ordinality);
end;
$$;

revoke all on public.app_records from anon, authenticated;
grant all on public.app_records to service_role;
revoke all on function public.replace_app_collection(text, jsonb) from public, anon, authenticated;
grant execute on function public.replace_app_collection(text, jsonb) to service_role;
