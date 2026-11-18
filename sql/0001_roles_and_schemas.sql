-- Roles and schemas. Applied once with the admin URL (DATABASE_ADMIN_URL).
--
-- The roles are created without passwords, so they can't log in until someone sets one
-- in the Supabase SQL editor. That keeps passwords out of the repo and out of any log:
--
--   alter role harvester with password '...';
--   alter role harvester_readonly with password '...';

do $$
begin
  if not exists (select from pg_roles where rolname = 'harvester') then
    create role harvester login;
  end if;
  if not exists (select from pg_roles where rolname = 'harvester_readonly') then
    create role harvester_readonly login;
  end if;
end $$;

create schema if not exists harvest;
create schema if not exists dagster;
revoke all on schema harvest, dagster from public;

-- The pipeline reads and writes harvest tables but can't change their structure: tables
-- are created by migrations, as the admin role, and the pipeline only gets data access.
-- Default privileges cover every table and view later migrations create.
grant usage on schema harvest to harvester, harvester_readonly;
alter default privileges in schema harvest
  grant select, insert, update, delete on tables to harvester;
alter default privileges in schema harvest
  grant usage, select on sequences to harvester;
-- Pull-request checks compute plans from snapshots but must not write anything.
alter default privileges in schema harvest
  grant select on tables to harvester_readonly;

-- Dagster creates and upgrades its own tables, so the pipeline role may create objects in
-- its schema, and owns what it creates there.
grant usage, create on schema dagster to harvester;

-- Dagster's storage uses unqualified table names, so they land in its schema. Pipeline
-- code always writes `harvest.<table>` explicitly.
alter role harvester set search_path = dagster;
alter role harvester_readonly set search_path = harvest;
