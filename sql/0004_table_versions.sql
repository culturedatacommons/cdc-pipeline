-- Input tables for derived datasets (design §4.4, §7.5). The rows themselves are Parquet
-- files in the private `harvest-data` bucket; this table says which file is current for
-- each input and what it holds, so an unchanged source reuses the last file and a build
-- can say exactly which input files it used.
create table harvest.table_version (
  id             bigint generated always as identity primary key,
  slug           text not null,
  run_id         text not null,
  created_at     timestamptz not null default now(),
  path           text not null unique,  -- e.g. s3://harvest-data/tables/<slug>/<date>-<hash>.parquet
  content_hash   text not null,         -- sha256 of the rows, independent of Parquet encoding
  change_signal  text not null,         -- the source's cheap "has it changed?" value (§8)
  row_count      integer not null,
  columns        text[] not null
);
create index table_version_slug_latest on harvest.table_version (slug, id desc);

-- The bucket itself, private, so it's created by the same reviewed migrations as the
-- tables. Reads and writes go through Supabase's S3 endpoint with S3 access keys, which
-- reach Storage only, not the database.
insert into storage.buckets (id, name, public)
values ('harvest-data', 'harvest-data', false)
on conflict (id) do nothing;
