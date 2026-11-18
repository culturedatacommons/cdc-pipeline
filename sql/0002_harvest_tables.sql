-- State for mirrored datasets. Tables for derived datasets come in a later migration.
-- Every row carries the Dagster run_id, so a decision can be traced to its run's logs.

-- Which portal record each dataset writes to. Records are found by CKAN id, which a
-- curator's rename doesn't change, never by name.
create table harvest.binding (
  slug       text primary key,
  record_id  uuid not null unique,
  bound_at   timestamptz not null default now(),
  run_id     text not null
);

-- Every source response, unmodified, so history can be re-mapped if the mapping changes.
create table harvest.raw_fetch (
  id           bigint generated always as identity primary key,
  slug         text not null,
  run_id       text not null,
  fetched_at   timestamptz not null default now(),
  http_status  integer not null,
  duration_ms  integer,
  payload      jsonb  -- null when the fetch failed
);
create index raw_fetch_slug_time on harvest.raw_fetch (slug, fetched_at desc);

-- What upstream said at each successful sync, normalized. The latest row per slug is the
-- "base" of the three-way merge. Append-only, so it's also the history of every upstream
-- metadata change. Rows record upstream only, never the merged result: recording the
-- merged result would make curated edits look untouched and get overwritten.
create table harvest.upstream_snapshot (
  id           bigint generated always as identity primary key,
  slug         text not null,
  run_id       text not null,
  recorded_at  timestamptz not null default now(),
  record       jsonb not null,
  record_hash  text not null
);
create index upstream_snapshot_slug_latest on harvest.upstream_snapshot (slug, id desc);

-- One row per governed field (or resource field) per dataset per run, dry runs included,
-- so a seed or dry-run plan can be reviewed with a query.
create table harvest.merge_decision (
  id          bigint generated always as identity primary key,
  slug        text not null,
  run_id      text not null,
  decided_at  timestamptz not null default now(),
  mode        text not null,  -- create, cold_start, seed, normal
  field       text not null,  -- a governed field, or "resource:<key>:<field>"
  decision    text not null,  -- e.g. take_theirs, keep_ours, conflict, pinned
  base        jsonb,
  ours        jsonb,
  theirs      jsonb,
  result      jsonb,
  dry_run     boolean not null
);
create index merge_decision_slug_field_latest on harvest.merge_decision (slug, field, id desc);

-- A conflict is open while the latest real (not dry-run) decision for that field is a
-- conflict, and closes as soon as a later run decides anything else.
create view harvest.open_conflicts as
select slug, field, base, ours, theirs, decided_at, run_id
from (
  select distinct on (slug, field) *
  from harvest.merge_decision
  where not dry_run
  order by slug, field, id desc
) latest
where decision = 'conflict';

-- Whether each source is answering. A dataset is marked stale only after it has returned
-- 404, 403, or 410 continuously for 14 days; timeouts and 5xx errors don't count.
create table harvest.source_status (
  slug             text primary key,
  last_status      integer,
  last_checked_at  timestamptz not null,
  failing_since    timestamptz,  -- start of the current run of 404/403/410 responses
  marked_stale_at  timestamptz
);
