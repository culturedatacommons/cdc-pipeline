-- Builds of derived datasets (design §17.4, §17.5). One row per attempt, failed ones
-- included, so "which inputs produced the file on the portal?" is one query and a
-- failing check can be traced to its run.
create table harvest.build (
  id            bigint generated always as identity primary key,
  slug          text not null,
  run_id        text not null,
  created_at    timestamptz not null default now(),
  fingerprint   text not null,            -- inputs + transform + checks + config + build code
  status        text not null check (status in ('failed', 'built', 'published')),
  inputs        jsonb not null,           -- {input slug: table file path}
  checks        jsonb not null,           -- [{name, passed, detail}]
  row_count     integer,
  output_path   text,                     -- the archived output.parquet; null when failed
  published_at  timestamptz,
  resources     jsonb                     -- what was uploaded to the portal, once published
);
create index build_slug_latest on harvest.build (slug, id desc);
create index build_slug_fingerprint on harvest.build (slug, fingerprint);
