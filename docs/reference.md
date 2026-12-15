# Pipeline reference

How the pipeline works, how it’s configured, and design decisions. To add a dataset, see the [README](../README.md).

## How a dataset is synced

Each mirrored dataset runs five steps in order. They appear in Dagster as a group named
after the slug, with hyphens turned into underscores.

1. **`upstream_record`** fetches the source's metadata and maps it to a portal record.
   This is *theirs*. The run stops if the source doesn't answer.
2. **`portal_record`** reads the portal record the dataset is bound to. This is *ours*.
   The run stops if the record is missing or its `Source URL` doesn't match the source.
3. **`merge_plan`** compares both with the last snapshot of the source (*base*) and
   records every decision in `harvest.merge_decision`.
4. **`portal_sync`** writes the changes. The snapshot advances only after a successful
   write. A failed write is retried next run instead of being mistaken for an edit.
5. **`portal_files`** copies the source's files to the portal (see below).

### The merge

| Portal since last sync | Source since last sync | Result |
|---|---|---|
| unchanged | changed | take the source's value |
| edited | unchanged | keep the portal's value |
| edited | changed to the same value | no change |
| edited | changed to a different value | keep the portal's value, open a conflict issue |

A pinned field always keeps the portal's value. **Tags and groups are pinned for every
dataset.**

Resources merge the same way. One removed upstream is removed from the portal, one a
curator added is kept, and one a curator deleted stays deleted.

A record is bound to its dataset by CKAN id: `portal.id`, or the id recorded when the
pipeline created it. Curators may rename resources without them being duplicated.

The first run against an existing record has no snapshot. It changes nothing and adopts
the portal's values. The pipeline refuses to do this for a record it has never synced
unless that's explicitly allowed.

### File copies

The portal hosts its own copy of every file a dataset lists: its rows as CSV, and each
attachment. Each copy replaces the link to the source in place, so the resource keeps its
id, name, and description.

- Every run downloads every file, and uploads one only when its bytes or name changed.
- Rows come from Socrata's SODA 3 query endpoint, ordered by row id. The CSV has API
  field names as headers, unformatted numbers, and ISO dates.
- A CSV with a header and no rows is refused as a broken export.
- A map view has no columns, so it gets no CSV.
- A file that fails doesn't stop the others. The run then fails and opens an issue.
- Every upload gets a new URL, and PortalJS keeps the old file. Nothing in its API
  deletes it.

### Derived datasets

A derived dataset combines inputs with a reviewed SQL transform.

1. Each input's rows are stored as Parquet in the private Supabase Storage bucket
   `harvest-data`. Only Airtable inputs are implemented.
2. The transform in `transforms/` runs in DuckDB. Every check in the entry must pass.
3. The outputs and a data dictionary built from `columns:` are uploaded to the portal.
   The record then goes through the same merge as a mirror.

A build is skipped when its fingerprint (inputs, SQL, entry, and code) matches the
published one. Publishing refuses until `metadata.license_id` is set. Every build that
passes its checks is archived in `builds/<slug>/` in the bucket. Its record carries `Derived From`,
`Transform` (a link to the SQL at that commit), and `Build` (the short fingerprint).

## `datasets.yml`

`uv run harvester check-config` validates the file. Unknown keys are errors.

| Key | Meaning |
|---|---|
| `defaults.merge.fields` | Fields the pipeline governs. Others are never written. |
| `defaults.merge.pin`, `merge.pin` | Fields never written, for every dataset or one. |
| `defaults.collections`, `collections` | Portal collections a record is added to. Membership is only ever added. |
| `slug` | Permanent name in logs, issues, and history. |
| `kind` | `mirror` (default), `input` (read only), or `derived`. |
| `source` | `socrata` for mirrors, `airtable` for inputs. `file` and `portal` are accepted but not implemented. |
| `portal.id` | CKAN id of an existing record to bind to. |
| `portal.name`, `portal.org`, `portal.private` | Used only when the pipeline creates the record. Curators own them after. |
| `link` | An input's public page, shown in `Derived From`. |
| `inputs`, `transform`, `outputs`, `columns`, `checks`, `metadata` | A derived dataset's inputs, SQL file, formats (`csv`, `geojson`, `parquet`), documented columns, checks (`row_count`, `not_null`, `unique`, `row_count_change`, `sql`), and catalog metadata. |

## Operations

- **Run now:** Actions → Harvest → Run workflow, with a slug or blank for all.
- **Preview the next run:** `uv run harvester preview` (read-only).
- **See what happened:** query `harvest.merge_decision` in the Supabase SQL editor. For
  the last 30 days of runs, run `DAGSTER_HOME=$PWD/dagster_home uv run dagster dev -m
  harvester.defs` with `DATABASE_URL` set.
- **After the portal restores a record from backup:** `uv run harvester reset-snapshot
  <slug> --yes`. Otherwise the restored values read as curator edits.
- **Harvest shows as disabled:** GitHub disables schedules after 60 days without
  activity. Actions → Harvest → Enable workflow, then run it once.
- **Stop the pipeline:** disable Harvest. Reverting the code doesn't restore links to
  sources.

### Issues

Issues open and close by themselves. Don't close them by hand: the next run reopens one
whose cause remains.

| Label | Meaning | What to do |
|---|---|---|
| `harvest-conflict` | The source and a curator changed the same field. The curator's value was kept. | Set the value you want on the portal, or pin the field. |
| `harvest-stale` | The source has answered 404, 403, or 410 for 14 days. Nothing was changed. | Delete the record and its entry, point the entry at the new source, or wait. |
| `harvest-failure` | A dataset's run failed. Nothing changed for it, or only some files were copied. | Usually an outage that clears next run. If it persists, read the run's first error. |

### Credentials

| Secret | Set in | Replace via |
|---|---|---|
| `PORTALJS_CLOUD_API_KEY` | `production` environment | PortalJS user settings |
| `DATABASE_URL` | `production` environment | Supabase SQL editor: `alter role harvester with password '…'` |
| `DATABASE_URL_READONLY` | repository secrets | Supabase SQL editor: `alter role harvester_readonly with password '…'` |
| `SOURCE_API_KEY` | repository secrets | Socrata developer settings → app tokens. Required for row downloads. |
| `AIRTABLE_TOKEN` | `production` environment | Airtable personal access token, `data.records:read`, Queens Arts Map base only |
| `HARVEST_S3_KEY_ID`, `HARVEST_S3_SECRET` | `production` environment | Supabase → Project Settings → Storage → S3 access keys |

`HARVEST_S3_ENDPOINT` and `HARVEST_S3_REGION` are `production` environment variables.
Database URLs use Supabase's session pooler on port 5432, with the user written as
`<role>.<project ref>`.

Write credentials live only in the `production` environment, which runs only on `main`.
Pull requests get read-only access, so a PR's code can't write anything.

## Design decisions

- **One repo configured by one file**, replacing a repo per dataset.
- **A three-way merge.** The old harvester kept any non-empty portal value forever.
- **Binding by CKAN id.** Lookup by name once created duplicates after curators renamed records.
- **Curators own tags and groups.** PortalJS adds every tag it's sent to the organization's vocabulary.
- **A removed source is flagged, not deleted.** Curators decide.
- **The Commons hosts the data,** with no download links to other sites.
- **SODA 3 `query.csv`, not `export.csv`.** The export formats numbers (`$5,325`).
- **Dagster as a library on GitHub Actions.** Nothing runs between runs. The merge, sources, and data code don't import Dagster, so it can be dropped if desired.
- **Supabase** for state, because a project moves between organizations intact. The weekly cleanup keeps it within the free plan's 500 MB.
- **No portal sandbox exists.** Write tests use private `zz-test-` records in test mode.