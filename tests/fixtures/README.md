# Test fixtures

Recorded 2026-11-17. Re-recording changes test expectations, so do it deliberately.

- `socrata/<4x4>.json`: `GET https://data.cityofnewyork.us/api/views/<4x4>.json` for the
  seven mirrored datasets.
- `portal/<ckan id>.json`: the `result` of PortalJS `package_show` for two canonical
  records. Used to check that normalization handles what CKAN actually returns.
- `golden/<4x4>.json`: the old TypeScript harvester's `mapSourceDatasetToTarget` output
  for each `socrata/` fixture, with `Last Harvested At` replaced by `<timestamp>`. The
  Python mapping must reproduce these, apart from two deliberate changes: `language` is
  no longer set, and `Last Harvested At` is renamed `Last Updated From Source`.

To regenerate `golden/`, run the old mapping from the `single-socrata-harvester` repo with
its harvester registry loaded first (`src/harvesters/index.ts`). Importing
`socrata.ts` directly fails on a circular import.
