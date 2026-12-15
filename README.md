# Culture Data Commons pipeline

This repo keeps the datasets on the [Culture Data Commons](https://culturedata.io/) current. Every night it reads each dataset listed in [`datasets.yml`](./datasets.yml) from its source, mostly NYC Open Data, and updates that dataset's record on the portal. The portal hosts its own copy of every file.

Curators’ edits to resources on the portal (mainly improved metadata) are kept. A field changes only when the source changed it and no curator has edited it. When both changed, the curator's value stays and a GitHub issue reports the conflict.

Details, configuration, operations, and design decisions are in [docs/reference.md](docs/reference.md).

## Add a dataset

Add an entry to `datasets.yml`. The `id` is the last part of the dataset's NYC Open Data URL. The slug is a short permanent name:

```yaml
  - slug: my-dataset
    source:
      type: socrata
      url: https://data.cityofnewyork.us
      id: abcd-1234
    portal:
      name: cultureapolicy--my-dataset
```

Open a pull request. The Validate check comments what the next run would do. After the
merge, the nightly run creates the record. To run it sooner, use **Actions → Harvest →
Run workflow** with the slug.

## How it runs

- **Harvest** runs nightly on GitHub Actions, one job per dataset. A failed dataset opens a GitHub issue, which closes after its next successful run.
- **Maintenance** runs weekly and keeps the database within the Supabase free plan.
- Each dataset's history, merge decisions, and file copies are recorded in Supabase.

## Acknowledgement	

This pipeline was built by [Andrew Kittredge](https://github.com/akittredge), Civic Innovation Lab Director at [BetaNYC](beta.nyc) using Anthropic’s Opus 5.5 via Claude Code.
