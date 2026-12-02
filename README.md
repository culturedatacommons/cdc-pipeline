# Culture Data Commons pipeline

Keeps the [Culture Data Commons](https://culturedata.io/) portal's catalog records in sync
with their sources (NYC Open Data today), without overwriting what curators have edited on
the portal. The portal hosts its own copy of every file a dataset lists, its data and
attachments alike, uploaded whenever the source's file changes. It replaces eight per-dataset harvester repositories with one program
configured by [`datasets.yml`](./datasets.yml).

**Status:** under construction. The merge logic and configuration are built and tested;
nothing reads from or writes to the portal yet.

## Development

Requires [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run pytest
uv run ruff check && uv run ruff format --check
uv run pyright
```
