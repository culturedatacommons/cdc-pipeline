"""The asset for one input dataset: its rows, stored as a Parquet table.

    <slug>/table

Inputs are read, never written to the portal. Dry runs still store the table, because
it goes to the private `harvest-data` bucket, not anywhere the public sees. A thin wrapper around
`harvester.data.tables.load_table`.
"""

# No `from __future__ import annotations`: Dagster reads annotations as real types.
import dagster as dg

from harvester.config import AirtableSource, InputEntry, group_name
from harvester.data.tables import TableVersion, load_table, rows_hash
from harvester.sources import airtable

from .resources import Services


def input_definitions(entry: InputEntry) -> list[dg.AssetsDefinition]:
    source = entry.source
    if not isinstance(source, AirtableSource):
        return []  # other input sources arrive with the datasets that need them
    group = group_name(entry.slug)

    @dg.asset(
        key=[group, "table"],
        group_name=group,
        tags={"harvest/kind": "input"},
        kinds={source.type, "parquet"},
    )
    def table(context: dg.AssetExecutionContext, services: Services) -> TableVersion:
        """The source's rows, as the current Parquet file for this input."""
        with services.http() as http:
            rows = airtable.fetch_rows(http, source, token=services.airtable_token())
        # Airtable has no table-level modified time. The change signal is the rows' own
        # hash instead.
        # shortcut: refetches the whole table each run. That's fine at 138 rows. Revisit
        # past a few thousand.
        with services.duckdb() as con, services.store() as store:
            version, written = load_table(
                entry.slug,
                rows,
                change_signal=rows_hash(rows),
                store=store,
                con=con,
                root=services.data_url,
                run_id=context.run.run_id,
            )
        context.add_output_metadata(
            {"path": version.path, "rows": version.row_count, "written": written}
        )
        return version

    return [table]
