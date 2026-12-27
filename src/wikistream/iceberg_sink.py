"""Write the compact event records to a local Apache Iceberg table and read them back.

First slice of the Iceberg next step: one table, a local SQLite catalog and a local warehouse
directory, no Spark and no cloud. The streaming job still writes plain Parquet; this module does
not change it. Needs `pyiceberg[sql-sqlite]` (see requirements.txt).
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog

TABLE = "wiki.events"

ARROW_SCHEMA = pa.schema([
    pa.field("id", pa.int64(), nullable=False),
    pa.field("wiki", pa.string(), nullable=False),
    pa.field("type", pa.string(), nullable=False),
    pa.field("bot", pa.bool_()),
    pa.field("user", pa.string()),
    pa.field("title", pa.string()),
    pa.field("bytes_delta", pa.int64()),
    pa.field("event_ts", pa.int64(), nullable=False),
    pa.field("rev_id", pa.int64()),
])


def open_catalog(warehouse: str | Path) -> Catalog:
    """A SQLite-backed catalog stored inside the warehouse directory."""
    warehouse = Path(warehouse).resolve()
    warehouse.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "local",
        uri=f"sqlite:///{warehouse / 'catalog.db'}",
        warehouse=warehouse.as_uri(),
    )


def to_arrow(records: Iterable[dict[str, Any]]) -> pa.Table:
    rows = list(records)
    cols = {f.name: [r.get(f.name) for r in rows] for f in ARROW_SCHEMA}
    return pa.table(cols, schema=ARROW_SCHEMA)


def append_events(warehouse: str | Path, records: Iterable[dict[str, Any]]) -> int:
    """Append records as one Iceberg snapshot, creating the table on first use. Returns rows written."""
    catalog = open_catalog(warehouse)
    data = to_arrow(records)
    catalog.create_namespace_if_not_exists(TABLE.split(".")[0])
    table = catalog.create_table_if_not_exists(TABLE, schema=ARROW_SCHEMA)
    if data.num_rows:
        table.append(data)
    return data.num_rows


def read_events(warehouse: str | Path) -> pa.Table:
    """Read the current snapshot of the table."""
    return open_catalog(warehouse).load_table(TABLE).scan().to_arrow()


def snapshot_count(warehouse: str | Path) -> int:
    return len(open_catalog(warehouse).load_table(TABLE).snapshots())
