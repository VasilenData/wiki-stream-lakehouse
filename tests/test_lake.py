"""The Iceberg audit, on tables laid out the way Spark's Hadoop catalog writes them (no Spark needed)."""
import shutil
from urllib.parse import urlparse

import pytest

pytest.importorskip("pyiceberg")
pytest.importorskip("sqlalchemy")

import duckdb  # noqa: E402
import pyarrow as pa  # noqa: E402
from pyiceberg.catalog.sql import SqlCatalog  # noqa: E402

from wikistream.lake import EPOCH_ID, QUERY_ID, digest, metadata_path, register, table_audit  # noqa: E402

SCHEMA = pa.schema([("wiki", pa.string()), ("rev_id", pa.int64()), ("seconds_to_revert", pa.int64())])
QUERY = "5b0e6c1d-0000-4000-8000-000000000001"
BATCH0 = [{"wiki": "enwiki", "rev_id": 1, "seconds_to_revert": 60}, {"wiki": "dewiki", "rev_id": 1, "seconds_to_revert": 30}]
BATCH1 = [{"wiki": "enwiki", "rev_id": 2, "seconds_to_revert": 90}]


def hadoop_table(tmp_path, commits, name="reverted_edits", schema=SCHEMA):
    """Write snapshots with pyiceberg, then lay the metadata out as v1..vN plus version-hint.text.

    commits: a list of ("append" | "overwrite", rows, epoch or None).
    """
    tmp_path.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog("t", uri=f"sqlite:///{tmp_path / 'c.db'}", warehouse=(tmp_path / "cat").as_uri())
    catalog.create_namespace_if_not_exists("wiki")
    table = catalog.create_table(f"wiki.{name}", schema=schema)
    locations = [table.metadata_location]
    for action, rows, epoch in commits:
        props = {QUERY_ID: QUERY, EPOCH_ID: str(epoch)} if epoch is not None else {}
        getattr(table, action)(pa.Table.from_pylist(rows, schema), snapshot_properties=props)
        locations.append(table.metadata_location)
    warehouse = tmp_path / "wh"
    meta = warehouse / "wiki" / name / "metadata"
    meta.mkdir(parents=True)
    for version, location in enumerate(locations, 1):
        shutil.copy(urlparse(location).path, meta / f"v{version}.metadata.json")
    (meta / "version-hint.text").write_text(str(len(locations)))
    return warehouse, table


def test_clean_streaming_commits_pass(tmp_path):
    warehouse, _ = hadoop_table(tmp_path, [("append", BATCH0, 0), ("append", BATCH1, 1)])
    result = table_audit(warehouse, "reverted_edits")
    assert (result["rows"], result["duplicate_rows"]) == (3, 0)
    assert (result["streaming_commits"], result["queries"], result["epochs_committed_twice"]) == (2, 1, [])


def test_a_batch_committed_twice_is_reported(tmp_path):
    """What a sink without idempotent commits would do after a crash: replay batch 1 and add it again."""
    warehouse, _ = hadoop_table(tmp_path, [("append", BATCH0, 0), ("append", BATCH1, 1), ("append", BATCH1, 1)])
    result = table_audit(warehouse, "reverted_edits")
    assert result["duplicate_rows"] == 1
    assert result["epochs_committed_twice"] == [f"{QUERY[:8]}:1"]


def test_time_travel_reads_the_earlier_snapshot(tmp_path):
    warehouse, table = hadoop_table(tmp_path, [("append", BATCH0, 0), ("append", BATCH1, 1)])
    first = min(table.snapshots(), key=lambda s: s.timestamp_ms)
    travel = table_audit(warehouse, "reverted_edits", as_of_ms=first.timestamp_ms)["time_travel"]
    assert travel["snapshot_id"] == first.snapshot_id
    assert (travel["rows_then"], travel["rows_then_missing_now"]) == (2, 0)


def test_time_travel_flags_history_that_was_rewritten(tmp_path):
    changed = [dict(BATCH0[0], seconds_to_revert=61), BATCH0[1]]
    warehouse, table = hadoop_table(tmp_path, [("append", BATCH0, 0), ("overwrite", changed, None)])
    first = min(table.snapshots(), key=lambda s: s.timestamp_ms)
    result = table_audit(warehouse, "reverted_edits", as_of_ms=first.timestamp_ms)
    assert result["time_travel"]["rows_then_missing_now"] == 1
    # pyiceberg writes the overwrite as a delete and an append snapshot; neither is a streaming commit.
    assert result["other_snapshots"] >= 1 and result["streaming_commits"] == 1


def test_a_stale_version_hint_steps_forward(tmp_path):
    """A writer killed after writing vN.metadata.json but before updating the hint."""
    warehouse, _ = hadoop_table(tmp_path, [("append", BATCH0, 0), ("append", BATCH1, 1)])
    meta = warehouse / "wiki" / "reverted_edits" / "metadata"
    (meta / "version-hint.text").write_text("1")
    assert metadata_path(warehouse, "reverted_edits").name == "v3.metadata.json"
    assert table_audit(warehouse, "reverted_edits")["rows"] == 3


def test_a_missing_table_fails_closed(tmp_path):
    with pytest.raises(FileNotFoundError):
        metadata_path(tmp_path, "reverted_edits")


def test_register_exposes_iceberg_rows_to_duckdb(tmp_path):
    warehouse, _ = hadoop_table(tmp_path, [("append", BATCH0, 0), ("append", BATCH1, 1)])
    con = duckdb.connect()
    register(con, warehouse, "reverted_edits", "joined", "iceberg")
    assert con.execute("select count(*), sum(seconds_to_revert) from joined").fetchone() == (3, 180)


def test_digest_ignores_row_order_but_not_values():
    con = duckdb.connect()
    con.execute("create table a as select * from (values ('x', 1), ('y', 2)) t(k, v)")
    con.execute("create table b as select * from (values ('y', 2), ('x', 1)) t(k, v)")
    con.execute("create table c as select * from (values ('y', 2), ('x', 3)) t(k, v)")
    assert digest(con, "a") == digest(con, "b") != digest(con, "c")


def test_evidence_builder_reads_iceberg_tables(tmp_path):
    """revert_report build --lake-format iceberg: the Kafka archive and the join come from Iceberg."""
    import argparse
    import json

    from wikistream.revert_report import build
    from wikistream.schema import REVERTS_TOPIC, TOPIC
    from wikistream.synthetic import revert_scenario

    edits, reverts, expected = revert_scenario()
    raw_schema = pa.schema([("topic", pa.string()), ("partition", pa.int32()), ("offset", pa.int64()),
                            ("timestamp", pa.timestamp("us", tz="UTC")), ("key", pa.binary()), ("value", pa.binary())])
    raw = [{"topic": topic, "partition": 0, "offset": n, "timestamp": None, "key": k, "value": v}
           for topic, batch in ((TOPIC, edits), (REVERTS_TOPIC, reverts)) for n, (k, v) in enumerate(batch)]
    joined = [{"wiki": w, "rev_id": r, "seconds_to_revert": lag} for (w, r), lag in expected.items()]
    keyed = pa.schema([("wiki", pa.string()), ("id", pa.int64())])
    dead = pa.schema([("json", pa.string())])
    tables = {"raw_kafka": (raw_schema, raw), "reverted_edits": (SCHEMA, joined),
              "bronze_events": (keyed, [{"wiki": "enwiki", "id": 1}]),
              "bronze_reverts": (keyed, [{"wiki": "enwiki", "id": 101}]), "dead_letters": (dead, [])}
    for name, (schema, rows) in tables.items():
        warehouse, _ = hadoop_table(tmp_path / name, [("append", rows, 0)], name=name, schema=schema)
        shutil.copytree(warehouse, tmp_path / "wh", dirs_exist_ok=True)
    stats = {}
    for name, n, ended in (("edits", len(edits), 0), ("reverts", len(reverts), 1800)):
        stats[name] = tmp_path / f"{name}.json"
        stats[name].write_text(json.dumps({"acknowledged": n, "ended_at": ended}), encoding="utf-8")
    (tmp_path / "timeline.txt").write_text("start 2027-01-01T00:00:00Z\n", encoding="utf-8")
    evidence = build(argparse.Namespace(
        lake=str(tmp_path / "wh"), lake_format="iceberg", edits_stats=stats["edits"],
        reverts_stats=stats["reverts"], timeline=tmp_path / "timeline.txt", window_seconds=1800,
        out=str(tmp_path / "evidence")))
    assert evidence["lake_format"] == "iceberg" and evidence["archive_exact"]
    assert evidence["figures"]["streaming_rows"] == len(expected)
    assert evidence["figures"]["streaming_equals_batch"]
