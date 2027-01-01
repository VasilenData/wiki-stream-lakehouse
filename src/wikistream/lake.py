"""Read the job's Iceberg tables without Spark, audit them, and compact them.

`job.py --sink iceberg` writes a Hadoop catalog: <warehouse>/wiki/<table>/metadata/v<N>.metadata.json.
pyiceberg reads that metadata directly, with no Spark and no catalog service, so `audit` is an
independent check of what Spark committed:

* every key appears once (Kafka offset for the archive, wiki + id for edits, and so on);
* every streaming micro-batch (query id + epoch id in the snapshot summary) was committed at most once,
  which is what makes a restart after SIGKILL add no duplicate rows;
* time travel: the rows a table held at an earlier snapshot are all still there, unchanged.

`maintain` runs Iceberg's own Spark procedures: rewrite_data_files (compaction) and expire_snapshots,
and checks that each table's content digest is the same before and after.

    python -m wikistream.lake audit --warehouse lake --as-of 2027-01-01T06:05:15Z --out audit.json
    python -m wikistream.lake maintain --warehouse lake --out maintenance.json
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

NAMESPACE = "wiki"
# A row's identity in each table: it must appear at most once.
KEYS = {
    "raw_kafka": ("topic", "partition", "offset"),
    "bronze_events": ("wiki", "id"),
    "bronze_reverts": ("wiki", "rev_id"),
    "reverted_edits": ("wiki", "rev_id"),
    "silver_wiki_minute": ("window_start", "wiki"),
    "dead_letters": ("source_topic", "source_partition", "source_offset"),
}
QUERY_ID, EPOCH_ID = "spark.sql.streaming.queryId", "spark.sql.streaming.epochId"


def metadata_path(warehouse: str | Path, name: str) -> Path:
    """The current metadata file, found the way Iceberg's Hadoop catalog finds it.

    Start at version-hint.text, then step forward while a newer vN.metadata.json exists: a writer
    killed between writing the metadata and updating the hint leaves the hint one version behind.
    """
    meta = Path(warehouse).resolve() / NAMESPACE / name / "metadata"
    hint = meta / "version-hint.text"
    if not hint.is_file():
        raise FileNotFoundError(f"No Iceberg table {NAMESPACE}.{name} under {warehouse}")
    version = int(hint.read_text(encoding="utf-8").strip())
    while (meta / f"v{version + 1}.metadata.json").is_file():
        version += 1
    path = meta / f"v{version}.metadata.json"
    if not path.is_file():
        raise FileNotFoundError(f"Missing {path}")
    return path


def load_table(warehouse: str | Path, name: str):
    from pyiceberg.table import StaticTable

    return StaticTable.from_metadata(str(metadata_path(warehouse, name)))


def read_table(warehouse: str | Path, name: str, snapshot_id: int | None = None):
    """The table as a pyarrow Table, at the current snapshot or at `snapshot_id` (time travel)."""
    return load_table(warehouse, name).scan(snapshot_id=snapshot_id).to_arrow()


def register(con, lake: str | Path, name: str, view: str, lake_format: str) -> None:
    """Expose one job output to DuckDB as `view`, from Parquet commits or from Iceberg."""
    if lake_format == "iceberg":
        con.register(view, read_table(lake, name))
        return
    from .files import committed_files

    con.read_parquet(committed_files(f"{lake}/{name}"), hive_partitioning=name.startswith("bronze_")).create_view(
        view
    )


def digest(con, view: str) -> str:
    """Order-independent digest of every row, to compare a table before and after compaction."""
    return con.execute(
        f"select coalesce(md5(string_agg(h, ',' order by h)), '') from "
        f"(select md5(cast(t as varchar)) h from {view} t)"
    ).fetchall()[0][0]


def commits(table) -> dict:
    """Streaming commits per (query id, epoch id); any count above 1 is a batch committed twice."""
    seen: dict[tuple[str, str], int] = {}
    other = 0
    for snap in table.snapshots():
        query, epoch = snap.summary.get(QUERY_ID), snap.summary.get(EPOCH_ID)
        if query is None or epoch is None:
            other += 1
            continue
        seen[(query, epoch)] = seen.get((query, epoch), 0) + 1
    return {
        "streaming_commits": sum(seen.values()),
        "queries": len({q for q, _ in seen}),
        "epochs_committed_twice": sorted(f"{q[:8]}:{e}" for (q, e), n in seen.items() if n > 1),
        "other_snapshots": other,
    }


def table_audit(warehouse: str | Path, name: str, as_of_ms: int | None = None) -> dict:
    import duckdb

    table = load_table(warehouse, name)
    con = duckdb.connect()
    con.register("now_rows", table.scan().to_arrow())
    cols = ", ".join(f'"{k}"' for k in KEYS[name])
    rows, distinct = con.execute(f"select count(*), count(distinct ({cols})) from now_rows").fetchall()[0]
    result = {
        "rows": rows,
        "distinct_keys": distinct,
        "duplicate_rows": rows - distinct,
        "snapshots": len(table.snapshots()),
        "data_files": sum(1 for _ in table.scan().plan_files()),
        "digest": digest(con, "now_rows"),
        **commits(table),
    }
    if as_of_ms is not None:
        earlier = [s for s in table.snapshots() if s.timestamp_ms <= as_of_ms]
        if earlier:
            snap = max(earlier, key=lambda s: s.timestamp_ms)
            con.register("then_rows", table.scan(snapshot_id=snap.snapshot_id).to_arrow())
            result["time_travel"] = {
                "snapshot_id": snap.snapshot_id,
                "committed_at": datetime.fromtimestamp(snap.timestamp_ms / 1000, timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "rows_then": con.execute("select count(*) from then_rows").fetchall()[0][0],
                # Rows present then but missing or changed now; 0 means history was only appended to.
                "rows_then_missing_now": con.execute(
                    "select count(*) from (select * from then_rows except all select * from now_rows)"
                ).fetchall()[0][0],
            }
    con.close()
    return result


def audit(warehouse: str | Path, as_of: str | None = None) -> dict:
    as_of_ms = None
    if as_of:
        as_of_ms = int(datetime.fromisoformat(as_of.replace("Z", "+00:00")).timestamp() * 1000)
    tables = {name: table_audit(warehouse, name, as_of_ms) for name in KEYS}
    return {
        "reader": "pyiceberg (no Spark)",
        "as_of": as_of,
        "tables": tables,
        "no_duplicate_rows": all(t["duplicate_rows"] == 0 for t in tables.values()),
        "no_epoch_committed_twice": all(not t["epochs_committed_twice"] for t in tables.values()),
        "history_append_only": all(t.get("time_travel", {}).get("rows_then_missing_now", 0) == 0
                                   for t in tables.values()),
    }


def _files_on_disk(warehouse: str | Path, name: str) -> int:
    return sum(1 for _ in (Path(warehouse).resolve() / NAMESPACE / name / "data").rglob("*.parquet"))


def maintain(warehouse: str | Path, retain_last: int = 1) -> dict:
    """Compact every table, then expire all but the newest snapshots. Content must not change."""
    import duckdb

    from .job import CATALOG, build_spark

    spark = build_spark(warehouse=str(warehouse))
    spark.sparkContext.setLogLevel("WARN")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    report = {}
    for name in KEYS:
        con = duckdb.connect()
        before_table = load_table(warehouse, name)
        con.register("before_rows", before_table.scan().to_arrow())
        before = {"rows": con.execute("select count(*) from before_rows").fetchall()[0][0],
                  "digest": digest(con, "before_rows"), "snapshots": len(before_table.snapshots()),
                  "data_files": sum(1 for _ in before_table.scan().plan_files()),
                  "files_on_disk": _files_on_disk(warehouse, name)}
        rewrite = spark.sql(
            f"CALL {CATALOG}.system.rewrite_data_files(table => '{NAMESPACE}.{name}', "
            "options => map('min-input-files', '2'))").collect()[0].asDict()
        expire = spark.sql(
            f"CALL {CATALOG}.system.expire_snapshots(table => '{NAMESPACE}.{name}', "
            f"older_than => TIMESTAMP '{now}', retain_last => {retain_last})").collect()[0].asDict()
        after_table = load_table(warehouse, name)
        con.register("after_rows", after_table.scan().to_arrow())
        after = {"rows": con.execute("select count(*) from after_rows").fetchall()[0][0],
                 "digest": digest(con, "after_rows"), "snapshots": len(after_table.snapshots()),
                 "data_files": sum(1 for _ in after_table.scan().plan_files()),
                 "files_on_disk": _files_on_disk(warehouse, name)}
        con.close()
        report[name] = {"before": before, "after": after,
                        "rewritten_files": rewrite.get("rewritten_data_files_count"),
                        "added_files": rewrite.get("added_data_files_count"),
                        "deleted_data_files": expire.get("deleted_data_files_count"),
                        "content_unchanged": before["rows"] == after["rows"] and before["digest"] == after["digest"]}
    spark.stop()
    return {"tables": report, "retain_last": retain_last,
            "all_content_unchanged": all(t["content_unchanged"] for t in report.values())}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("audit")
    a.add_argument("--warehouse", required=True)
    a.add_argument("--as-of", help="UTC time for the time-travel check, e.g. the moment of a SIGKILL")
    a.add_argument("--out")
    m = sub.add_parser("maintain")
    m.add_argument("--warehouse", required=True)
    m.add_argument("--retain-last", type=int, default=1)
    m.add_argument("--out")
    args = ap.parse_args()
    result = audit(args.warehouse, args.as_of) if args.cmd == "audit" else maintain(args.warehouse, args.retain_last)
    text = json.dumps(result, indent=2)
    if args.out:
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    print(text)
    ok = (result["no_duplicate_rows"] and result["no_epoch_committed_twice"] and result["history_append_only"]
          if args.cmd == "audit" else result["all_content_unchanged"])
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
