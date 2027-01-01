# Spark writes Apache Iceberg

`python -m wikistream.job --sink iceberg` writes the same six tables as the Parquet sink to [Apache Iceberg](https://iceberg.apache.org/) format-version 2 tables:

| Table | Partitioned by | Key checked by the audit |
|---|---|---|
| `raw_kafka` | none | topic, partition, offset |
| `bronze_events` | `dt` | wiki, id |
| `bronze_reverts` | `dt` | wiki, rev_id |
| `reverted_edits` | none | wiki, rev_id |
| `silver_wiki_minute` | none | window_start, wiki |
| `dead_letters` | none | source topic, partition, offset |

The catalog is Iceberg's Hadoop catalog (`lake.wiki.<table>` under `--out`), so a run needs no catalog service. Spark loads `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1`. Tables are created with plain DDL before the streams start, and each stream writes with `format("iceberg").toTable(...)`.

## Why a restart cannot add duplicates

Each micro-batch is one Iceberg commit. Spark's Iceberg sink writes the streaming query id and the micro-batch (epoch) id into the snapshot summary, and before committing it checks whether that epoch is already in the table. When Spark is killed after the commit but before its own checkpoint records the batch, the restart replays that batch and the sink skips it. Readers only ever see committed snapshots, so a half-written batch is invisible.

## The audit: checked without Spark

[`wikistream.lake`](../src/wikistream/lake.py) reads the tables with pyiceberg straight from the metadata files, so it is independent of the writer:

- **Keys.** Every key appears once in every table.
- **Commits.** No streaming query commits the same epoch twice, across every snapshot.
- **Time travel.** `--as-of <time>` reads each table at the last snapshot before that time and checks every row then is still in the table now. History only grows.
- **Metadata.** The current metadata file is found as the Hadoop catalog finds it: from `version-hint.text`, stepping forward if a writer was killed between writing a new metadata file and updating the hint.

```bash
PYTHONPATH=src python -m wikistream.lake audit --warehouse lake_ice --as-of 2027-01-01T06:05:15Z --out audit.json
PYTHONPATH=src python -m wikistream.lake maintain --warehouse lake_ice --out maintenance.json
```

## Maintenance

Streaming writes many small files: the 1 January run left 1,067 data files and 1,000 snapshots across the six tables. `maintain` runs Iceberg's own Spark procedures, `rewrite_data_files` (compaction) and `expire_snapshots` (keeping the latest), and compares an order-independent digest of each table before and after. On that run: 5 data files and 6 snapshots afterwards, every digest unchanged ([maintenance.json](evidence/iceberg-2027-01-01/maintenance.json)).

## Tests

- `tests/test_lake.py`, 9 unit tests on tables built with pyiceberg: clean commits, a batch committed twice, time travel, rewritten history, a stale version hint, a missing table, the DuckDB view, the digest, and the evidence builder reading Iceberg.
- `tests/test_e2e.py::test_iceberg_sink_survives_sigkill_and_matches_parquet`, on real Kafka and Spark in CI: SIGKILL during a micro-batch, restart, then the audit must find no duplicate and no epoch committed twice. The same input through the Parquet sink must give identical rows in all five data tables (compared both ways with `EXCEPT ALL`), and `maintain` must leave the content unchanged with fewer files.
- 8 seeded faults, each applied to a copy of the code, were all caught by these tests: an epoch committed twice going unreported, a stale version hint not followed, time travel reading the current snapshot, duplicate keys not counted, the evidence builder ignoring `--lake-format`, malformed JSON reaching `json_extract`, a restart not reusing its checkpoint, and `--sink iceberg` silently writing Parquet.

## Found on the way

The evidence builder parsed every Kafka value with DuckDB's `json_extract`. DuckDB 2.0 raises on invalid JSON instead of returning null, so one malformed message would have stopped the build. Both raw views now skip values that fail `json_valid`; malformed messages are still counted as dead letters by the streaming job.

## Limits

- Hadoop catalog on local disk: no catalog service, object storage or concurrent writers from other engines.
- Outputs are committed per table, not atomically across tables.
- The daily GitHub Actions run still writes Parquet.
