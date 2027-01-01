# Notes on this run

- Machine: a Linux VM with 17 CPUs. One Kafka 3.7.1 broker (KRaft, 3 partitions per topic), Spark 3.5.3 in local mode (`local[2]`) with the Iceberg Spark runtime 1.10.1, Java 17, Python 3.11, pyiceberg 0.12.0, DuckDB 2.0.1.
- `run.sh` is the script as it ran; paths under `/work` are local to that machine. The job ran with `--join-reverts --sink iceberg`, writing six Iceberg tables (format version 2) through a Hadoop catalog. It was killed with SIGKILL 15 minutes after it started, restarted 45 seconds later from the same checkpoints, stopped 2 minutes after both producers finished, and drained with `--once`, which exited with code 0. `timeline.txt` records each step.
- The Wikimedia stream dropped and reconnected a few times (3 times on edits, 14 on revert tags; see `producer_*.log`). Events sent during a reconnect gap never reached Kafka, so they are missing from both the streaming and the batch join.
- 3 of the 61,523 edit events are in the raw archive but not in bronze. They are Wikimedia Commons log entries stamped 12 November 2009 and 9 November 2013, far behind the 2-minute watermark, so Spark dropped them as late, as designed. None has a revision id, so no join could use them.
- The Iceberg warehouse and Spark checkpoints are not committed. `evidence.json` and the CSV files were written by `python -m wikistream.revert_report build --lake-format iceberg` from that warehouse, and `python -m wikistream.revert_report verify` rechecks them.

## Iceberg audit and maintenance

- `iceberg_audit.json`: `python -m wikistream.lake audit --as-of 2027-01-01T06:05:15Z`, run before any maintenance. It reads every table with pyiceberg (no Spark) and checks that each key appears once, that no streaming micro-batch (query id plus epoch id in the snapshot summary) was committed twice, and that every row in the snapshot just before the SIGKILL is still in the current table.
- `maintenance.json`: `python -m wikistream.lake maintain`, which runs Iceberg's `rewrite_data_files` and `expire_snapshots` procedures in Spark and compares an order-independent digest of each table before and after.
- `iceberg_audit_after_maintenance.json`: the same audit afterwards, without `--as-of`, because the older snapshots are gone.

## Catch-up benchmark

`catchup.json`: `python -m wikistream.catchup --max-offsets 5000 20000 100000 --runs 3 --kill`, run after the live run and before the batch job and maintenance, with nothing else heavy running. Each run replays both Kafka topics from the earliest offset with fresh checkpoints into its own warehouse, then compares its joined rows with the live run's. Wall time includes starting Spark; processing time is taken from the checkpoint files.

## Batch reconciliation

`python -m wikistream.backfill build docs/evidence/iceberg-2027-01-01` ran once on 2027-01-01 at 06:55 UTC (78 MediaWiki API calls, 21.5 seconds) and wrote `backfill.csv` and `backfill.json`. It assigns each of the 669 revert tags to one source: streaming join 128, raw archive 8 (tag after the window), MediaWiki API 532, unresolved 1. The API save time agrees with the tag event for all 668 matched rows. `python -m wikistream.backfill verify docs/evidence/iceberg-2027-01-01` recomputes every figure from the CSV.
