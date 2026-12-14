# Wikipedia streaming lakehouse

[![ci](https://github.com/VasilenData/wiki-stream-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/VasilenData/wiki-stream-lakehouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

**A local stream pipeline turns Wikimedia's public recent-change feed into queryable Parquet, while DuckDB reads only Spark-committed output.**

[Integration test](tests/test_e2e.py) · [Configuration](infra/terraform) · [Full evidence](docs/DETAILS.md)

## Result

- Historical live-feed run (2026-10-31): the producer sent **5,897 events in 200 seconds (29.5 per second)** and skipped 67 unusable events.
- Spark read all of it in one pass in **about 11 seconds** once it had started.
- **5,897 events landed in bronze**, matching the producer's reported count for that run.
- Bronze and silver together took **218 KB** of Parquet for those 5,897 events.

## Run it

```bash
pip install -r requirements.txt
scripts/start_kafka.sh                               # local Kafka, needs Java 17
PYTHONPATH=src python -m wikistream.producer --seconds 120
PYTHONPATH=src python -m wikistream.job --once       # or without --once to keep streaming
PYTHONPATH=src python -m wikistream.analytics top_wikis
```

## Decisions

1. **Watermark-bounded deduplication.** The `(wiki, id)` key and 2-minute watermark catch duplicates within retained state and drop older events. Replays after state expires are not covered by the test.
2. **Independent checkpoints, committed reads.** Each sink can resume, while DuckDB excludes orphan files by reading Spark commit metadata. The outputs are not committed atomically; the reader is local-only, and stable inspection requires stopped writers.

## Limits

- Metrics above are from the 2026-10-31 live-feed run, before raw archival and commit-aware reads. The self-recorded logs, input capture and artifact are not retained, so figures cannot be independently rechecked; they have not been remeasured for the new path.
- Bronze contains accepted events only: events the producer cannot normalize are skipped, malformed messages go to dead letters, and late or duplicate drops enter neither. Raw archives only Kafka-committed messages, not feed events lost before Kafka. Silver contains closed windows only, so `--once` leaves the newest minutes out.
- One broker and local Spark demonstrate logic, not cluster-scale throughput; 11 seconds says nothing about capacity. Dedup state is bounded; the test covers three injected duplicates, not arbitrary replays after expiry.
- SSE has no durable event cursor, so a count match does not prove lossless delivery. The broker-outage exercise is a single-node, retained-disk process test, not high availability, disk-loss recovery or lossless feed ingestion. Its 28-record fixture has 22 valid, three duplicate and three malformed records; no recovery time is asserted.
- Interrupted replay can enqueue a partial prefix and does not reproduce original offsets, order or batch boundaries. Re-batching can change watermark results, so identical silver aggregates are not guaranteed.
- Terraform passes `fmt` and `validate` in CI but is not applied to AWS. The job is not deployed on EMR or Glue; retention, lag alerting, durable cursor recovery and storage or power-failure drills remain deployment work.
- The streaming job still writes plain Parquet, with no table-level ACID or schema evolution. Iceberg is only a first slice: `wikistream.iceberg_sink` writes the event records to one local Iceberg table (SQLite catalog) and a test reads them back. Spark does not write it yet, and CI's unit job skips that test. S3 cost is a rough estimate based on about 2.5 million events a day and a few GB a month; check current AWS pricing.

More: [full evidence](docs/DETAILS.md) · [streaming job](src/wikistream/job.py) · [committed-file reader](src/wikistream/files.py) · [producer](src/wikistream/producer.py)

**Stack:** Python, Kafka, Spark Structured Streaming, Parquet, DuckDB, Terraform, AWS, pytest.
