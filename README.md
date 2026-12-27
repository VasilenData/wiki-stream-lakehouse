# Wikipedia streaming lakehouse

[![ci](https://github.com/VasilenData/wiki-stream-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/VasilenData/wiki-stream-lakehouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

**Which Wikipedia edits get undone, and how fast? Kafka and Spark join two live Wikimedia streams, edits and the revert tags that arrive later, and a batch recheck of the raw Kafka archive proves the streaming answer row for row.**

[Results page](https://vasilendata.github.io/projects/wiki-reverts/) · [Evidence folder](docs/evidence/revert-join-2026-12-27/) · [Join code](src/wikistream/job.py) · [Full evidence](docs/DETAILS.md)

## Result: live run, 27 December 2026

One local run on the public feed: edits for 60 minutes and revert tags for 90 minutes, so every edit had its full 30-minute window. Spark was killed with SIGKILL at minute 35 and restarted from its checkpoints.

- Kafka acknowledged **141,619 edit events and 1,427 revert events**. After the crash, the raw archive still holds exactly that many, one row per Kafka offset.
- The streaming join matched **356 reverted edits**. A plain Python join over the raw archive finds the same 356, row for row, with no duplicate join rows.
- **0.46% of 77,740 edits** were reverted within 30 minutes. Human edits were reverted **9x** as often as bot edits (0.63% vs 0.07%); on English Wikipedia the rate was 2.8%.
- Matched reverts came fast: median **72 seconds** after the edit, 90th percentile about 15 minutes.
- Of the 379 reverts whose original edit was in the stream, 356 arrived inside the 30-minute window and 23 after it.
- A stream window still sees only part of the picture. Of the 1,427 revert tags that arrived, only **35% undid an edit from the previous 30 minutes**; the median reverted edit was 8.0 hours old, and 57% were under a day old. Later reverts need a batch job, not a longer window.

`python -m wikistream.revert_report verify docs/evidence/revert-join-2026-12-27` rebuilds the join and recomputes every rate and lag above from the committed CSV files, using only the Python standard library.

## How the join works

1. The producer reads `mediawiki.revision-tags-change` and keeps only events that newly add MediaWiki's `mw-reverted` tag. Each carries the reverted revision's id and save time. Edit events keep their new revision id.
2. Both topics are parsed, validated, watermarked (2 minutes) and deduplicated. Spark joins on `(wiki, rev_id)` where the tag arrives between the edit and 30 minutes later, so join state is bounded by the window plus the watermark.
3. `raw_kafka` archives both topics' bytes and offsets before parsing. `revert_report` rebuilds the join from that archive without Spark, reconciles counts with the producers and writes the evidence folder.

## Run it

```bash
pip install -r requirements.txt
scripts/start_kafka.sh                                         # local Kafka, needs Java 17
PYTHONPATH=src python -m wikistream.producer --stream edits --seconds 3600 &
PYTHONPATH=src python -m wikistream.producer --stream reverts --seconds 5400 &
PYTHONPATH=src python -m wikistream.job --join-reverts           # stop it after the producers finish
PYTHONPATH=src python -m wikistream.analytics top_wikis
```

The script that ran the evidence run, including the SIGKILL and restart, is [`docs/evidence/revert-join-2026-12-27/run.sh`](docs/evidence/revert-join-2026-12-27/run.sh).

## Decisions

1. **A bounded join plus a batch recheck.** A 30-minute window keeps Spark's join state small and catches the fast reverts. The recheck is the test: if streaming and batch disagree, the evidence check fails.
2. **Watermark-bounded deduplication.** The `(wiki, id)` key for edits, `(wiki, rev_id)` for reverts and a 2-minute watermark catch duplicates within retained state and drop older events. Replays after state expires are not covered.
3. **Independent checkpoints, committed reads.** Each sink resumes from its own checkpoint, and DuckDB reads only files listed in Spark's commit metadata. Outputs are not committed atomically across sinks.

## Limits

- One local run: one Kafka broker, Spark in local mode. The rates describe that hour of Wikimedia traffic, not Wikipedia in general, and say nothing about cluster-scale throughput.
- Reverts tagged more than 30 minutes after the edit are not joined, by design. Reverts made without the `mw-reverted` tag are invisible to both joins.
- The Wikimedia feed has no durable cursor. The recheck proves Spark processed exactly what Kafka acknowledged, not that every feed event reached Kafka.
- Bronze holds accepted events only: unusable feed events are skipped, malformed messages go to dead letters, and late or duplicate records are dropped. Silver holds closed minute windows only, so `--once` leaves the newest minutes out.
- Interrupted replay can enqueue a partial prefix and does not reproduce original offsets, order or batch boundaries, so identical silver aggregates are not guaranteed.
- Terraform passes `fmt` and `validate` in CI but has not been applied to AWS. The job is not deployed on EMR or Glue.
- Spark writes plain Parquet. Iceberg is a first slice: `wikistream.iceberg_sink` appends event records to one local Iceberg table (SQLite catalog), tested in CI; Spark does not write it yet.
- An earlier 200-second run (2026-10-31) is described in [full evidence](docs/DETAILS.md); its raw files were not kept, which is why this run commits its evidence.

More: [full evidence](docs/DETAILS.md) · [streaming job](src/wikistream/job.py) · [evidence builder](src/wikistream/revert_report.py) · [producer](src/wikistream/producer.py)

**Stack:** Python, Kafka, Spark Structured Streaming, Parquet, DuckDB, pytest, GitHub Actions. Terraform for AWS is validated, not applied.

<sub>Built with AI assistance on public Wikimedia data.</sub>
