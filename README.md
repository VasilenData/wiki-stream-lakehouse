# Wikipedia streaming lakehouse

[![ci](https://github.com/VasilenData/wiki-stream-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/VasilenData/wiki-stream-lakehouse/actions/workflows/ci.yml)
[![live daily](https://github.com/VasilenData/wiki-stream-lakehouse/actions/workflows/live-daily.yml/badge.svg)](https://github.com/VasilenData/wiki-stream-lakehouse/actions/workflows/live-daily.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

**Which Wikipedia edits get undone, and how fast? Kafka and Spark join two live Wikimedia streams, edits and the revert tags that arrive later. A batch recheck of the raw Kafka archive proves the streaming answer row for row, and a batch job matches the late reverts the stream cannot: 1,425 of 1,427 (99.9%).**

[**Live monitor**](https://vasilendata.github.io/projects/wiki-reverts/live/) · [Results page](https://vasilendata.github.io/projects/wiki-reverts/) · [Daily run history](docs/live/history.csv) · [Evidence folder](docs/evidence/revert-join-2026-12-27/) · [Join code](src/wikistream/job.py) · [Batch job](src/wikistream/backfill.py) · [Full evidence](docs/DETAILS.md)

## Result: live run, 27 December 2026

One local run on the public feed: edits for 60 minutes and revert tags for 90 minutes, so every edit had its full 30-minute window. Spark was killed with SIGKILL at minute 35 and restarted from its checkpoints.

- Kafka acknowledged **141,619 edit events and 1,427 revert events**. After the crash, the raw archive still holds exactly that many, one row per Kafka offset.
- The streaming join matched **356 reverted edits**. A plain Python join over the raw archive finds the same 356, row for row, with no duplicate join rows.
- **0.46% of 77,740 edits** were reverted within 30 minutes. Human edits were reverted **9x** as often as bot edits (0.63% vs 0.07%); on English Wikipedia the rate was 2.8%.
- Matched reverts came fast: median **72 seconds** after the edit, 90th percentile about 15 minutes.
- Of the 379 reverts whose original edit was in the stream, 356 arrived inside the 30-minute window and 23 after it.
- A stream window still sees only part of the picture. Of the 1,427 revert tags that arrived, only **35% undid an edit from the previous 30 minutes**; the median reverted edit was 8.0 hours old, and 57% were under a day old. Later reverts need a batch job, not a longer window.

`python -m wikistream.revert_report verify docs/evidence/revert-join-2026-12-27` rebuilds the join and recomputes every rate and lag above from the committed CSV files, using only the Python standard library.

## Batch reconciliation: the reverts the stream misses (28 December 2026)

`wikistream.backfill` gives every one of the 1,427 revert tags from that run exactly one source for its edit:

| Matched by | Revert tags |
|---|---:|
| Streaming join (edit seen live, tag within 30 minutes) | 356 (24.9%) |
| Raw Kafka archive (edit seen live, tag after the window) | 23 |
| Public MediaWiki API (edit older than the capture) | 1,046 |
| Not matched (the API no longer returns the revision) | 2 |
| **Total matched** | **1,425 of 1,427 (99.9%)** |

- The API's save time equals the stream's for all 1,425 matched edits, so the two sources agree.
- **One bulk revert on Polish Wikipedia** undid 358 edits by a single bot account, made between September and 27 December, within about an hour. That is a quarter of all revert tags in the run. 11 editors with 10 or more reverted edits account for 34.5% of the matched reverts.
- **Who gets reverted, and how fast:** edits by temporary accounts were reverted after a median **8 minutes**, registered editors' after 1.4 hours, bots' after 3.4 days. The 30-minute window catches 59% of reverted temporary-account edits but under 5% of bot edits.
- So the window fits vandalism control, and the batch job covers cleanup that arrives days later.

The job batches 50 revisions per request with a descriptive User-Agent and `maxlag` (110 API calls, 40 seconds). Editor names never reach the committed CSV: each is replaced by a hash with a per-run salt that is discarded, so bulk reverts can be counted without naming anyone. `python -m wikistream.backfill verify docs/evidence/revert-join-2026-12-27` recomputes these figures from [`backfill.csv`](docs/evidence/revert-join-2026-12-27/backfill.csv) with the standard library.

## Daily live run on GitHub Actions (since 29 December 2026)

The whole exercise now repeats every day at 05:17 UTC on a fresh GitHub runner ([live-daily.yml](.github/workflows/live-daily.yml), [live_run.sh](scripts/live_run.sh)): 30 minutes of edits and 60 minutes of revert tags through Kafka and Spark, a SIGKILL at minute 20 and a restart from the checkpoints, a drain, then the batch job. A day is committed only if both verifiers pass: its evidence folder goes to `docs/live/YYYY-MM-DD/` and one row to [history.csv](docs/live/history.csv). The last 14 folders stay in the tree; every row stays in the history.

First run on Actions, 29 December 2026 ([run](https://github.com/VasilenData/wiki-stream-lakehouse/actions/runs/52418034965), [evidence](docs/live/2026-12-29/)):

- Kafka acknowledged **70,077 edit events and 895 revert tags**, and the raw archive holds exactly those after the SIGKILL and restart.
- The streaming join matched **144 reverted edits**, the same rows as the batch recheck, with 0 duplicates.
- Within 30 minutes, 0.50% of human edits and 0.04% of bot edits were reverted.
- The batch job matched **100.0%** of all revert tags (stream 144, archive 1, API 750, unresolved 0).

`python -m wikistream.history verify docs/live/history.csv` recomputes every row from its folder and reruns both verifiers on it, with the standard library only. The batch step calls Wikimedia's public API, which can refuse for minutes at a time; each request retries with backoff and logs why, and the step itself gets three tries. The first attempt on Actions failed exactly there (Wikidata kept refusing, and the log did not say why), which is why both were added.

## Live monitor in your browser (29 December 2026)

[Open the live monitor](https://vasilendata.github.io/projects/wiki-reverts/live/). It reads the same two Wikimedia streams over one connection and runs this pipeline's join on them in the browser: reverted edits as they happen, with a diff link, editor type (never the username), size change and time to revert, plus a time-to-revert histogram, the 30-minute revert rate once windows close, and a CSV download of the session. `?wiki=enwiki` limits it to one wiki; `?from=5` or `?from=15` replays that many minutes first.

The join is [web/revertjoin.mjs](web/revertjoin.mjs), the rules of `job.py` in plain JavaScript: same parsing, `(wiki, rev_id)` key, 30-minute window, 2-minute watermark with Spark's min policy across the two inputs, and deduplication within the watermark. How it is held to the pipeline:

- **Same rows as Spark.** [web/revertjoin.test.mjs](web/revertjoin.test.mjs) replays the recorded tagged edits and every revert tag of both live runs and gets exactly the rows Spark wrote: 356 (27 December) and 144 (29 December). The rows stay the same when events arrive up to 110 seconds out of order or are repeated after a reconnect, and a tag held back 400 seconds is counted as late and dropped. 15 Node tests; a mutation check (window off by one, 60-second watermark, max instead of min policy, no dedup) fails at least one test each.
- **One parser in two languages.** [web/fixtures/parse_cases.json](web/fixtures/parse_cases.json) holds 71 raw events, accepted and rejected, in both tag-stream shapes. [tests/test_parse_parity.py](tests/test_parse_parity.py) checks them against `schema.py`, the Node tests against the JavaScript. Both must return the same record.
- **Pinned.** The site serves a byte-for-byte copy of this file at commit `44fdee2`, and the site's CI fails if its SHA-256 changes. CI here runs the Node tests and the parity check on every push.

One difference: Spark advances the watermark once per micro-batch, the browser on every event, so it is at least as strict about late rows. The stream is about 6 MB a minute (measured 29 December 2026), so the page pauses in a background tab and after 40 minutes.

## Off a deprecated upstream stream, with a pinned contract (30 December 2026)

Wikimedia deprecated `mediawiki.revision-tags-change`, this pipeline's only source of revert tags, on 30 November 2026. Its replacement, `mediawiki.revision_tags_change.v1`, carries the same facts in a different shape. Before switching, both streams were recorded side by side for 15 minutes: **615 of 615 reverts matched** on `(wiki, rev_id)`, with the same save time and title for every one ([migration notes](docs/SCHEMA_CONTRACT.md), [evidence](docs/evidence/tags-stream-migration-2026-12-30/)). The producer, the daily run and the browser monitor now read the v1 stream.

- **Pinned upstream contract.** Wikimedia's official JSON Schemas for the versions the pipeline reads are pinned in [src/wikistream/schemas/](src/wikistream/schemas/) with each source file's SHA-256. The producer checks every raw event against the schema its `$schema` names and counts breaks and unpinned versions without dropping anything. In the parity capture, **all 82,933 events across three streams conformed**.
- **Daily drift check.** Each daily run asks Wikimedia's schema repository for new versions, deprecations and edits to pinned files, and [history.csv](docs/live/history.csv) records a `schema_breaks` count.
- 15 contract tests, 50 parity tests and 16 new shared parse cases; a 10-fault mutation check fails at least one test per fault.

## How the join works

1. The producer reads `mediawiki.revision_tags_change.v1` and keeps only events that newly add MediaWiki's `mw-reverted` tag. Each carries the reverted revision's id and save time. Edit events keep their new revision id.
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
PYTHONPATH=src python -m wikistream.backfill build docs/evidence/revert-join-2026-12-27   # batch: late reverts via the MediaWiki API
```

One full live run, as the daily workflow runs it: `KAFKA_HOME=/path/to/kafka_2.13-3.7.1 scripts/live_run.sh docs/live/$(date -u +%F)`. The script that ran the 27 December evidence run is [`docs/evidence/revert-join-2026-12-27/run.sh`](docs/evidence/revert-join-2026-12-27/run.sh).

## Decisions

1. **A bounded join plus batch jobs.** A 30-minute window keeps Spark's join state small and catches the fast reverts. A batch recheck is the test: if streaming and batch disagree, the evidence check fails. A separate batch job matches the late reverts instead of widening the window, which would have meant holding days of join state to catch bot cleanups.
2. **Watermark-bounded deduplication.** The `(wiki, id)` key for edits, `(wiki, rev_id)` for reverts and a 2-minute watermark catch duplicates within retained state and drop older events. Replays after state expires are not covered.
3. **Independent checkpoints, committed reads.** Each sink resumes from its own checkpoint, and DuckDB reads only files listed in Spark's commit metadata. Outputs are not committed atomically across sinks.

## Limits

- One Kafka broker and Spark in local mode, on one local machine for the 27 December run and on a GitHub runner for the daily runs. Each run's rates describe that hour of Wikimedia traffic, not Wikipedia in general, and say nothing about cluster-scale throughput.
- Reverts tagged more than 30 minutes after the edit are not joined by the stream, by design; the batch job matches them afterwards, after each daily run. Its bot label uses each editor's current user groups, not their groups at edit time. Reverts made without the `mw-reverted` tag are invisible to every join.
- The Wikimedia feed has no durable cursor. The recheck proves Spark processed exactly what Kafka acknowledged, not that every feed event reached Kafka.
- Bronze holds accepted events only: unusable feed events are skipped, malformed messages go to dead letters, and late or duplicate records are dropped. Silver holds closed minute windows only, so `--once` leaves the newest minutes out.
- Interrupted replay can enqueue a partial prefix and does not reproduce original offsets, order or batch boundaries, so identical silver aggregates are not guaranteed.
- Terraform passes `fmt` and `validate` in CI but has not been applied to AWS. The job is not deployed on EMR or Glue.
- Spark writes plain Parquet. Iceberg is a first slice: `wikistream.iceberg_sink` appends event records to one local Iceberg table (SQLite catalog), tested in CI; Spark does not write it yet.
- An earlier 200-second run (2026-10-31) is described in [full evidence](docs/DETAILS.md); its raw files were not kept, which is why this run commits its evidence.

More: [full evidence](docs/DETAILS.md) · [streaming job](src/wikistream/job.py) · [evidence builder](src/wikistream/revert_report.py) · [batch job](src/wikistream/backfill.py) · [producer](src/wikistream/producer.py)

**Stack:** Python, Kafka, Spark Structured Streaming, Parquet, DuckDB, MediaWiki API, JavaScript (EventSource, Node test runner), pytest, GitHub Actions. Terraform for AWS is validated, not applied.

<sub>Built with AI assistance on public Wikimedia data.</sub>
