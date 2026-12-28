# Notes on this run

- Machine: a Linux cloud VM. One Kafka 3.7.1 broker (KRaft, 3 partitions per topic), Spark 3.5.3 in local mode, Java 17, Python 3.11.
- `run.sh` is the script as it ran; paths under `/work/dec27` are local to that machine.
- Its wait loop (`pgrep -f wikistream.producer`) also matched the shell that launched it, so it never exited. Both producers had already finished (see `reverts_stats.json`, `ended_at`). The last two steps, stopping the streaming job and the final `--once` drain, were run by hand with the same commands; `timeline.txt` records when. The drain found no new input and exited with code 0.
- The Wikimedia stream dropped and reconnected a few times during the run (`producer_*.log`). Events sent during a reconnect gap never reached Kafka, so they are missing from both the streaming and the batch join.
- The Parquet lake and Spark checkpoints are not committed. `evidence.json` and the CSV files were written by `python -m wikistream.revert_report build` from that lake, and `python -m wikistream.revert_report verify` rechecks them.

## Batch reconciliation, 2026-12-28

`python -m wikistream.backfill build docs/evidence/revert-join-2026-12-27` ran once on 2026-12-28 at 07:23 UTC (110 MediaWiki API calls, 40 seconds) and wrote `backfill.csv` (one row per revert tag) and `backfill.json` (figures plus call counts). It assigns each of the 1,427 revert tags to one source: streaming join 356, raw archive 23 (tag after the window), MediaWiki API 1,046, unresolved 2 (revisions the API no longer returns). The API save time equals `rev_ts` from the tag event for all 1,425 matched rows.

Editor names are replaced by salted hashes; the salt is random per run and not stored, so a rerun gives different hashes and the same figures. The bot label is current membership of the `bot` user group, read at fetch time. `python -m wikistream.backfill verify docs/evidence/revert-join-2026-12-27` recomputes every figure from the CSV with the standard library.
