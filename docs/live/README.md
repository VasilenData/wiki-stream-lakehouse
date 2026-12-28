# Daily live runs

The [live daily](../../.github/workflows/live-daily.yml) workflow runs [`scripts/live_run.sh`](../../scripts/live_run.sh) on a GitHub-hosted runner every day at 05:17 UTC:

1. 30 minutes of live Wikimedia edits and 60 minutes of revert tags go through a single-broker Kafka into Spark.
2. At minute 20 the Spark job is killed with SIGKILL and restarted from its checkpoints.
3. After a drain, the evidence folder is built from the raw Kafka archive and the MediaWiki batch backfill matches the late reverts.
4. Both verifiers must pass before anything is committed.

Each run commits one folder, `docs/live/YYYY-MM-DD/`, and one row in [`history.csv`](history.csv). The last 14 folders stay in the tree; older ones remain in git history and their rows stay in the table. The first row is the 27 December 2026 local run, whose evidence lives in [`docs/evidence/`](../evidence/revert-join-2026-12-27/).

```bash
PYTHONPATH=src python -m wikistream.history verify docs/live/history.csv
```

This recomputes every row whose folder is still in the tree and reruns both verifiers on that folder, using only the Python standard library.

Each row describes one hour of public traffic on one day. The rates are not Wikipedia-wide averages, and a GitHub runner says nothing about cluster-scale throughput.
