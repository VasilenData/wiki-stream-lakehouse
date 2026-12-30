#!/usr/bin/env bash
# One live run: capture Wikimedia edits and revert tags into Kafka, join them in Spark,
# SIGKILL the job partway and restart it from its checkpoint, drain, then build and verify
# the evidence folder (stream join, raw-archive reconciliation, MediaWiki batch backfill).
#
# Usage: KAFKA_HOME=/path/to/kafka_2.13-3.7.1 scripts/live_run.sh OUT_DIR [WORK_DIR]
# Env:   EDIT_SECONDS (1800)  REVERT_SECONDS (3600)  KILL_AFTER (1200)  KAFKA_BOOTSTRAP (127.0.0.1:9092)
# Needs Java 17, a running broker (scripts/start_kafka.sh) and `pip install -r requirements.txt`.
set -euo pipefail
OUT=${1:?usage: live_run.sh OUT_DIR [WORK_DIR]}
WORK=${2:-$(mktemp -d)}
K=${KAFKA_HOME:?set KAFKA_HOME to the Kafka install directory}
EDIT_SECONDS=${EDIT_SECONDS:-1800}
REVERT_SECONDS=${REVERT_SECONDS:-3600}
KILL_AFTER=${KILL_AFTER:-1200}
export KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-127.0.0.1:9092}
export PYTHONPATH=${PYTHONPATH:-src}

mkdir -p "$OUT" "$WORK"
OUT=$(cd "$OUT" && pwd -P)
WORK=$(cd "$WORK" && pwd -P)
T="$WORK/timeline.txt"
: > "$T"
stamp() { echo "$1 $(date -u +%FT%TZ)${2:+ $2}" >> "$T"; }

for topic in wiki.recentchange wiki.reverts; do
  "$K/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 1
done
rm -rf "$WORK/lake" "$WORK/ck"
JOB=(python -m wikistream.job --join-reverts --revert-window "30 minutes"
     --out "$WORK/lake" --checkpoint "$WORK/ck")

stamp start
# setsid gives the job its own process group, so the kill below takes Spark's JVM with it.
setsid "${JOB[@]}" > "$WORK/job1.log" 2>&1 &
PG=$!
sleep 60  # let Spark start before data flows
python -m wikistream.producer --stream edits --seconds "$EDIT_SECONDS" \
  --stats "$WORK/edits_stats.json" > "$WORK/producer_edits.log" 2>&1 &
PE=$!
python -m wikistream.producer --stream reverts --seconds "$REVERT_SECONDS" \
  --stats "$WORK/reverts_stats.json" > "$WORK/producer_reverts.log" 2>&1 &
PR=$!
stamp producers

sleep "$KILL_AFTER"
stamp sigkill "pgid=$PG"
kill -KILL -- "-$PG" 2>/dev/null || true
sleep 45
stamp restart
setsid "${JOB[@]}" > "$WORK/job2.log" 2>&1 &
PG=$!

# Wait on the producers by PID. (A `pgrep -f wikistream.producer` loop also matches the shell
# that launched it and never returns; that is what stalled the 2026-12-27 run.)
wait "$PE" "$PR"
stamp producers_done
sleep 120  # let the last revert tags pass the watermark
kill -TERM -- "-$PG" 2>/dev/null || true
sleep 20
kill -KILL -- "-$PG" 2>/dev/null || true
stamp drain
rc=0
"${JOB[@]}" --once > "$WORK/job3.log" 2>&1 || rc=$?
stamp done "rc=$rc"
if [ "$rc" -ne 0 ]; then tail -n 60 "$WORK/job3.log" >&2; exit "$rc"; fi

python -m wikistream.revert_report build --lake "$WORK/lake" --edits-stats "$WORK/edits_stats.json" \
  --reverts-stats "$WORK/reverts_stats.json" --timeline "$T" --out "$OUT"
cp "$T" "$WORK/edits_stats.json" "$WORK/reverts_stats.json" "$OUT/"
tail -n 40 "$WORK/producer_edits.log" > "$OUT/producer_edits.log"
tail -n 40 "$WORK/producer_reverts.log" > "$OUT/producer_reverts.log"
# The batch step calls Wikimedia's public API, which can refuse for minutes at a time (rate limits,
# replica lag). It retries each request itself; here the whole step gets 3 tries, 2 minutes apart.
for attempt in 1 2 3; do
  if python -m wikistream.backfill build "$OUT"; then break; fi
  if [ "$attempt" -eq 3 ]; then echo "batch backfill failed 3 times" >&2; exit 1; fi
  echo "batch backfill failed (try $attempt of 3), retrying in 120 s" >&2
  sleep 120
done
python -m wikistream.revert_report verify "$OUT"
python -m wikistream.backfill verify "$OUT"
# Upstream contract: the producers' stats already count events per pinned schema version. This also
# asks Wikimedia's schema repository for new versions or deprecations. It records, never blocks.
python -m wikistream.contract upstream --out "$OUT/upstream_schemas.json" > /dev/null \
  || echo "upstream schema check could not reach schema.wikimedia.org" >&2
echo "live run complete: $OUT"
