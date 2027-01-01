#!/usr/bin/env bash
# Live Iceberg run: job follows the live capture, SIGKILL mid-run, restart, drain. Mirrors scripts/live_run.sh.
set -uo pipefail
W=/work/jan1/wlive; cd /work/jan1/wiki-stream-lakehouse
export JAVA_HOME=/work/jdk/jdk-17.0.21.1+2 PATH=/work/jdk/jdk-17.0.21.1+2/bin:$PATH PYTHONPATH=src KAFKA_BOOTSTRAP=127.0.0.1:9092
T=$W/timeline.txt; stamp() { echo "$1 $(date -u +%FT%TZ)${2:+ $2}" >> "$T"; }
JOB=(/tmp/wvenv/bin/python -m wikistream.job --join-reverts --revert-window "30 minutes" --sink iceberg --out "$W/wh" --checkpoint "$W/ck")
rm -rf "$W/wh" "$W/ck"
stamp start
setsid "${JOB[@]}" > "$W/job1.log" 2>&1 &
PG=$!
sleep 900
stamp sigkill "pgid=$PG"
kill -KILL -- "-$PG" 2>/dev/null || true
sleep 45
stamp restart
setsid "${JOB[@]}" > "$W/job2.log" 2>&1 &
PG=$!
while kill -0 "$(cat $W/pe.pid)" 2>/dev/null || kill -0 "$(cat $W/pr.pid)" 2>/dev/null; do sleep 10; done
stamp producers_done
sleep 120
kill -TERM -- "-$PG" 2>/dev/null || true
sleep 20
kill -KILL -- "-$PG" 2>/dev/null || true
stamp drain
"${JOB[@]}" --once > "$W/job3.log" 2>&1
rc=$?
stamp done "rc=$rc"
