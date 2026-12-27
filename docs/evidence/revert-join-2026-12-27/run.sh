#!/usr/bin/env bash
# Live evidence run: 60 min of edits, 90 min of reverts, Spark join with a SIGKILL + restart at ~35 min.
set -u
export JAVA_HOME=$(ls -d /work/jdk/jdk-17*) PATH=$(ls -d /work/jdk/jdk-17*)/bin:/work/dec27/venv/bin:$PATH
export PYTHONPATH=/work/dec27/repos/wiki-stream-lakehouse/src KAFKA_BOOTSTRAP=127.0.0.1:9092
L=/work/dec27/live; cd /work/dec27/repos/wiki-stream-lakehouse
K=$(ls -d /work/dec27/kafka/kafka_2.13-*)
for t in wiki.recentchange wiki.reverts; do $K/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic $t >/dev/null 2>&1; done
sleep 5
for t in wiki.recentchange wiki.reverts; do $K/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic $t --partitions 3 --replication-factor 1; done
rm -rf $L/lake $L/ck
JOB="python -m wikistream.job --join-reverts --revert-window '30 minutes' --out $L/lake --checkpoint $L/ck"
echo "start $(date -u +%FT%TZ)" > $L/timeline.txt
setsid bash -c "$JOB" > $L/job1.log 2>&1 & echo $! > $L/job.pid
sleep 60   # let Spark start before data flows
python -m wikistream.producer --stream edits --seconds 3600 --stats $L/edits_stats.json > $L/prod_edits.log 2>&1 &
python -m wikistream.producer --stream reverts --seconds 5400 --stats $L/reverts_stats.json > $L/prod_reverts.log 2>&1 &
echo "producers $(date -u +%FT%TZ)" >> $L/timeline.txt
sleep 2100
JP=$(cat $L/job.pid); echo "sigkill $(date -u +%FT%TZ) pgid=$JP" >> $L/timeline.txt
kill -KILL -- -$JP; sleep 45
echo "restart $(date -u +%FT%TZ)" >> $L/timeline.txt
setsid bash -c "$JOB" > $L/job2.log 2>&1 & echo $! > $L/job.pid
wait_for() { while pgrep -f "wikistream.producer" >/dev/null; do sleep 20; done; }
wait_for
echo "producers_done $(date -u +%FT%TZ)" >> $L/timeline.txt
sleep 120
kill -TERM -- -$(cat $L/job.pid); sleep 20; kill -KILL -- -$(cat $L/job.pid) 2>/dev/null
echo "drain $(date -u +%FT%TZ)" >> $L/timeline.txt
eval "$JOB --once" > $L/job3.log 2>&1
echo "done $(date -u +%FT%TZ) rc=$?" >> $L/timeline.txt
