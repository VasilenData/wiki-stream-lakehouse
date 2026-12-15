#!/usr/bin/env bash
# Start a single-node Kafka (KRaft mode, no ZooKeeper) for local development and CI.
# Needs Java 17+. Usage: scripts/start_kafka.sh [install_dir]
set -euo pipefail
DIR="${1:-$HOME/kafka-local}"
VER=3.7.1
mkdir -p "$DIR" && cd "$DIR"
DIR="$(pwd -P)"
if [ ! -d "kafka_2.13-$VER" ]; then
  for url in "https://archive.apache.org/dist/kafka/$VER/kafka_2.13-$VER.tgz" \
             "https://downloads.apache.org/kafka/$VER/kafka_2.13-$VER.tgz"; do
    echo "Downloading $url"
    curl -fSL --retry 3 --connect-timeout 20 --max-time 300 -o kafka.tgz "$url" && tar xzf kafka.tgz && break
    rm -f kafka.tgz
  done
  [ -d "kafka_2.13-$VER" ] || { echo "Could not download Kafka $VER" >&2; exit 1; }
fi
K="$DIR/kafka_2.13-$VER"
# Keep Java listeners and native clients on the same loopback address family.
cat > kraft.properties <<CFG
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$DIR/data
num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
CFG
rm -rf "$DIR/data"
"$K/bin/kafka-storage.sh" format -t "$("$K/bin/kafka-storage.sh" random-uuid)" -c kraft.properties >/dev/null
KAFKA_HEAP_OPTS="-Xmx1g" nohup "$K/bin/kafka-server-start.sh" "$DIR/kraft.properties" > kafka.log 2>&1 < /dev/null &
echo "$!" > kafka.pid
# Fail fast: each probe is capped (kafka-topics.sh alone can block for a minute
# per call when the broker is not listening), the broker process is checked on
# every pass, and the whole wait has a hard deadline.
WAIT="${KAFKA_START_TIMEOUT:-120}"
DEADLINE=$((SECONDS + WAIT))
while [ "$SECONDS" -lt "$DEADLINE" ]; do
  if ! kill -0 "$(cat kafka.pid)" 2>/dev/null; then
    echo "Kafka process exited early; last log lines:" >&2
    tail -n 40 kafka.log >&2 || true
    exit 1
  fi
  if timeout 10 "$K/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --list >/dev/null 2>&1; then
    echo "Kafka is up on 127.0.0.1:9092"
    exit 0
  fi
  sleep 2
done
echo "Kafka did not start within ${WAIT} s; see $DIR/kafka.log" >&2
tail -n 40 kafka.log >&2 || true
exit 1
