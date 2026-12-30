#!/usr/bin/env bash
# Start a single-node Kafka (KRaft mode, no ZooKeeper) for local development and CI.
# Needs Java 17+. Usage: scripts/start_kafka.sh [install_dir]
set -euo pipefail
DIR="${1:-$HOME/kafka-local}"
VER=3.7.1
# SHA-512 published by Apache at archive.apache.org/dist/kafka/3.7.1/kafka_2.13-3.7.1.tgz.sha512
SHA512=78e985235d245ba9e2951a82e723a62b8aba8b74a2c8376f7271906af715a36de9142c446096f13fd4bff3a4c10f1d080eb924e91e2256ec2db779906fd6737d
# Older releases leave downloads.apache.org, so the archive comes first. KAFKA_MIRRORS overrides
# the list (space separated base URLs); the tests use it to serve local files.
MIRRORS="${KAFKA_MIRRORS:-https://archive.apache.org/dist/kafka https://downloads.apache.org/kafka}"
mkdir -p "$DIR" && cd "$DIR"
DIR="$(pwd -P)"
# Keep Kafka's own logs out of the install folder, so CI can cache the folder as it was unpacked.
export LOG_DIR="${LOG_DIR:-$DIR/logs}"
sha512_of() { if command -v sha512sum >/dev/null; then sha512sum "$1"; else shasum -a 512 "$1"; fi | cut -d' ' -f1; }
if [ ! -d "kafka_2.13-$VER" ]; then
  for base in $MIRRORS; do
    url="$base/$VER/kafka_2.13-$VER.tgz"
    echo "Downloading $url"
    # --retry-all-errors also retries resets and refused connections (curl exit 7 and 35),
    # which plain --retry skips. A reset from archive.apache.org failed the 2026-12-29 daily run.
    if curl -fSL --retry 5 --retry-all-errors --retry-delay 5 --connect-timeout 20 --max-time 300 -o kafka.tgz "$url"; then
      got="$(sha512_of kafka.tgz)"
      if [ "$got" = "$SHA512" ]; then
        tar xzf kafka.tgz && rm -f kafka.tgz && break
        echo "Could not unpack $url, trying the next mirror" >&2
        rm -rf "kafka_2.13-$VER"
      else
        echo "Checksum mismatch for $url (got ${got:0:16}...), trying the next mirror" >&2
      fi
    fi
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
