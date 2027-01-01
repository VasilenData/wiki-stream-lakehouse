"""End-to-end correctness test against a real Kafka broker and Spark.

Skipped unless KAFKA_BOOTSTRAP is set. It proves: dedupe, event-time windows, late-data
dropping and dead-lettering all behave as documented.
"""
import os
import shutil
import subprocess
import sys
import tempfile
import signal
import time
from pathlib import Path

import duckdb
import pytest

from wikistream.synthetic import scenario
from wikistream.files import committed_files

BOOT = os.getenv("KAFKA_BOOTSTRAP")
pytestmark = pytest.mark.skipif(not BOOT, reason="set KAFKA_BOOTSTRAP to run the integration test")


def test_pipeline_end_to_end():
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    from wikistream.schema import TOPIC
    admin = AdminClient({"bootstrap.servers": BOOT})
    admin.delete_topics([TOPIC])[TOPIC].result() if TOPIC in admin.list_topics(timeout=10).topics else None
    import time
    time.sleep(3)
    admin.create_topics([NewTopic(TOPIC, 1, 1)])[TOPIC].result()
    msgs, phase2, expected = scenario()
    p = Producer({"bootstrap.servers": BOOT})

    def publish(batch):
        for k, v in batch:
            p.produce(TOPIC, key=k, value=v)
        p.flush()

    def run_job(d):
        subprocess.run([sys.executable, "-m", "wikistream.job", "--once", "--out", f"{d}/lake",
                        "--checkpoint", f"{d}/ck", "--bootstrap", BOOT], check=True, timeout=600)

    d = tempfile.mkdtemp()
    try:
        publish(msgs)
        run_job(d)           # batch 1: advances the watermark past minutes 0 and 1
        publish(phase2)      # late and malformed events arrive afterwards
        run_job(d)           # batch 2: same checkpoint, so the watermark is remembered
        con = duckdb.connect()
        con.read_parquet(committed_files(f'{d}/lake/silver_wiki_minute')).create_view('silver')
        con.read_parquet(committed_files(f'{d}/lake/bronze_events')).create_view('bronze')
        con.read_parquet(committed_files(f'{d}/lake/dead_letters')).create_view('dead')
        con.read_parquet(committed_files(f'{d}/lake/raw_kafka')).create_view('raw_kafka')
        rows = con.execute("SELECT wiki, epoch(window_start)::BIGINT, edits, bot_edits FROM silver").fetchall()
        got = {(w, s): (e, b) for w, s, e, b in rows}
        for key, val in expected.items():
            assert got[key] == val, (key, got)
        n_bronze = con.execute('SELECT count(*) FROM bronze').fetchone()[0]
        assert n_bronze == 6 + 4 + 1  # duplicates and late events removed
        shared = con.execute('SELECT wiki FROM bronze WHERE id = 1').fetchall()
        assert set(shared) == {("enwiki",), ("dewiki",)}  # rcid is local to a wiki
        n_dead = con.execute('SELECT count(*) FROM dead').fetchone()[0]
        assert n_dead == 2
        assert con.execute('SELECT count(*) FROM raw_kafka').fetchone()[0] == len(msgs) + len(phase2)
        assert con.execute('SELECT count(distinct (topic, partition, "offset")) FROM raw_kafka').fetchone()[0] == 18
        con.close()
    finally:
        shutil.rmtree(d, ignore_errors=True)


@pytest.mark.skipif(os.name != 'posix', reason='CI uses POSIX process-group SIGKILL, including the Spark JVM')
def test_inflight_crash_recovery_and_missing_offsets_fail_closed(tmp_path):
    """Kill at an observed offset-log/commit-log barrier, not after a fixed delay."""
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    from wikistream.schema import TOPIC, encode
    from wikistream.synthetic import BASE, make

    admin = AdminClient({'bootstrap.servers': BOOT})
    if TOPIC in admin.list_topics(timeout=10).topics:
        admin.delete_topics([TOPIC])[TOPIC].result()
        time.sleep(3)
    admin.create_topics([NewTopic(TOPIC, 1, 1)])[TOPIC].result()
    producer = Producer({'bootstrap.servers': BOOT})

    def send(messages):
        for key, value in messages:
            producer.produce(TOPIC, key=key, value=value)
        assert producer.flush(30) == 0

    lake, checkpoint = tmp_path / 'lake', tmp_path / 'checkpoint'
    cmd = [sys.executable, '-m', 'wikistream.job', '--bootstrap', BOOT,
           '--out', str(lake), '--checkpoint', str(checkpoint)]
    initial, _, _ = scenario()
    send(initial)
    subprocess.run([*cmd, '--once'], check=True, timeout=600)
    with duckdb.connect() as con:
        assert con.read_parquet(committed_files(lake / 'raw_kafka')).count('*').fetchall()[0][0] == len(initial)
    previous = [int(p.name) for p in (checkpoint / 'raw_kafka/commits').iterdir() if p.name.isdigit()]
    next_batch = max(previous) + 1
    new = [encode(make(2000 + i, 'enwiki', BASE + 700)) for i in range(1000)]
    new.append(encode(make(5000, 'enwiki', BASE + 1500)))
    send(new)
    log_path = tmp_path / 'interrupted-driver.log'
    with log_path.open('w', encoding='utf-8') as log:
        process = subprocess.Popen([*cmd, '--max-offsets', '100'], stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True)
        deadline = time.monotonic() + 240
        try:
            while time.monotonic() < deadline:
                assert process.poll() is None, log_path.read_text(encoding='utf-8')[-8000:]
                offsets = checkpoint / 'raw_kafka/offsets' / str(next_batch)
                commit = checkpoint / 'raw_kafka/commits' / str(next_batch)
                if offsets.exists() and not commit.exists():
                    os.killpg(process.pid, signal.SIGKILL)
                    break
                if commit.exists():
                    next_batch += 1
                time.sleep(0.01)  # Poll a durable batch-state condition, not a timing guess.
            else:
                pytest.fail('Never observed an in-flight raw batch')
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=30)
    assert process.returncode != 0
    subprocess.run([*cmd, '--once'], check=True, timeout=600)
    files = committed_files(lake / 'bronze_events')
    # A crash can leave data files outside the commit manifest. Inject one even
    # if this particular SIGKILL happened before a task wrote its first file.
    shutil.copy2(files[0], Path(files[0]).with_name('orphan-from-uncommitted-task.parquet'))
    with duckdb.connect() as con:
        con.read_parquet(committed_files(lake / 'raw_kafka')).create_view('raw_kafka')
        con.read_parquet(committed_files(lake / 'bronze_events')).create_view('bronze')
        assert con.execute('select count(*) from raw_kafka').fetchone()[0] == len(initial) + len(new)
        assert con.execute('select count(distinct (topic, partition, "offset")) from raw_kafka').fetchone()[0] == len(initial) + len(new)
        assert con.execute('select count(*) from bronze').fetchone()[0] == 11 + len(new)
        assert con.execute('select count(distinct (wiki,id)) from bronze').fetchone()[0] == 11 + len(new)

    # Recreate the source with fewer offsets: continuing from this checkpoint
    # must report data loss, not silently start again at zero.
    admin.delete_topics([TOPIC])[TOPIC].result()
    time.sleep(3)
    admin.create_topics([NewTopic(TOPIC, 1, 1)])[TOPIC].result()
    producer = Producer({'bootstrap.servers': BOOT})
    send([encode(make(9000, 'enwiki', BASE + 2000))])
    failed = subprocess.run([*cmd, '--once'], capture_output=True, text=True, timeout=600)
    assert failed.returncode != 0
    assert 'failOnDataLoss' in failed.stdout + failed.stderr


def test_reverts_join_end_to_end(tmp_path):
    """Edits and later reverts meet in a watermarked stream-stream join with known answers."""
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    from wikistream.schema import REVERTS_TOPIC, TOPIC
    from wikistream.synthetic import revert_scenario

    admin = AdminClient({'bootstrap.servers': BOOT})
    existing = admin.list_topics(timeout=10).topics
    stale = [t for t in (TOPIC, REVERTS_TOPIC) if t in existing]
    if stale:
        for future in admin.delete_topics(stale).values():
            future.result()
        time.sleep(3)
    for future in admin.create_topics([NewTopic(t, 1, 1) for t in (TOPIC, REVERTS_TOPIC)]).values():
        future.result()
    edits, reverts, expected = revert_scenario()
    producer = Producer({'bootstrap.servers': BOOT})
    for topic, batch in ((TOPIC, edits), (REVERTS_TOPIC, reverts)):
        for key, value in batch:
            producer.produce(topic, key=key, value=value)
    assert producer.flush(30) == 0

    lake = tmp_path / 'lake'
    subprocess.run([sys.executable, '-m', 'wikistream.job', '--once', '--join-reverts', '--bootstrap', BOOT,
                    '--out', str(lake), '--checkpoint', str(tmp_path / 'ck')], check=True, timeout=600)
    with duckdb.connect() as con:
        con.read_parquet(committed_files(lake / 'reverted_edits')).create_view('joined')
        con.read_parquet(committed_files(lake / 'bronze_reverts')).create_view('reverts')
        con.read_parquet(committed_files(lake / 'raw_kafka')).create_view('raw_kafka')
        con.read_parquet(committed_files(lake / 'dead_letters')).create_view('dead')
        got = {(w, r): s for w, r, s in con.execute(
            'select wiki, rev_id, seconds_to_revert from joined').fetchall()}
        assert got == expected
        assert con.execute('select count(*) from joined').fetchone()[0] == len(expected)  # no duplicates
        assert con.execute('select count(*) from reverts').fetchone()[0] == 6  # one duplicate dropped
        assert con.execute("select count(*) from dead where source_topic = 'wiki.reverts'").fetchone()[0] == 1
        by_topic = dict(con.execute('select topic, count(*) from raw_kafka group by 1').fetchall())
        assert by_topic == {TOPIC: len(edits), REVERTS_TOPIC: len(reverts)}


@pytest.mark.skipif(os.name != 'posix', reason='CI uses POSIX process-group SIGKILL, including the Spark JVM')
def test_iceberg_sink_survives_sigkill_and_matches_parquet(tmp_path):
    """Spark writes Iceberg tables. A SIGKILL during a micro-batch and a restart add no duplicate rows;
    pyiceberg (no Spark) reads the same answers the Parquet sink gives; compaction changes no content."""
    pytest.importorskip('pyiceberg')
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    from wikistream.lake import audit, read_table
    from wikistream.schema import encode
    from wikistream.synthetic import BASE, make, revert_scenario

    # Own topics, so this test never touches the default ones.
    topics = ('it.iceberg.edits', 'it.iceberg.reverts')
    admin = AdminClient({'bootstrap.servers': BOOT})
    stale = [t for t in topics if t in admin.list_topics(timeout=10).topics]
    if stale:
        for future in admin.delete_topics(stale).values():
            future.result()
        time.sleep(3)
    for future in admin.create_topics([NewTopic(t, 1, 1) for t in topics]).values():
        future.result()
    edits, reverts, expected = revert_scenario()
    # 600 more edits within two minutes of each other, so the batch size never makes one late.
    extra = [encode(make(3000 + i, 'enwiki', BASE + 40 + i % 60, rev_id=50_000 + i)) for i in range(600)]
    producer = Producer({'bootstrap.servers': BOOT})
    for topic, batch in ((topics[0], edits + extra), (topics[1], reverts)):
        for key, value in batch:
            producer.produce(topic, key=key, value=value)
    assert producer.flush(30) == 0

    warehouse, checkpoint = tmp_path / 'warehouse', tmp_path / 'ck'
    base = [sys.executable, '-m', 'wikistream.job', '--bootstrap', BOOT, '--join-reverts',
            '--topic', topics[0], '--reverts-topic', topics[1]]
    iceberg = [*base, '--sink', 'iceberg', '--out', str(warehouse), '--checkpoint', str(checkpoint)]
    log_path = tmp_path / 'killed-driver.log'
    with log_path.open('w', encoding='utf-8') as log:
        process = subprocess.Popen([*iceberg, '--max-offsets', '100', '--trigger', '1 second'], stdout=log,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        batch, deadline = 1, time.monotonic() + 300
        try:
            while time.monotonic() < deadline:
                assert process.poll() is None, log_path.read_text(encoding='utf-8')[-8000:]
                offsets = checkpoint / 'raw_kafka/offsets' / str(batch)
                commit = checkpoint / 'raw_kafka/commits' / str(batch)
                if offsets.exists() and not commit.exists():
                    os.killpg(process.pid, signal.SIGKILL)  # batch `batch` is in flight
                    break
                if commit.exists():
                    batch += 1
                time.sleep(0.01)
            else:
                pytest.fail('Never observed an in-flight raw batch')
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=30)
    subprocess.run([*iceberg, '--once'], check=True, timeout=600)  # restart from the same checkpoint
    lake = tmp_path / 'lake'
    subprocess.run([*base, '--once', '--out', str(lake), '--checkpoint', str(tmp_path / 'ck-parquet')],
                   check=True, timeout=600)

    report = audit(warehouse)
    assert report['no_duplicate_rows'] and report['no_epoch_committed_twice'], report
    assert report['tables']['raw_kafka']['rows'] == len(edits) + len(extra) + len(reverts)
    joined = read_table(warehouse, 'reverted_edits').to_pylist()
    assert {(r['wiki'], r['rev_id']): r['seconds_to_revert'] for r in joined} == expected
    with duckdb.connect() as con:
        checks = {'raw_kafka': 'topic, partition, "offset"', 'bronze_events': 'wiki, id',
                  'bronze_reverts': 'wiki, rev_id', 'reverted_edits': 'wiki, rev_id, seconds_to_revert',
                  'silver_wiki_minute': 'window_start, wiki, edits, bot_edits'}
        for name, cols in checks.items():
            con.register('ice', read_table(warehouse, name))
            parquet = committed_files(lake / name)
            con.read_parquet(parquet, hive_partitioning=name.startswith('bronze_')).create_view('pq')
            assert con.execute(f'select {cols} from ice except all select {cols} from pq').fetchall() == [], name
            assert con.execute(f'select {cols} from pq except all select {cols} from ice').fetchall() == [], name
            con.unregister('ice')
            con.execute('drop view pq')

    out = tmp_path / 'maintenance.json'
    subprocess.run([sys.executable, '-m', 'wikistream.lake', 'maintain', '--warehouse', str(warehouse),
                    '--out', str(out)], check=True, timeout=600)
    import json
    done = json.loads(out.read_text(encoding='utf-8'))
    assert done['all_content_unchanged']
    raw = done['tables']['raw_kafka']
    assert raw['after']['data_files'] < raw['before']['data_files'] and raw['after']['snapshots'] == 1
