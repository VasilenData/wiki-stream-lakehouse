"""Catch-up benchmark: reprocess a captured hour from Kafka at full speed and compare the answer.

A job that was down (or a new job reading history) starts from the earliest offsets with a fresh
checkpoint and works through the backlog. This runs the real job that way (`--once`, Spark
availableNow), times it, and checks that it produces the same reverted edits as a reference run,
usually the live run that processed the same records as they arrived. Event-time watermarks and
deduplication make the answer independent of arrival speed, so the two should match exactly.

With --kill, one extra run is SIGKILLed while a micro-batch is in flight and restarted from its
checkpoint, as the live run was.

    python -m wikistream.catchup --reference-warehouse wh --edits-stats e.json --reverts-stats r.json \\
        --work /tmp/catchup --max-offsets 5000 20000 100000 --runs 3 --kill --out catchup.json
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import statistics
import subprocess
import sys
import time
from pathlib import Path

from .schema import REVERTS_TOPIC, TOPIC


def kafka_records(bootstrap: str, topics: tuple[str, ...]) -> dict[str, int]:
    """Records per topic, from the partitions' low and high watermarks."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "catchup-count", "enable.auto.commit": False})
    try:
        counts = {}
        metadata = consumer.list_topics(timeout=10).topics
        for topic in topics:
            total = 0
            for partition in metadata[topic].partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
                total += high - low
            counts[topic] = total
        return counts
    finally:
        consumer.close()


def joined_rows(lake: str | Path, lake_format: str) -> set[tuple[str, int, int]]:
    import duckdb

    from .lake import register

    con = duckdb.connect()
    register(con, lake, "reverted_edits", "joined", lake_format)
    rows = set(con.execute("select wiki, rev_id, seconds_to_revert from joined").fetchall())
    duplicates = con.execute("select count(*) - count(distinct (wiki, rev_id)) from joined").fetchall()[0][0]
    con.close()
    if duplicates:
        raise AssertionError(f"{duplicates} duplicate joined rows in {lake}")
    return rows


def stage_counts(lake: str | Path) -> dict[str, int]:
    import duckdb

    from .lake import register

    con = duckdb.connect()
    counts = {}
    for name in ("raw_kafka", "bronze_events", "bronze_reverts", "dead_letters"):
        register(con, lake, name, name, "parquet")
        counts[name] = con.execute(f"select count(*) from {name}").fetchall()[0][0]
    con.close()
    return counts


def processing_seconds(checkpoint: Path) -> float:
    """First offset log written to last commit written, across every query: time spent on batches, not start-up."""
    offsets = [f.stat().st_mtime for f in checkpoint.glob("*/offsets/*") if f.name.isdigit()]
    commits = [f.stat().st_mtime for f in checkpoint.glob("*/commits/*") if f.name.isdigit()]
    return round(max(commits) - min(offsets), 1)


def job_command(a: argparse.Namespace, lake: Path, checkpoint: Path, max_offsets: int) -> list[str]:
    return [sys.executable, "-m", "wikistream.job", "--bootstrap", a.bootstrap, "--join-reverts",
            "--revert-window", a.revert_window, "--out", str(lake), "--checkpoint", str(checkpoint),
            "--max-offsets", str(max_offsets)]


def timed_run(a: argparse.Namespace, run_dir: Path, max_offsets: int) -> dict:
    shutil.rmtree(run_dir, ignore_errors=True)
    run_dir.mkdir(parents=True)
    lake, checkpoint = run_dir / "lake", run_dir / "ck"
    start = time.monotonic()
    with (run_dir / "job.log").open("w", encoding="utf-8") as log:
        subprocess.run([*job_command(a, lake, checkpoint, max_offsets), "--once"], stdout=log,
                       stderr=subprocess.STDOUT, check=True, timeout=3600)
    seconds = time.monotonic() - start
    batches = len([p for p in (checkpoint / "raw_kafka" / "commits").iterdir() if p.name.isdigit()])
    return {"max_offsets": max_offsets, "seconds": round(seconds, 1),
            "processing_seconds": processing_seconds(checkpoint), "raw_batches": batches,
            "stages": stage_counts(lake), "joined": joined_rows(lake, "parquet")}


def killed_run(a: argparse.Namespace, run_dir: Path, max_offsets: int) -> dict:
    """SIGKILL the job (and its JVM) while a raw micro-batch is in flight, then finish from the checkpoint."""
    shutil.rmtree(run_dir, ignore_errors=True)
    run_dir.mkdir(parents=True)
    lake, checkpoint = run_dir / "lake", run_dir / "ck"
    cmd = job_command(a, lake, checkpoint, max_offsets)
    start = time.monotonic()
    killed_batch = None
    with (run_dir / "job1.log").open("w", encoding="utf-8") as log:
        process = subprocess.Popen([*cmd, "--trigger", "1 second"], stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True)
        batch, deadline = a.kill_at_batch, time.monotonic() + 1800
        try:
            while time.monotonic() < deadline and process.poll() is None:
                offsets = checkpoint / "raw_kafka" / "offsets" / str(batch)
                commit = checkpoint / "raw_kafka" / "commits" / str(batch)
                if offsets.exists() and not commit.exists():
                    os.killpg(process.pid, signal.SIGKILL)
                    killed_batch = batch
                    break
                if commit.exists():
                    batch += 1
                time.sleep(0.01)
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=60)
    if killed_batch is None:
        raise RuntimeError("never observed an in-flight batch to kill")
    with (run_dir / "job2.log").open("w", encoding="utf-8") as log:
        subprocess.run([*cmd, "--once"], stdout=log, stderr=subprocess.STDOUT, check=True, timeout=3600)
    seconds = time.monotonic() - start
    return {"max_offsets": max_offsets, "killed_in_batch": killed_batch, "seconds_including_restart": round(seconds, 1),
            "stages": stage_counts(lake), "joined": joined_rows(lake, "parquet")}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092"))
    ap.add_argument("--reference-warehouse", required=True, help="Iceberg warehouse of the live run")
    ap.add_argument("--edits-stats", required=True)
    ap.add_argument("--reverts-stats", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--revert-window", default="30 minutes")
    ap.add_argument("--max-offsets", type=int, nargs="+", default=[5000, 20000, 100000])
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--kill", action="store_true")
    ap.add_argument("--kill-at-batch", type=int, default=3)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()

    edits, reverts = (json.loads(Path(p).read_text(encoding="utf-8")) for p in (a.edits_stats, a.reverts_stats))
    captured_seconds = max(edits["ended_at"], reverts["ended_at"]) - min(edits["started_at"], reverts["started_at"])
    records = kafka_records(a.bootstrap, (TOPIC, REVERTS_TOPIC))
    total = sum(records.values())
    reference = joined_rows(a.reference_warehouse, "iceberg")
    work = Path(a.work)
    runs = []
    for max_offsets in a.max_offsets:
        for n in range(a.runs):
            result = timed_run(a, work / f"m{max_offsets}-r{n}", max_offsets)
            result["same_joined_rows_as_reference"] = result.pop("joined") == reference
            result["archive_complete"] = result["stages"]["raw_kafka"] == total
            print(json.dumps(result), flush=True)
            runs.append(result)
    summary = []
    for max_offsets in a.max_offsets:
        times = [r["seconds"] for r in runs if r["max_offsets"] == max_offsets]
        processing = [r["processing_seconds"] for r in runs if r["max_offsets"] == max_offsets]
        median, median_processing = statistics.median(times), statistics.median(processing)
        summary.append({"max_offsets": max_offsets, "median_seconds": median, "min_seconds": min(times),
                        "max_seconds": max(times), "median_processing_seconds": median_processing,
                        "records_per_second": round(total / median),
                        "records_per_second_processing": round(total / median_processing),
                        "times_real_time": round(captured_seconds / median, 1)})
    killed = None
    if a.kill:
        killed = killed_run(a, work / "killed", a.max_offsets[0])
        killed["same_joined_rows_as_reference"] = killed.pop("joined") == reference
        killed["archive_complete"] = killed["stages"]["raw_kafka"] == total
        print(json.dumps(killed), flush=True)
    report = {
        "what": "Reprocess a captured hour of live Wikipedia edits and revert tags from Kafka at full speed",
        "kafka_records": records,
        "captured_seconds": captured_seconds,
        "reference_joined_rows": len(reference),
        "machine": {"spark_master": "local[2]", "cpus_on_host": os.cpu_count()},
        "timing_note": "seconds: wall clock for the whole job process, including Spark start-up. "
        "processing_seconds: first offset log to last commit across all queries, from checkpoint file times.",
        "summary": summary,
        "runs": runs,
        "killed_run": killed,
        "all_match_reference": all(r["same_joined_rows_as_reference"] and r["archive_complete"] for r in runs)
        and (killed is None or (killed["same_joined_rows_as_reference"] and killed["archive_complete"])),
    }
    Path(a.out).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("summary", "all_match_reference")}, indent=2))
    raise SystemExit(0 if report["all_match_reference"] else 1)


if __name__ == "__main__":
    main()
