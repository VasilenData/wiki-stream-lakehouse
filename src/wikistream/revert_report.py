"""Evidence for the edit-revert join.

`build` reads committed Spark output and the raw Kafka archive, re-derives the join in plain
Python (no Spark), reconciles counts with the producers, measures revert lag and writes a small
evidence folder. `verify` recomputes every headline figure from that folder's CSV files with the
standard library only, so anyone can recheck the published numbers without Kafka or Spark.

    python -m wikistream.revert_report build --lake lake --edits-stats e.json --reverts-stats r.json \\
        --timeline timeline.txt --out docs/evidence/revert-join-2026-12-27
    python -m wikistream.revert_report verify docs/evidence/revert-join-2026-12-27
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from pathlib import Path

from .schema import REVERTS_TOPIC, TOPIC

LAG_BUCKETS = (120, 600, 1800, 3600, 86400)  # seconds: 2 min, 10 min, 30 min, 1 h, 1 day
MIN_WIKI_EDITS = 2000  # only report per-wiki rates where the denominator is meaningful


def percentile(values: list[int], p: float) -> int | None:
    """Nearest-rank percentile: deterministic and easy to recompute by hand."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p * len(ordered)) - 1)]


def batch_join(edits: dict, reverts: dict, window_seconds: int) -> dict:
    """The join the streaming job should produce, computed as a plain dictionary lookup.

    edits: (wiki, rev_id) -> event_ts. reverts: (wiki, rev_id) -> tagged_ts.
    Returns (wiki, rev_id) -> seconds from edit to revert tag, for 0 <= lag <= window.
    """
    joined = {}
    for key, tagged_ts in reverts.items():
        event_ts = edits.get(key)
        if event_ts is not None and 0 <= tagged_ts - event_ts <= window_seconds:
            joined[key] = tagged_ts - event_ts
    return joined


def metrics(reverts: dict, revert_rev_ts: dict, candidates: dict, candidate_bot: dict, streaming: dict,
            edit_counts: list[tuple[str, bool, int]], window_seconds: int) -> dict:
    """Headline figures, computed the same way by `build` and `verify`."""
    oracle = batch_join(candidates, reverts, window_seconds)
    lags = [reverts[k] - revert_rev_ts[k] for k in reverts]
    seen = [k for k in reverts if k in candidates]
    seen_lags = [reverts[k] - candidates[k] for k in seen]
    edits_total = sum(n for _, _, n in edit_counts)
    edits_bot = sum(n for _, bot, n in edit_counts if bot)
    joined_bot = sum(1 for k in streaming if candidate_bot.get(k))
    by_wiki: dict[str, int] = {}
    for wiki, _, n in edit_counts:
        by_wiki[wiki] = by_wiki.get(wiki, 0) + n
    joined_by_wiki: dict[str, int] = {}
    for wiki, _ in streaming:
        joined_by_wiki[wiki] = joined_by_wiki.get(wiki, 0) + 1
    wikis = sorted((w for w, n in by_wiki.items() if n >= MIN_WIKI_EDITS), key=lambda w: -by_wiki[w])

    def share(values, limit):
        return round(sum(1 for v in values if v <= limit) / len(values), 4) if values else None

    return {
        "window_seconds": window_seconds,
        "streaming_rows": len(streaming),
        "batch_rows": len(oracle),
        "streaming_equals_batch": streaming == oracle,
        "only_in_streaming": sorted(f"{w}:{r}" for w, r in streaming.keys() - oracle.keys()),
        "only_in_batch": sorted(f"{w}:{r}" for w, r in oracle.keys() - streaming.keys()),
        "revert_events": len(reverts),
        "revert_events_with_edit_seen": len(seen),
        "revert_events_with_edit_seen_beyond_window": sum(1 for v in seen_lags if v > window_seconds),
        "lag_seconds_all_reverts": {"p50": percentile(lags, .5), "p90": percentile(lags, .9),
                                    "p99": percentile(lags, .99)},
        "share_of_all_reverts_within": {str(b): share(lags, b) for b in LAG_BUCKETS},
        "lag_seconds_joined": {"p50": percentile(list(streaming.values()), .5),
                               "p90": percentile(list(streaming.values()), .9)},
        "edits_with_revision": edits_total,
        "reverted_within_window": len(streaming),
        "reverted_share": round(len(streaming) / edits_total, 5) if edits_total else None,
        "bot": {"edits": edits_bot, "reverted": joined_bot,
                "share": round(joined_bot / edits_bot, 5) if edits_bot else None},
        "human": {"edits": edits_total - edits_bot, "reverted": len(streaming) - joined_bot,
                  "share": round((len(streaming) - joined_bot) / (edits_total - edits_bot), 5)
                  if edits_total - edits_bot else None},
        "by_wiki": [{"wiki": w, "edits": by_wiki[w], "reverted": joined_by_wiki.get(w, 0),
                     "share": round(joined_by_wiki.get(w, 0) / by_wiki[w], 5)} for w in wikis],
    }


def _write_csv(path: Path, header: list[str], rows) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def build(a: argparse.Namespace) -> dict:
    import duckdb

    from .lake import register

    con = duckdb.connect()
    # Parquet: only files in Spark's commit log. Iceberg: the current snapshot, read by pyiceberg.
    fmt = getattr(a, "lake_format", "parquet")
    for name, view in (("raw_kafka", "raw"), ("reverted_edits", "joined"), ("bronze_events", "bronze"),
                       ("bronze_reverts", "bronze_r"), ("dead_letters", "dead")):
        register(con, a.lake, name, view, fmt)
    raw_counts = {t: {"rows": n, "distinct_offsets": d} for t, n, d in con.execute(
        'select topic, count(*), count(distinct (partition, "offset")) from raw group by 1').fetchall()}
    # Parse the raw archive here, independently of Spark's from_json, then deduplicate the way the
    # job does: edits on (wiki, id), reverts on (wiki, rev_id), keeping the first offset seen.
    # Invalid JSON is skipped, as the job sends it to dead letters (json_extract would raise on it).
    con.execute(f"""create view raw_edits as select * from (
        select json_extract_string(v, '$.wiki') wiki, try_cast(json_extract(v, '$.id') as bigint) id,
               try_cast(json_extract(v, '$.rev_id') as bigint) rev_id,
               try_cast(json_extract(v, '$.event_ts') as bigint) event_ts,
               try_cast(json_extract(v, '$.bot') as boolean) bot,
               row_number() over (partition by json_extract_string(v, '$.wiki'), json_extract(v, '$.id')
                                  order by "timestamp", partition, "offset") rn
        from (select decode(value) v, "timestamp", partition, "offset" from raw
              where topic = '{TOPIC}' and json_valid(decode(value))))
        where rn = 1 and wiki is not null and id is not null and event_ts is not null""")
    con.execute(f"""create view raw_reverts as select * from (
        select json_extract_string(v, '$.wiki') wiki, try_cast(json_extract(v, '$.rev_id') as bigint) rev_id,
               try_cast(json_extract(v, '$.rev_ts') as bigint) rev_ts,
               try_cast(json_extract(v, '$.tagged_ts') as bigint) tagged_ts,
               row_number() over (partition by json_extract_string(v, '$.wiki'), json_extract(v, '$.rev_id')
                                  order by "timestamp", partition, "offset") rn
        from (select decode(value) v, "timestamp", partition, "offset" from raw
              where topic = '{REVERTS_TOPIC}' and json_valid(decode(value))))
        where rn = 1 and wiki is not null and rev_id is not null and rev_ts is not null and tagged_ts is not null""")
    reverts_rows = con.execute("select wiki, rev_id, rev_ts, tagged_ts from raw_reverts order by 1, 2").fetchall()
    cand_rows = con.execute("""select e.wiki, e.rev_id, e.event_ts, e.bot from raw_edits e
        join raw_reverts r using (wiki, rev_id) order by 1, 2""").fetchall()
    count_rows = con.execute("""select wiki, coalesce(bot, false), count(*) from raw_edits
        where rev_id is not null group by 1, 2 order by 1, 2""").fetchall()
    joined_rows = con.execute("select wiki, rev_id, seconds_to_revert from joined order by 1, 2").fetchall()
    joined_dupes = len(joined_rows) - len({(w, r) for w, r, _ in joined_rows})
    stage = {
        "bronze_edits": con.execute("select count(*) from bronze").fetchone()[0],
        "raw_edits_after_dedup": con.execute("select count(*) from raw_edits").fetchone()[0],
        "bronze_reverts": con.execute("select count(*) from bronze_r").fetchone()[0],
        "raw_reverts_after_dedup": len(reverts_rows),
        "dead_letters": con.execute("select count(*) from dead").fetchone()[0],
        "joined_duplicate_rows": joined_dupes,
    }
    con.close()

    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    _write_csv(out / "reverts.csv", ["wiki", "rev_id", "rev_ts", "tagged_ts"], reverts_rows)
    _write_csv(out / "candidate_edits.csv", ["wiki", "rev_id", "event_ts", "bot"],
               [(w, r, t, int(bool(b))) for w, r, t, b in cand_rows])
    _write_csv(out / "edit_counts.csv", ["wiki", "bot", "edits"], [(w, int(b), n) for w, b, n in count_rows])
    _write_csv(out / "streaming_joined.csv", ["wiki", "rev_id", "seconds_to_revert"], joined_rows)

    producers = {name: json.loads(Path(p).read_text(encoding="utf-8"))
                 for name, p in (("edits", a.edits_stats), ("reverts", a.reverts_stats))}
    timeline = dict(line.split(" ", 1) for line in Path(a.timeline).read_text(encoding="utf-8").splitlines()
                    if " " in line)
    figures = _figures_from(out, a.window_seconds)
    reconcile = {
        topic: {"producer_acknowledged": producers[name]["acknowledged"],
                "archived_rows": raw_counts.get(topic, {}).get("rows", 0),
                "archived_distinct_offsets": raw_counts.get(topic, {}).get("distinct_offsets", 0)}
        for name, topic in (("edits", TOPIC), ("reverts", REVERTS_TOPIC))}
    evidence = {
        "what": "Live Wikimedia edits joined to later mw-reverted tags by a Spark stream-stream join",
        "lake_format": fmt,
        "producers": producers,
        "timeline_utc": {k: v.split()[0] for k, v in timeline.items()},
        "window_fully_observed": producers["reverts"]["ended_at"]
        >= producers["edits"]["ended_at"] + a.window_seconds,
        "kafka_reconciliation": reconcile,
        "archive_exact": all(r["producer_acknowledged"] == r["archived_rows"] == r["archived_distinct_offsets"]
                             for r in reconcile.values()),
        "stages": stage,
        "figures": figures,
    }
    (out / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    return evidence


def _figures_from(folder: Path, window_seconds: int) -> dict:
    def rows(name):
        with (folder / name).open(newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))

    reverts, rev_ts = {}, {}
    for r in rows("reverts.csv"):
        key = (r["wiki"], int(r["rev_id"]))
        reverts[key], rev_ts[key] = int(r["tagged_ts"]), int(r["rev_ts"])
    candidates, bot = {}, {}
    for r in rows("candidate_edits.csv"):
        key = (r["wiki"], int(r["rev_id"]))
        candidates[key], bot[key] = int(r["event_ts"]), r["bot"] == "1"
    streaming = {(r["wiki"], int(r["rev_id"])): int(r["seconds_to_revert"]) for r in rows("streaming_joined.csv")}
    counts = [(r["wiki"], r["bot"] == "1", int(r["edits"])) for r in rows("edit_counts.csv")]
    return metrics(reverts, rev_ts, candidates, bot, streaming, counts, window_seconds)


def verify(folder: str) -> list[str]:
    """Recompute the figures from the CSV files; return a list of mismatches (empty = verified)."""
    path = Path(folder)
    evidence = json.loads((path / "evidence.json").read_text(encoding="utf-8"))
    stated = evidence["figures"]
    recomputed = _figures_from(path, stated["window_seconds"])
    problems = [f"{k}: stated {stated.get(k)!r}, recomputed {v!r}" for k, v in recomputed.items()
                if stated.get(k) != v]
    if not recomputed["streaming_equals_batch"]:
        problems.append("streaming join output differs from the batch join of the same inputs")
    return problems


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--lake", required=True)
    b.add_argument("--lake-format", choices=("parquet", "iceberg"), default="parquet",
                   help="Parquet folders (Spark commit log) or the Iceberg warehouse from --sink iceberg")
    b.add_argument("--edits-stats", required=True)
    b.add_argument("--reverts-stats", required=True)
    b.add_argument("--timeline", required=True)
    b.add_argument("--window-seconds", type=int, default=1800)
    b.add_argument("--out", required=True)
    v = sub.add_parser("verify")
    v.add_argument("folder")
    a = ap.parse_args()
    if a.cmd == "build":
        ev = build(a)
        print(json.dumps({k: ev[k] for k in ("archive_exact", "window_fully_observed", "stages")}, indent=2))
        print(json.dumps({k: ev["figures"][k] for k in ("streaming_rows", "batch_rows", "streaming_equals_batch",
                                                         "revert_events", "reverted_share")}, indent=2))
    else:
        problems = verify(a.folder)
        for p in problems:
            print("MISMATCH", p)
        print("verified" if not problems else f"{len(problems)} mismatches")
        sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
