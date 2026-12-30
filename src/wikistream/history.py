"""Operating history of the daily live run: one row per day in docs/live/history.csv.

Each row is computed from that day's evidence folder (evidence.json from the stream join and
backfill.json from the batch job), so `verify` can recompute it. The last 14 daily folders are
kept; older rows stay in the history as recorded.

    python -m wikistream.history append docs/live/2026-12-29 --history docs/live/history.csv --run-url URL
    python -m wikistream.history prune docs/live --keep 14
    python -m wikistream.history verify docs/live/history.csv
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import shutil
import sys
from pathlib import Path

FIELDS = (
    "date", "evidence", "run_url", "capture_minutes", "edits", "revert_tags",
    "archive_exact", "streaming_equals_batch", "window_fully_observed", "restarted_after_sigkill", "joined_duplicate_rows",
    "dead_letters", "joined_within_30m", "human_edits", "human_reverted_30m", "human_pct",
    "bot_edits", "bot_reverted_30m", "bot_pct", "matched_pct", "matched_stream", "matched_archive",
    "matched_api", "unresolved", "bot_share_of_reverts_pct", "median_hours_temporary",
    "median_hours_registered", "median_hours_bot", "schema_breaks",
)
DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _pct(part: int, whole: int) -> str:
    return f"{100 * part / whole:.2f}" if whole else ""


def _schema_breaks(producers: dict) -> int | None:
    """Events that broke their pinned upstream schema or named an unpinned version, over both
    producers. None for runs from before the contract was recorded (until 30 December 2026)."""
    found = [p["schema"] for p in producers.values() if isinstance(p.get("schema"), dict)]
    if not found:
        return None
    return sum(s["nonconforming"] + s["unpinned_version"] for s in found)


def row(folder: Path, date: str, run_url: str = "", root: Path | None = None) -> dict[str, str]:
    """The history row for one evidence folder; every value is a string, as it is stored."""
    e = json.loads((folder / "evidence.json").read_text(encoding="utf-8"))
    b = json.loads((folder / "backfill.json").read_text(encoding="utf-8"))
    f, s, p = e["figures"], e["stages"], e["producers"]
    timeline = e.get("timeline_utc", {})
    human, bot = f["human"], f["bot"]
    medians = b["median_hours_to_revert"]
    values = {
        "date": date,
        "evidence": folder.resolve().relative_to(root.resolve()).as_posix() if root else folder.as_posix(),
        "run_url": run_url,
        "capture_minutes": round(p["edits"]["seconds"] / 60),
        "edits": p["edits"]["acknowledged"],
        "revert_tags": p["reverts"]["acknowledged"],
        "archive_exact": e["archive_exact"],
        "streaming_equals_batch": f["streaming_equals_batch"],
        "window_fully_observed": e["window_fully_observed"],
        "restarted_after_sigkill": "sigkill" in timeline and "restart" in timeline,
        "joined_duplicate_rows": s["joined_duplicate_rows"],
        "dead_letters": s["dead_letters"],
        "joined_within_30m": f["streaming_rows"],
        "human_edits": human["edits"],
        "human_reverted_30m": human["reverted"],
        "human_pct": _pct(human["reverted"], human["edits"]),
        "bot_edits": bot["edits"],
        "bot_reverted_30m": bot["reverted"],
        "bot_pct": _pct(bot["reverted"], bot["edits"]),
        "matched_pct": b["matched_pct"],
        "matched_stream": b["matched_by"]["stream"],
        "matched_archive": b["matched_by"]["archive"],
        "matched_api": b["matched_by"]["api"],
        "unresolved": b["matched_by"]["unresolved"],
        "bot_share_of_reverts_pct": b["editor_types_pct"]["bot"],
        "median_hours_temporary": medians.get("temporary", ""),
        "median_hours_registered": medians.get("registered", ""),
        "median_hours_bot": medians.get("bot", ""),
        "schema_breaks": _schema_breaks(p),
    }
    return {k: "" if values[k] is None else str(values[k]).lower() if isinstance(values[k], bool) else str(values[k])
            for k in FIELDS}


def read(history: Path) -> list[dict[str, str]]:
    if not history.exists():
        return []
    with history.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def write(history: Path, rows: list[dict[str, str]]) -> None:
    history.parent.mkdir(parents=True, exist_ok=True)
    tmp = history.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS, lineterminator="\n")
        w.writeheader()
        w.writerows(sorted(rows, key=lambda r: r["date"]))
    tmp.replace(history)


def append(folder: Path, history: Path, date: str | None = None, run_url: str = "") -> dict[str, str]:
    """Add (or, for a rerun on the same day, replace) the row for this folder."""
    date = date or folder.name
    if not DAY.match(date):
        raise ValueError(f"date must be YYYY-MM-DD, got {date!r}")
    new = row(folder, date, run_url, root=history.parent.parent.parent)
    write(history, [r for r in read(history) if r["date"] != date] + [new])
    return new


def prune(live: Path, keep: int = 14) -> list[str]:
    """Delete all but the newest `keep` daily folders; return the removed dates."""
    days = sorted(p for p in live.iterdir() if p.is_dir() and DAY.match(p.name))
    removed = days[:-keep] if keep else days
    for p in removed:
        shutil.rmtree(p)
    return [p.name for p in removed]


def verify(history: Path) -> list[str]:
    """Recompute every row whose evidence folder is still in the repo and recheck that folder."""
    from . import backfill, revert_report

    root = history.parent.parent.parent
    rows, problems = read(history), []
    dates = [r["date"] for r in rows]
    if dates != sorted(set(dates)):
        problems.append("dates are not unique and in order")
    for r in rows:
        folder = root / r["evidence"]
        if not folder.is_dir():
            continue  # pruned: the row stays as recorded
        again = row(folder, r["date"], r["run_url"], root=root)
        problems += [f"{r['date']} {k}: stored {r.get(k)!r}, folder gives {again[k]!r}"
                     for k in FIELDS if r.get(k, "") != again[k]]
        problems += [f"{r['date']} stream join: {p}" for p in revert_report.verify(str(folder))]
        problems += [f"{r['date']} batch: {p}" for p in backfill.verify(str(folder))]
    return problems


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("append")
    a.add_argument("folder", type=Path)
    a.add_argument("--history", type=Path, required=True)
    a.add_argument("--date")
    a.add_argument("--run-url", default="")
    p = sub.add_parser("prune")
    p.add_argument("live", type=Path)
    p.add_argument("--keep", type=int, default=14)
    v = sub.add_parser("verify")
    v.add_argument("history", type=Path)
    args = ap.parse_args()
    if args.cmd == "append":
        print(json.dumps(append(args.folder, args.history, args.date, args.run_url), indent=1))
    elif args.cmd == "prune":
        print("removed:", ", ".join(prune(args.live, args.keep)) or "nothing")
    else:
        problems = verify(args.history)
        print("\n".join(problems) or f"history verified: {len(read(args.history))} rows")
        sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
