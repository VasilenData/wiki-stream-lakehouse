"""Compare the two revision tags-change streams before switching the pipeline between them.

Wikimedia deprecated `mediawiki.revision-tags-change` on 30 November 2026 in favour of
`mediawiki.revision_tags_change.v1`, which carries the same facts in a different shape. This
module records both streams over the same minutes and checks that `slim_revert()` finds the same
reverts in each: the same (wiki, rev_id) keys, the same save times and the same titles.

    python -m wikistream.parity capture --seconds 900 --dir DIR    # both streams, side by side
    python -m wikistream.parity compare --dir DIR --out DIR/parity.json

`capture` keeps only events that carry the `mw-reverted` tag, reduced to the fields the parity check
reads, so no user name is stored. Every event is still checked against its pinned schema, and
the counts are written to capture.json.
"""
from __future__ import annotations

import argparse
import json
import statistics
import threading
import time
from pathlib import Path
from typing import Any, Iterable

from .contract import Contract
from .schema import REVERTED_TAG, slim_revert

STREAMS = {
    "legacy": ("https://stream.wikimedia.org/v2/stream/mediawiki.revision-tags-change",
               "/mediawiki/revision/tags-change/"),
    "v1": ("https://stream.wikimedia.org/v2/stream/mediawiki.revision_tags_change.v1",
           "/mediawiki/revision/tags_change/"),
}
# Checked against the contract only; recentchange events carry no tags, so none are kept.
EDITS = ("https://stream.wikimedia.org/v2/stream/recentchange", "/mediawiki/recentchange/")
EDGE_SECONDS = 120  # keys tagged this close to either end may have reached only one stream in time


def carries_revert_tag(raw: Any) -> bool:
    """True if `mw-reverted` is among the event's tags, in either stream's shape."""
    tags = raw.get("tags") if isinstance(raw, dict) else None
    if not isinstance(tags, list):
        return False
    return any(t == REVERTED_TAG or (isinstance(t, dict) and t.get("tag_name") == REVERTED_TAG) for t in tags)


_META = ("stream", "domain", "dt", "partition", "offset")
_LEGACY = ("database", "rev_id", "rev_timestamp", "page_title")


def _tags(tags: Any) -> Any:
    if not isinstance(tags, list):
        return tags
    return [{"tag_name": t.get("tag_name")} if isinstance(t, dict) else t for t in tags]


def strip(raw: dict[str, Any]) -> dict[str, Any]:
    """The stored copy: only the fields `slim_revert()` reads, plus the event's Kafka position.

    A whitelist, so performer, edit comments and any field added upstream later never reach the
    evidence. Copies are reduced; the schema counts in capture.json come from the full events.
    """
    out: dict[str, Any] = {k: raw[k] for k in ("$schema", *_LEGACY, "wiki_id") if k in raw}
    for key, keep in (("meta", _META), ("revision", ("rev_id", "rev_dt")), ("page", ("page_title",))):
        if isinstance(raw.get(key), dict):
            out[key] = {k: raw[key][k] for k in keep if k in raw[key]}
        elif key in raw:
            out[key] = raw[key]  # the wrong type: kept, so the parser refuses the copy as it refused the event
    if "tags" in raw:
        out["tags"] = _tags(raw["tags"])
    if "prior_state" in raw:
        prior = raw["prior_state"]
        out["prior_state"] = {"tags": _tags(prior["tags"])} if isinstance(prior, dict) and "tags" in prior else prior
    return out


class Recorder:
    """Checks every event of one stream against the contract and keeps the revert-tagged ones."""

    def __init__(self, family: str):
        self.contract = Contract(expected=family)
        self.events = 0
        self.kept: list[dict[str, Any]] = []

    def add(self, raw: Any) -> None:
        self.events += 1
        self.contract.check(raw)
        if carries_revert_tag(raw):
            self.kept.append(strip(raw))

    def write(self, path: Path) -> dict[str, Any]:
        with path.open("w", encoding="utf-8") as f:
            for raw in self.kept:
                f.write(json.dumps(raw, ensure_ascii=False, separators=(",", ":")) + "\n")
        return {"events": self.events, "revert_tagged": len(self.kept), "schema": self.contract.summary()}


def sse_payloads(lines: Iterable[str]) -> Iterable[dict[str, Any]]:
    """JSON events from a saved `curl -N` capture (data lines only; malformed lines skipped)."""
    for line in lines:
        if line.startswith("data:"):
            try:
                yield json.loads(line[5:])
            except json.JSONDecodeError:
                continue


def _sources() -> dict[str, tuple[str, str]]:
    return {**STREAMS, "edits": EDITS}


def capture(seconds: int, out: Path) -> dict[str, Any]:
    from .producer import stream_events

    out.mkdir(parents=True, exist_ok=True)
    recorders = {name: Recorder(family) for name, (_, family) in _sources().items()}
    started = time.time()
    stop = started + seconds

    def run(name: str) -> None:
        for raw in stream_events(_sources()[name][0]):
            if time.time() >= stop:
                return
            recorders[name].add(raw)

    threads = [threading.Thread(target=run, args=(name,), daemon=True) for name in recorders]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=seconds + 120)
    return finish(recorders, out, int(started), int(time.time()))


def finish(recorders: dict[str, Recorder], out: Path, started: int, ended: int) -> dict[str, Any]:
    meta = {"started_at": started, "ended_at": ended, "streams": {}}
    for name, recorder in recorders.items():
        stats = recorder.write(out / f"{name}.jsonl") if name in STREAMS else {
            "events": recorder.events, "schema": recorder.contract.summary()}
        meta["streams"][name] = {"url": _sources()[name][0], **stats}
    (out / "capture.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    return meta


def _records(path: Path) -> tuple[dict[tuple[str, int], dict[str, Any]], int]:
    records, duplicates = {}, 0
    for line in path.read_text("utf-8").splitlines():
        rec = slim_revert(json.loads(line))
        if rec is None:
            continue
        key = (rec["wiki"], rec["rev_id"])
        if key in records:
            duplicates += 1
        else:
            records[key] = rec
    return records, duplicates


def compare(folder: Path, edge: int = EDGE_SECONDS) -> dict[str, Any]:
    """Match the reverts both streams produced inside the capture, minus `edge` seconds at each end."""
    meta = json.loads((folder / "capture.json").read_text("utf-8"))
    lo, hi = meta["started_at"] + edge, meta["ended_at"] - edge
    legacy, legacy_dups = _records(folder / "legacy.jsonl")
    v1, v1_dups = _records(folder / "v1.jsonl")

    def inside(key):
        return any(lo <= side[key]["tagged_ts"] <= hi for side in (legacy, v1) if key in side)

    keys = {k for k in legacy.keys() | v1.keys() if inside(k)}
    both = sorted(k for k in keys if k in legacy and k in v1)
    only_legacy = sorted(k for k in keys if k not in v1)
    only_v1 = sorted(k for k in keys if k not in legacy)
    lag = [v1[k]["tagged_ts"] - legacy[k]["tagged_ts"] for k in both]
    result = {
        "window": {"from": lo, "to": hi, "edge_seconds": edge, "minutes": round((hi - lo) / 60, 1)},
        "reverts": {"legacy": sum(1 for k in keys if k in legacy), "v1": sum(1 for k in keys if k in v1),
                    "matched": len(both), "only_legacy": len(only_legacy), "only_v1": len(only_v1)},
        "duplicates": {"legacy": legacy_dups, "v1": v1_dups},
        "same_rev_ts": sum(legacy[k]["rev_ts"] == v1[k]["rev_ts"] for k in both),
        "same_title": sum(legacy[k]["title"] == v1[k]["title"] for k in both),
        "tagged_ts_v1_minus_legacy_seconds": {
            "min": min(lag, default=None), "median": statistics.median(lag) if lag else None,
            "max": max(lag, default=None)},
        "unmatched": [{"stream": "legacy", "wiki": w, "rev_id": r} for w, r in only_legacy]
        + [{"stream": "v1", "wiki": w, "rev_id": r} for w, r in only_v1],
        "schema": {name: s["schema"] for name, s in meta["streams"].items()},
        "events": {name: s["events"] for name, s in meta["streams"].items()},
    }
    result["passed"] = (not only_legacy and not only_v1 and len(both) > 0
                        and result["same_rev_ts"] == len(both)
                        and all(s["nonconforming"] == 0 and s["unpinned_version"] == 0
                                for s in result["schema"].values()))
    return result


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="command", required=True)
    cap = sub.add_parser("capture", help="record both tag streams side by side")
    cap.add_argument("--seconds", type=int, default=900)
    cap.add_argument("--dir", required=True, type=Path)
    imp = sub.add_parser("import-sse", help="build a capture folder from two saved curl -N captures")
    imp.add_argument("--legacy", required=True, type=Path)
    imp.add_argument("--v1", required=True, type=Path)
    imp.add_argument("--edits", type=Path, help="optional recentchange capture, checked against the contract only")
    imp.add_argument("--started-at", required=True, type=int)
    imp.add_argument("--ended-at", required=True, type=int)
    imp.add_argument("--dir", required=True, type=Path)
    cmp_ = sub.add_parser("compare", help="match the reverts both streams produced")
    cmp_.add_argument("--dir", required=True, type=Path)
    cmp_.add_argument("--out", type=Path)
    a = ap.parse_args()
    if a.command == "capture":
        print(json.dumps(capture(a.seconds, a.dir), indent=2))
    elif a.command == "import-sse":
        a.dir.mkdir(parents=True, exist_ok=True)
        paths = {"legacy": a.legacy, "v1": a.v1, **({"edits": a.edits} if a.edits else {})}
        recorders = {name: Recorder(_sources()[name][1]) for name in paths}
        for name, path in paths.items():
            with path.open(encoding="utf-8") as f:
                for raw in sse_payloads(f):
                    recorders[name].add(raw)
        print(json.dumps(finish(recorders, a.dir, a.started_at, a.ended_at), indent=2))
    else:
        result = compare(a.dir)
        text = json.dumps(result, indent=2)
        print(text)
        if a.out:
            a.out.write_text(text + "\n", encoding="utf-8")
        if not result["passed"]:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
