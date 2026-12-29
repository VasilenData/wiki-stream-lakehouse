"""Batch reconciliation for the reverts the streaming join cannot match.

The streaming join only sees an edit if it was captured live and its revert tag arrives within
the window. Most revert tags undo older edits, so a nightly batch job closes the gap:

1. `stream`  - matched by the Spark join (edit captured, tag inside the window)
2. `archive` - edit captured in the raw Kafka archive, tag arrived after the window
3. `api`     - edit older than the capture, looked up in the public MediaWiki API
4. `unresolved` - the API no longer returns the revision (deleted or suppressed)

Every revert tag ends in exactly one bucket. Editor names never leave this module: each one is
replaced by a salted hash that is consistent within a run and discarded afterwards, so the
committed CSV supports grouping ("one editor, 120 reverted edits") without naming anyone.

    python -m wikistream.backfill build docs/evidence/revert-join-2026-12-27
    python -m wikistream.backfill verify docs/evidence/revert-join-2026-12-27

`build` calls the API; `verify` recomputes every figure from the committed CSV with the
standard library only.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import secrets
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

USER_AGENT = "wiki-stream-lakehouse/0.3 (https://github.com/VasilenData/wiki-stream-lakehouse)"
SITEMATRIX = "https://meta.wikimedia.org/w/api.php"
BATCH = 50              # MediaWiki's limit for revids and ususers without the apihighlimits right
WINDOW_SECONDS = 1800   # the streaming join window used in the live run
BURST_MIN = 10          # one editor with at least this many reverted edits counts as a bulk revert
EDITOR_TYPES = ("registered", "temporary", "anonymous", "bot", "hidden")
BUCKETS = ("stream", "archive", "api", "unresolved")

GetJson = Callable[[str, dict], dict]


def _wait_seconds(resp, attempt: int) -> float:
    """Honor the server's Retry-After; otherwise back off exponentially, capped at a minute."""
    try:
        return max(1.0, min(120.0, float(resp.headers.get("Retry-After", ""))))
    except ValueError:
        return float(min(60, 2 ** (attempt + 1)))


def http_get_json(url: str, params: dict, retries: int = 8, sleep: Callable[[float], None] = time.sleep) -> dict:
    """GET with Wikimedia etiquette: a descriptive User-Agent, maxlag, and backoff on lag, 429 or 5xx.

    Every retry is logged to stderr with its reason, so a run that gives up says why.
    """
    import requests  # imported here so `verify` and the tests need no third-party package

    params = {**params, "format": "json", "formatversion": 2, "maxlag": 5}
    reason = ""
    for attempt in range(retries):
        try:
            resp = requests.get(url, params=params, headers={"User-Agent": USER_AGENT}, timeout=30)
        except (requests.ConnectionError, requests.Timeout) as exc:
            reason, wait = f"{type(exc).__name__}", float(min(60, 2 ** (attempt + 1)))
        else:
            if resp.status_code == 429 or resp.status_code >= 500:
                reason, wait = f"HTTP {resp.status_code}", _wait_seconds(resp, attempt)
            else:
                resp.raise_for_status()
                body = resp.json()
                if body.get("error", {}).get("code") != "maxlag":
                    if "error" in body:
                        raise RuntimeError(f"{url}: {body['error']}")
                    return body
                reason, wait = "maxlag", max(5.0, _wait_seconds(resp, attempt))
        if attempt + 1 < retries:
            print(f"retry {attempt + 1}/{retries - 1} for {url} after {reason}, waiting {wait:.0f} s",
                  file=sys.stderr, flush=True)
            sleep(wait)
    raise RuntimeError(f"{url}: gave up after {retries} attempts (last: {reason})")


def api_endpoints(get_json: GetJson) -> dict[str, str]:
    """Map every Wikimedia database name (enwiki, wikidatawiki, ...) to its api.php URL."""
    matrix = get_json(SITEMATRIX, {"action": "sitematrix", "smlimit": 5000})["sitematrix"]
    out = {}
    for key, value in matrix.items():
        if key == "count":
            continue
        for site in value if key == "specials" else value.get("site", []):
            if site.get("dbname") and site.get("url") and "closed" not in site and "private" not in site:
                out[site["dbname"]] = site["url"].rstrip("/") + "/w/api.php"
    return out


def chunks(items: list, size: int = BATCH):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def fetch_revisions(get_json: GetJson, api: str, rev_ids: list[int]) -> dict[int, dict]:
    """rev_id -> revision record; ids the API no longer returns are simply absent."""
    found = {}
    for part in chunks(sorted(rev_ids)):
        body = get_json(api, {"action": "query", "prop": "revisions", "revids": "|".join(map(str, part)),
                              "rvprop": "ids|timestamp|user|userid|flags"})
        for page in body.get("query", {}).get("pages", []):
            for rev in page.get("revisions", []):
                found[rev["revid"]] = rev
    return found


def fetch_bots(get_json: GetJson, api: str, users: list[str]) -> set[str]:
    """Which of these registered users are currently in the `bot` group."""
    bots = set()
    for part in chunks(sorted(set(users))):
        body = get_json(api, {"action": "query", "list": "users", "ususers": "|".join(part), "usprop": "groups"})
        for user in body.get("query", {}).get("users", []):
            if "bot" in user.get("groups", []):
                bots.add(user["name"])
    return bots


def editor_type(rev: dict, bots: set[str]) -> str:
    if rev.get("userhidden"):
        return "hidden"
    if rev.get("anon"):
        return "anonymous"
    if rev.get("temp") or str(rev.get("user", "")).startswith("~"):
        return "temporary"
    return "bot" if rev.get("user") in bots else "registered"


def epoch(iso: str) -> int:
    return int(datetime.strptime(iso, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())


def _rows(folder: Path, name: str) -> list[dict]:
    with open(folder / name, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _key(row: dict) -> tuple[str, int]:
    return row["wiki"], int(row["rev_id"])


def reconcile(reverts: list[dict], candidates: set, streamed: set, revisions: dict, bots: dict,
              salt: str) -> list[dict]:
    """One output row per revert tag, assigned to exactly one bucket."""
    out = []
    for r in reverts:
        key = _key(r)
        rev = revisions.get(key)
        if key in streamed:
            bucket = "stream"
        elif key in candidates:
            bucket = "archive"
        elif rev is not None:
            bucket = "api"
        else:
            bucket = "unresolved"
        kind, editor, api_ts = "", "", ""
        if rev is not None:
            kind = editor_type(rev, bots.get(key[0], set()))
            if kind != "hidden":
                editor = hashlib.sha256(f"{salt}|{key[0]}|{rev.get('user', '')}".encode()).hexdigest()[:10]
            api_ts = str(epoch(rev["timestamp"]))
        out.append({"wiki": key[0], "rev_id": key[1], "rev_ts": r["rev_ts"], "tagged_ts": r["tagged_ts"],
                    "matched_by": bucket, "api_ts": api_ts, "editor_type": kind, "editor": editor})
    return out


def median(values: list[int]) -> float | None:
    if not values:
        return None
    s = sorted(values)
    mid = len(s) // 2
    return float(s[mid]) if len(s) % 2 else (s[mid - 1] + s[mid]) / 2


def metrics(rows: list[dict]) -> dict:
    """Headline figures, computed identically by `build` and `verify`."""
    total = len(rows)
    buckets = Counter(r["matched_by"] for r in rows)
    with_api = [r for r in rows if r["api_ts"]]
    agree = sum(1 for r in with_api if r["api_ts"] == r["rev_ts"])
    kinds = Counter(r["editor_type"] for r in with_api)
    lag = defaultdict(list)
    for r in with_api:
        lag[r["editor_type"]].append(int(r["tagged_ts"]) - int(r["rev_ts"]))
    per_editor = Counter((r["wiki"], r["editor"]) for r in with_api if r["editor"])
    burst_editors = {k: n for k, n in per_editor.items() if n >= BURST_MIN}
    burst_rows = sum(burst_editors.values())
    biggest = max(burst_editors.items(), key=lambda kv: kv[1], default=None)
    pct = lambda n, d: round(100 * n / d, 1) if d else None  # noqa: E731
    return {
        "revert_tags": total,
        "matched_by": {b: buckets.get(b, 0) for b in BUCKETS},
        "matched_total": total - buckets.get("unresolved", 0),
        "matched_pct": pct(total - buckets.get("unresolved", 0), total),
        "stream_pct": pct(buckets.get("stream", 0), total),
        "api_timestamp_agrees": agree,
        "api_revisions": len(with_api),
        "editor_types": {k: kinds.get(k, 0) for k in EDITOR_TYPES},
        "editor_types_pct": {k: pct(kinds.get(k, 0), len(with_api)) for k in EDITOR_TYPES},
        "median_hours_to_revert": {k: (round(median(v) / 3600, 2) if v else None) for k, v in sorted(lag.items())},
        "within_window_pct": {k: pct(sum(1 for x in v if x <= WINDOW_SECONDS), len(v)) for k, v in sorted(lag.items())},
        "bulk_revert_editors": len(burst_editors),
        "bulk_revert_tags": burst_rows,
        "bulk_revert_pct": pct(burst_rows, len(with_api)),
        "largest_bulk_revert": {"wiki": biggest[0][0], "tags": biggest[1]} if biggest else None,
    }


def build(folder: str, get_json: GetJson = http_get_json, pause: float = 0.2) -> dict:
    folder = Path(folder)
    reverts = _rows(folder, "reverts.csv")
    candidates = {_key(r) for r in _rows(folder, "candidate_edits.csv")}
    streamed = {_key(r) for r in _rows(folder, "streaming_joined.csv")}
    by_wiki: dict[str, list[int]] = defaultdict(list)
    for r in reverts:
        by_wiki[r["wiki"]].append(int(r["rev_id"]))

    started = datetime.now(timezone.utc)
    calls = Counter()

    def counted(url, params):
        calls[params.get("prop") or params.get("list") or params.get("action")] += 1
        if pause:
            time.sleep(pause)
        return get_json(url, params)

    endpoints = api_endpoints(counted)
    revisions, bots, unknown_wikis = {}, {}, []
    for wiki, ids in sorted(by_wiki.items()):
        api = endpoints.get(wiki)
        if api is None:
            unknown_wikis.append(wiki)
            continue
        found = fetch_revisions(counted, api, ids)
        revisions.update({(wiki, rid): rev for rid, rev in found.items()})
        named = [rev["user"] for rev in found.values()
                 if rev.get("user") and not rev.get("anon") and not rev.get("temp") and not rev.get("userhidden")
                 and not str(rev["user"]).startswith("~")]
        bots[wiki] = fetch_bots(counted, api, named) if named else set()

    rows = reconcile(reverts, candidates, streamed, revisions, bots, secrets.token_hex(16))
    header = ["wiki", "rev_id", "rev_ts", "tagged_ts", "matched_by", "api_ts", "editor_type", "editor"]
    with open(folder / "backfill.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=header, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    result = {
        "fetched_at": started.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 1),
        "user_agent": USER_AGENT,
        "api_calls": dict(calls),
        "wikis": len(by_wiki),
        "unknown_wikis": unknown_wikis,
        "bot_definition": "editor currently in the MediaWiki `bot` user group (at fetch time, not at edit time)",
        **metrics(rows),
    }
    (folder / "backfill.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


def verify(folder: str) -> list[str]:
    """Recompute the published figures from backfill.csv; return a list of mismatches."""
    folder = Path(folder)
    published = json.loads((folder / "backfill.json").read_text(encoding="utf-8"))
    rows = _rows(folder, "backfill.csv")
    problems = []
    reverts = {_key(r) for r in _rows(folder, "reverts.csv")}
    if {_key(r) for r in rows} != reverts or len(rows) != len(reverts):
        problems.append("backfill.csv must hold exactly one row per revert tag in reverts.csv")
    streamed = {_key(r) for r in _rows(folder, "streaming_joined.csv")}
    if {_key(r) for r in rows if r["matched_by"] == "stream"} != streamed:
        problems.append("stream bucket differs from streaming_joined.csv")
    for name, value in metrics(rows).items():
        if published.get(name) != value:
            problems.append(f"{name}: published {published.get(name)!r}, recomputed {value!r}")
    return problems


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("build", "verify"):
        sub.add_parser(name).add_argument("folder")
    a = ap.parse_args()
    if a.cmd == "build":
        print(json.dumps(build(a.folder), indent=2))
        return
    problems = verify(a.folder)
    if problems:
        print("\n".join(problems))
        sys.exit(1)
    print(json.dumps({"status": "verified", "folder": a.folder}))


if __name__ == "__main__":
    main()
