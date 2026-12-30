"""Pure functions that turn raw Wikimedia events into the compact record we publish to Kafka.

Kept free of Spark and Kafka imports so they can be unit tested in milliseconds.
"""
from __future__ import annotations

import json
from datetime import datetime
from typing import Any

TOPIC = "wiki.recentchange"
REVERTS_TOPIC = "wiki.reverts"
REQUIRED = ("id", "wiki", "type", "event_ts")
REVERTED_TAG = "mw-reverted"


def slim(raw: dict[str, Any]) -> dict[str, Any] | None:
    """Reduce a Wikimedia `recentchange` event to the fields we use.

    Returns None for events that cannot be used (no id, wiki or timestamp), so the producer
    never publishes garbage. Log events have no length, so byte delta defaults to 0.
    """
    if not isinstance(raw, dict):
        return None
    if any(not isinstance(raw.get(key), str) or not raw[key].strip() for key in ("wiki", "type")):
        return None
    if any(type(raw.get(key)) is not int or not 0 < raw[key] < 2**63 for key in ("id", "timestamp")):
        return None
    if raw.get("length") is not None and not isinstance(raw["length"], dict):
        return None
    try:
        length = raw.get("length") or {}
        rec = {
            "id": int(raw["id"]),
            "wiki": str(raw["wiki"]),
            "type": str(raw["type"]),
            "bot": bool(raw.get("bot", False)),
            "user": str(raw.get("user", "")),
            "title": str(raw.get("title", ""))[:300],
            "bytes_delta": int(length.get("new", 0) or 0) - int(length.get("old", 0) or 0),
            "event_ts": int(raw["timestamp"]),
            "rev_id": _revision_id(raw.get("revision")),
        }
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    return rec


def _revision_id(revision: Any) -> int | None:
    """The new revision an edit created; log and categorize events have none."""
    if isinstance(revision, dict) and type(revision.get("new")) is int and 0 < revision["new"] < 2**63:
        return revision["new"]
    return None


def _epoch_seconds(text: Any) -> int | None:
    """Parse an ISO-8601 UTC timestamp such as 2026-12-27T21:52:40Z or ...40.123Z."""
    if not isinstance(text, str) or not text.endswith("Z"):
        return None
    try:
        parsed = datetime.fromisoformat(text[:-1] + "+00:00")
    except ValueError:
        return None
    return int(parsed.timestamp()) if parsed.tzinfo is not None else None


TAGS_CHANGE_V1 = "/mediawiki/revision/tags_change/"


def slim_revert(raw: dict[str, Any]) -> dict[str, Any] | None:
    """Reduce a revision tags-change event to a revert record, or None.

    MediaWiki adds the `mw-reverted` tag to an edit after a later edit undoes it. Only events
    that newly add that tag count; tag events for other tags, or for revisions already tagged,
    return None. `rev_ts` is when the reverted edit was saved, `tagged_ts` when the tag arrived,
    so the lag is a property of each event and needs no join to compute.

    Two event shapes carry the same facts. `mediawiki.revision_tags_change.v1`
    (`/mediawiki/revision/tags_change/1.x`) nests them under `revision` and `page` and lists tags
    as objects. The legacy `mediawiki.revision-tags-change` stream, deprecated by Wikimedia on
    30 November 2026, is flat and lists tag names. The `$schema` field picks the parser.
    """
    if not isinstance(raw, dict):
        return None
    version = raw.get("$schema")
    if isinstance(version, str) and version.startswith(TAGS_CHANGE_V1):
        return _slim_revert_v1(raw)
    tags, prior = raw.get("tags"), (raw.get("prior_state") or {})
    if not isinstance(tags, list) or not isinstance(prior, dict):
        return None
    prior_tags = prior.get("tags") or []
    if not isinstance(prior_tags, list) or REVERTED_TAG not in tags or REVERTED_TAG in prior_tags:
        return None
    wiki, rev_id, meta = raw.get("database"), raw.get("rev_id"), raw.get("meta")
    return _revert_record(wiki, rev_id, raw.get("rev_timestamp"), meta, raw.get("page_title", ""))


def _tag_names(tags: list[Any]) -> set[Any]:
    return {tag.get("tag_name") for tag in tags if isinstance(tag, dict)}


def _slim_revert_v1(raw: dict[str, Any]) -> dict[str, Any] | None:
    tags, prior = raw.get("tags"), (raw.get("prior_state") or {})
    if not isinstance(tags, list) or not isinstance(prior, dict):
        return None
    prior_tags = prior.get("tags") or []
    if not isinstance(prior_tags, list):
        return None
    if REVERTED_TAG not in _tag_names(tags) or REVERTED_TAG in _tag_names(prior_tags):
        return None
    revision, page = raw.get("revision"), raw.get("page") or {}
    if not isinstance(revision, dict) or not isinstance(page, dict):
        return None
    return _revert_record(raw.get("wiki_id"), revision.get("rev_id"), revision.get("rev_dt"), raw.get("meta"),
                          page.get("page_title", ""))


def _revert_record(wiki: Any, rev_id: Any, saved: Any, meta: Any, title: Any) -> dict[str, Any] | None:
    if not isinstance(wiki, str) or not wiki.strip() or type(rev_id) is not int or not 0 < rev_id < 2**63:
        return None
    rev_ts = _epoch_seconds(saved)
    tagged_ts = _epoch_seconds(meta.get("dt")) if isinstance(meta, dict) else None
    if rev_ts is None or tagged_ts is None or tagged_ts < rev_ts:
        return None
    return {"wiki": wiki, "rev_id": rev_id, "rev_ts": rev_ts, "tagged_ts": tagged_ts, "title": str(title)[:300]}


def encode_revert(rec: dict[str, Any]) -> tuple[bytes, bytes]:
    """Revert records are keyed by wiki too, matching the edits topic."""
    return rec["wiki"].encode(), json.dumps(rec, separators=(",", ":")).encode()


def encode(rec: dict[str, Any]) -> tuple[bytes, bytes]:
    """Kafka key and value. Keying by wiki keeps one wiki's events ordered within a partition."""
    return rec["wiki"].encode(), json.dumps(rec, separators=(",", ":")).encode()


def is_valid(rec: dict[str, Any] | None) -> bool:
    return rec is not None and all(rec.get(k) is not None for k in REQUIRED)
