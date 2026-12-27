"""Deterministic synthetic events with known answers, used by the end-to-end correctness test."""
from __future__ import annotations

import json

from .schema import TOPIC, encode, encode_revert

BASE = 1_800_000_000  # a fixed epoch second aligned to a minute boundary (divisible by 60)
assert BASE % 60 == 0


def make(i: int, wiki: str, ts: int, bot: bool = False, delta: int = 100, rev_id: int | None = None) -> dict:
    return {"id": i, "wiki": wiki, "type": "edit", "bot": bot, "user": f"u{i % 5}", "title": f"T{i}",
            "bytes_delta": delta, "event_ts": ts, "rev_id": rev_id}


def revert(wiki: str, rev_id: int, rev_ts: int, tagged_ts: int) -> dict:
    return {"wiki": wiki, "rev_id": rev_id, "rev_ts": rev_ts, "tagged_ts": tagged_ts, "title": f"R{rev_id}"}


def revert_scenario() -> tuple[list[tuple[bytes, bytes]], list[tuple[bytes, bytes]], dict]:
    """Edits, revert events and the expected join with a 30-minute window.

    enwiki edits 101-104 and a dewiki edit that reuses revision id 101.
    Joined: enwiki 101 (60 s), enwiki 102 (sent twice, joined once), dewiki 101 (30 s).
    Not joined: enwiki 103 (tagged 3 hours later, outside the window), revision 999 (no edit seen),
    enwiki 104 (tag time before the edit, impossible, so excluded) and one malformed message.
    """
    edits = [encode(make(10 + k, "enwiki", BASE + 10 * k, rev_id=101 + k)) for k in range(4)]
    edits.append(encode(make(20, "dewiki", BASE + 5, rev_id=101)))
    edits.append(encode(make(21, "dewiki", BASE + 6)))  # a log-style event without a revision
    reverts = [encode_revert(r) for r in (
        revert("enwiki", 101, BASE, BASE + 60),
        revert("enwiki", 102, BASE + 10, BASE + 70),
        revert("enwiki", 102, BASE + 10, BASE + 70),
        revert("enwiki", 103, BASE + 20, BASE + 3 * 3600),
        revert("enwiki", 999, BASE, BASE + 90),
        revert("enwiki", 104, BASE + 30, BASE + 20),
        revert("dewiki", 101, BASE + 5, BASE + 35),
    )]
    reverts.append((b"bad", b"{not json"))
    expected = {("enwiki", 101): 60, ("enwiki", 102): 60, ("dewiki", 101): 30}
    return edits, reverts, expected


def scenario() -> tuple[list[tuple[bytes, bytes]], list[tuple[bytes, bytes]], dict]:
    """Returns messages and the expected silver result.

    Minute 0: 6 unique edits on enwiki (2 bots) + 3 duplicates of ids already sent.
    Minute 1: 4 edits on dewiki, deliberately reusing enwiki IDs 1 to 4.
    Then an event at +10 minutes advances the watermark (2 min), so minutes 0 and 1 close.
    Phase 2 (a later micro-batch, because Spark advances the watermark between batches):
    2 LATE events for minute 0 (older than the watermark) which must be dropped, plus
    2 malformed messages which must land in dead letters.
    """
    msgs, uid = [], 0
    for k in range(6):
        uid += 1
        msgs.append(encode(make(uid, "enwiki", BASE + 5 * k, bot=k < 2)))
    for dup in (1, 2, 3):
        msgs.append(encode(make(dup, "enwiki", BASE + 5 * (dup - 1), bot=dup <= 2)))
    for k in range(4):
        uid += 1
        msgs.append(encode(make(k + 1, "dewiki", BASE + 60 + 10 * k)))
    uid += 1
    msgs.append(encode(make(uid, "enwiki", BASE + 600)))  # advances the watermark
    phase2 = [encode(make(1000 + k, "enwiki", BASE + 20)) for k in range(2)]  # late
    phase2.append((b"bad", b"{not json"))
    phase2.append((b"bad2", json.dumps({"wiki": "enwiki"}).encode()))  # valid JSON, missing id/event_ts
    expected = {("enwiki", BASE): (6, 2), ("dewiki", BASE + 60): (4, 0)}
    return msgs, phase2, expected


__all__ = ["TOPIC", "scenario", "BASE"]
