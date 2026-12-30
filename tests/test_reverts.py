"""Revert events: normalizer edge cases, producer routing and the evidence recheck."""
import csv
import json

import pytest

from wikistream.producer import STREAMS, publish
from wikistream.revert_report import batch_join, metrics, percentile, verify
from wikistream.schema import REVERTS_TOPIC, encode_revert, slim, slim_revert


def tag_event(**over):
    raw = {"database": "enwiki", "rev_id": 42, "rev_timestamp": "2026-12-27T21:52:40Z", "page_title": "Page",
           "tags": ["visualeditor", "mw-reverted"], "prior_state": {"tags": ["visualeditor"]},
           "meta": {"dt": "2026-12-27T21:53:40.509Z"}}
    raw.update(over)
    return raw


def test_slim_revert_keeps_newly_reverted_edit():
    assert slim_revert(tag_event()) == {"wiki": "enwiki", "rev_id": 42, "rev_ts": 1798408360,
                                        "tagged_ts": 1798408420, "title": "Page"}


@pytest.mark.parametrize("over", [
    {"tags": ["visualeditor"]},                                     # some other tag changed
    {"prior_state": {"tags": ["mw-reverted"]}},                     # already reverted before
    {"database": ""}, {"database": None},
    {"rev_id": True}, {"rev_id": "42"}, {"rev_id": 0}, {"rev_id": 2**63},
    {"rev_timestamp": "2026-12-27 21:52:40"}, {"rev_timestamp": None},
    {"meta": {}}, {"meta": "x"},
    {"meta": {"dt": "2026-12-27T21:50:00Z"}},                       # tag before the edit: impossible
    {"tags": "mw-reverted"}, {"prior_state": ["x"]},
])
def test_slim_revert_rejects(over):
    assert slim_revert(tag_event(**over)) is None


def test_slim_revert_rejects_non_dict():
    assert slim_revert([]) is None


def test_missing_prior_state_counts_as_new_tag():
    assert slim_revert(tag_event(prior_state=None))["rev_id"] == 42


def test_edit_keeps_revision_id_only_when_valid():
    base = {"id": 1, "wiki": "enwiki", "type": "edit", "timestamp": 1700000000}
    assert slim({**base, "revision": {"old": 1, "new": 99}})["rev_id"] == 99
    for revision in (None, {}, {"new": "99"}, {"new": True}, {"new": -1}, [99]):
        assert slim({**base, "revision": revision})["rev_id"] is None


def test_revert_records_are_keyed_by_wiki():
    key, value = encode_revert(slim_revert(tag_event()))
    assert key == b"enwiki" and json.loads(value)["rev_id"] == 42


class FakeProducer:
    def __init__(self):
        self.sent, self.callbacks = [], []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append(topic)
        self.callbacks.append(on_delivery)

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        for callback in self.callbacks:
            callback(None, None)
        return 0


def test_reverts_stream_publishes_only_new_reverts_to_its_topic():
    _, topic, normalize, encoder, _ = STREAMS["reverts"]
    producer = FakeProducer()
    stats = publish(iter([tag_event(), tag_event(tags=["x"]), tag_event(rev_id=43)]), producer,
                    topic=topic, normalize=normalize, encoder=encoder)
    assert producer.sent == [REVERTS_TOPIC, REVERTS_TOPIC]
    assert (stats["acknowledged"], stats["skipped"]) == (2, 1)


def test_percentile_is_nearest_rank():
    assert percentile([], .5) is None
    assert percentile([5], .9) == 5
    assert percentile([1, 2, 3, 4], .5) == 2 and percentile([1, 2, 3, 4], .9) == 4


def test_batch_join_window_edges():
    edits = {("a", 1): 100, ("a", 2): 100, ("a", 3): 100, ("b", 1): 100}
    reverts = {("a", 1): 100, ("a", 2): 1900, ("a", 3): 1901, ("b", 1): 99, ("c", 9): 200}
    assert batch_join(edits, reverts, 1800) == {("a", 1): 0, ("a", 2): 1800}


def write_folder(tmp_path, streaming_rows):
    rows = {
        "reverts.csv": (["wiki", "rev_id", "rev_ts", "tagged_ts"],
                        [("enwiki", 1, 100, 160), ("enwiki", 2, 100, 7300), ("dewiki", 1, 100, 130)]),
        "candidate_edits.csv": (["wiki", "rev_id", "event_ts", "bot"],
                                [("enwiki", 1, 100, 0), ("enwiki", 2, 100, 1), ("dewiki", 1, 100, 1)]),
        "edit_counts.csv": (["wiki", "bot", "edits"], [("dewiki", 1, 10), ("enwiki", 0, 3000), ("enwiki", 1, 7)]),
        "streaming_joined.csv": (["wiki", "rev_id", "seconds_to_revert"], streaming_rows),
    }
    for name, (header, body) in rows.items():
        with (tmp_path / name).open("w", newline="", encoding="utf-8") as f:
            csv.writer(f, lineterminator="\n").writerows([header, *body])
    return rows


def test_metrics_and_verify_roundtrip(tmp_path):
    write_folder(tmp_path, [("dewiki", 1, 30), ("enwiki", 1, 60)])
    figures = metrics({("enwiki", 1): 160, ("enwiki", 2): 7300, ("dewiki", 1): 130},
                      {("enwiki", 1): 100, ("enwiki", 2): 100, ("dewiki", 1): 100},
                      {("enwiki", 1): 100, ("enwiki", 2): 100, ("dewiki", 1): 100},
                      {("enwiki", 1): False, ("enwiki", 2): True, ("dewiki", 1): True},
                      {("dewiki", 1): 30, ("enwiki", 1): 60},
                      [("dewiki", True, 10), ("enwiki", False, 3000), ("enwiki", True, 7)], 1800)
    assert figures["streaming_equals_batch"] and figures["batch_rows"] == 2
    assert figures["revert_events_with_edit_seen_beyond_window"] == 1
    assert figures["bot"] == {"edits": 17, "reverted": 1, "share": round(1 / 17, 5)}
    assert figures["human"]["reverted"] == 1
    assert [w["wiki"] for w in figures["by_wiki"]] == ["enwiki"]  # dewiki is below the size floor
    (tmp_path / "evidence.json").write_text(json.dumps({"figures": figures}), encoding="utf-8")
    assert verify(str(tmp_path)) == []


def test_verify_catches_a_tampered_row(tmp_path):
    write_folder(tmp_path, [("dewiki", 1, 30), ("enwiki", 1, 60)])
    from wikistream.revert_report import _figures_from
    (tmp_path / "evidence.json").write_text(json.dumps({"figures": _figures_from(tmp_path, 1800)}),
                                            encoding="utf-8")
    write_folder(tmp_path, [("dewiki", 1, 30), ("enwiki", 1, 60), ("enwiki", 2, 7200)])  # a row outside the window
    problems = verify(str(tmp_path))
    assert any("streaming_equals_batch" in p for p in problems)
    assert any("differs from the batch join" in p for p in problems)


def test_committed_evidence_still_verifies():
    """The published run's figures must keep matching its committed CSV files."""
    from pathlib import Path
    folder = Path(__file__).resolve().parents[1] / "docs" / "evidence" / "revert-join-2026-12-27"
    assert verify(str(folder)) == []
    evidence = json.loads((folder / "evidence.json").read_text(encoding="utf-8"))
    assert evidence["archive_exact"] and evidence["window_fully_observed"]
    assert evidence["figures"]["streaming_equals_batch"]
    assert evidence["stages"]["joined_duplicate_rows"] == 0
