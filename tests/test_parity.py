"""Stream parity: both tags-change streams must yield the same reverts before the pipeline switches."""
import copy
import json
from pathlib import Path

import pytest

from wikistream.parity import STREAMS, Recorder, carries_revert_tag, compare, finish, sse_payloads, strip
from wikistream.schema import slim_revert

CASES = json.loads((Path(__file__).resolve().parents[1] / "web" / "fixtures" / "parse_cases.json").read_text("utf-8"))
LEGACY = next(c["raw"] for c in CASES["reverts"] if c["name"] == "newly reverted")
V1 = next(c["raw"] for c in CASES["reverts"] if c["name"] == "v1: newly reverted")
TAGGED = 1798524820  # meta.dt of both fixtures
START, END = TAGGED - 600, TAGGED + 600


def legacy(rev_id, tagged=TAGGED, saved="2026-12-29T06:12:38Z"):
    raw = copy.deepcopy(LEGACY)
    raw.update(rev_id=rev_id, rev_timestamp=saved, page_id=24419, page_namespace=0, page_is_redirect=False,
               performer={"user_text": "SomeEditor", "user_groups": ["*"], "user_is_bot": False},
               comment="rv SomeEditor")
    raw["meta"]["dt"] = _iso(tagged)
    return raw


def v1(rev_id, tagged=TAGGED, saved="2026-12-29T06:12:38Z"):
    raw = copy.deepcopy(V1)
    raw["revision"].update(rev_id=rev_id, rev_dt=saved, comment="rv SomeEditor")
    raw["performer"] = {"user_text": "SomeEditor"}
    raw["meta"]["dt"] = _iso(tagged)
    return raw


def _iso(ts):
    from datetime import datetime, timezone

    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def folder(tmp_path, legacy_events, v1_events, start=START, end=END):
    recorders = {"legacy": Recorder(STREAMS["legacy"][1]), "v1": Recorder(STREAMS["v1"][1])}
    for raw in legacy_events:
        recorders["legacy"].add(raw)
    for raw in v1_events:
        recorders["v1"].add(raw)
    finish(recorders, tmp_path, start, end)
    return tmp_path


def test_revert_tag_is_found_in_both_shapes():
    assert carries_revert_tag(LEGACY) and carries_revert_tag(V1)
    assert not carries_revert_tag({"tags": ["mobile edit"]})
    assert not carries_revert_tag({"tags": [{"tag_name": "mobile edit"}]})
    assert not carries_revert_tag({"tags": "mw-reverted"}) and not carries_revert_tag(None)


def test_strip_removes_every_field_that_can_name_a_person():
    raw = v1(1)
    raw["comment"], raw["parsedcomment"] = "by SomeEditor", "<a>SomeEditor</a>"
    out = strip(raw)
    assert "SomeEditor" not in json.dumps(out)
    assert out["revision"]["rev_id"] == 1 and out["wiki_id"] == "enwiki"
    assert "SomeEditor" in json.dumps(raw)  # the input is not modified


@pytest.mark.parametrize("case", [c for c in CASES["reverts"] if isinstance(c["raw"], dict)], ids=lambda c: c["name"])
def test_the_stored_copy_parses_like_the_full_event(case):
    assert slim_revert(strip(case["raw"])) == slim_revert(case["raw"]) == case["expected"]


def test_identical_streams_pass(tmp_path):
    result = compare(folder(tmp_path, [legacy(n) for n in (1, 2, 3)], [v1(n) for n in (1, 2, 3)]))
    assert result["passed"] is True
    assert result["reverts"] == {"legacy": 3, "v1": 3, "matched": 3, "only_legacy": 0, "only_v1": 0}
    assert result["same_rev_ts"] == result["same_title"] == 3
    assert "SomeEditor" not in (tmp_path / "legacy.jsonl").read_text() + (tmp_path / "v1.jsonl").read_text()


def test_a_revert_on_one_stream_only_fails_and_is_listed(tmp_path):
    result = compare(folder(tmp_path, [legacy(1)], [v1(1), v1(2)]))
    assert result["passed"] is False
    assert result["unmatched"] == [{"stream": "v1", "wiki": "enwiki", "rev_id": 2}]


def test_keys_near_the_capture_edges_are_left_out(tmp_path):
    late = END - 60  # inside the last 120 s: the other stream may not have delivered it yet
    result = compare(folder(tmp_path, [legacy(1)], [v1(1), v1(2, tagged=late)]))
    assert result["passed"] is True and result["reverts"]["matched"] == 1


def test_a_different_save_time_fails(tmp_path):
    result = compare(folder(tmp_path, [legacy(1)], [v1(1, saved="2026-12-29T06:12:39Z")]))
    assert result["passed"] is False and result["same_rev_ts"] == 0


def test_a_schema_break_fails(tmp_path):
    broken = v1(1)
    broken["unexpected_field"] = 1  # v1 forbids additional properties
    result = compare(folder(tmp_path, [legacy(1)], [broken]))
    assert result["reverts"]["matched"] == 1
    assert result["schema"]["v1"]["nonconforming"] == 1 and result["passed"] is False


def test_tag_lag_and_duplicates_are_reported(tmp_path):
    result = compare(folder(tmp_path, [legacy(1), legacy(1)], [v1(1, tagged=TAGGED + 2)]))
    assert result["duplicates"] == {"legacy": 1, "v1": 0}
    assert result["tagged_ts_v1_minus_legacy_seconds"] == {"min": 2, "median": 2, "max": 2}


def test_no_reverts_at_all_is_not_a_pass(tmp_path):
    assert compare(folder(tmp_path, [], []))["passed"] is False


@pytest.mark.parametrize("line, expected", [('data: {"a": 1}', [{"a": 1}]), ("data: {broken", []),
                                            (": heartbeat", []), ("event: message", [])])
def test_saved_sse_lines(line, expected):
    assert list(sse_payloads([line])) == expected
