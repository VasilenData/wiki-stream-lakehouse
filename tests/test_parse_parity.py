"""web/fixtures/parse_cases.json is shared with the browser monitor (web/revertjoin.test.mjs).

Both languages must turn every raw event in it into the same record, so the live page applies the
pipeline's parsing rules, not a look-alike.
"""
import json
from pathlib import Path

import pytest

from wikistream.schema import slim, slim_revert

CASES = json.loads((Path(__file__).resolve().parents[1] / "web" / "fixtures" / "parse_cases.json").read_text("utf-8"))


@pytest.mark.parametrize("case", CASES["edits"], ids=lambda c: c["name"])
def test_edit_case(case):
    assert slim(case["raw"]) == case["expected"]


@pytest.mark.parametrize("case", CASES["reverts"], ids=lambda c: c["name"])
def test_revert_case(case):
    assert slim_revert(case["raw"]) == case["expected"]


def test_cases_cover_accepted_and_rejected_events():
    for kind in ("edits", "reverts"):
        outcomes = {c["expected"] is None for c in CASES[kind]}
        assert outcomes == {True, False}
