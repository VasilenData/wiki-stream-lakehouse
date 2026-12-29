"""Batch reconciliation: bucket assignment, editor typing, privacy and verification, offline."""
import csv
import json

import pytest

from wikistream import backfill

API = "https://xx.example.org/w/api.php"


def write_csv(path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)


@pytest.fixture
def evidence(tmp_path):
    # rev 1 streamed, rev 2 seen live but tagged late, rev 3-14 older edits by one editor (bulk),
    # rev 15 by a temporary account, rev 16 by an IP, rev 17 by a bot, rev 18 deleted,
    # rev 19 with a hidden user.
    ts = 1_798_400_000
    reverts = [("xxwiki", i, ts - 60 * i, ts + 100) for i in range(1, 20)]
    write_csv(tmp_path / "reverts.csv", ["wiki", "rev_id", "rev_ts", "tagged_ts"], reverts)
    write_csv(tmp_path / "candidate_edits.csv", ["wiki", "rev_id", "event_ts", "bot"],
              [("xxwiki", 1, ts - 60, 0), ("xxwiki", 2, ts - 120, 0)])
    write_csv(tmp_path / "streaming_joined.csv", ["wiki", "rev_id", "seconds_to_revert"], [("xxwiki", 1, 160)])
    return tmp_path, ts


def fake_api(ts):
    def iso(epoch):
        from datetime import datetime, timezone
        return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def rev(i, **extra):
        return {"revid": i, "timestamp": iso(ts - 60 * i), "user": extra.pop("user", f"User{i}"), **extra}

    revisions = [rev(1), rev(2)] + [rev(i, user="Bulk") for i in range(3, 15)] + [
        rev(15, user="~2026-1234-5", temp=True), rev(16, user="192.0.2.7", anon=True),
        rev(17, user="TidyBot"), rev(19, userhidden=True, user="")]
    calls = []

    def get_json(url, params):
        calls.append((url, dict(params)))
        if params.get("action") == "sitematrix":
            return {"sitematrix": {"count": 2, "0": {"site": [{"dbname": "xxwiki", "url": "https://xx.example.org"}]},
                                   "specials": [{"dbname": "closedwiki", "url": "https://c.example.org", "closed": ""}]}}
        if params.get("prop") == "revisions":
            wanted = {int(x) for x in params["revids"].split("|")}
            assert len(wanted) <= backfill.BATCH
            return {"query": {"pages": [{"revisions": [r for r in revisions if r["revid"] in wanted]}]}}
        if params.get("list") == "users":
            names = params["ususers"].split("|")
            return {"query": {"users": [{"name": n, "groups": ["bot"] if n == "TidyBot" else ["user"]} for n in names]}}
        raise AssertionError(params)

    return get_json, calls


def test_every_revert_lands_in_exactly_one_bucket(evidence):
    folder, ts = evidence
    get_json, calls = fake_api(ts)
    result = backfill.build(str(folder), get_json=get_json, pause=0)
    assert result["matched_by"] == {"stream": 1, "archive": 1, "api": 16, "unresolved": 1}
    assert result["matched_total"] == 18 and result["revert_tags"] == 19
    assert result["editor_types"] == {"registered": 14, "temporary": 1, "anonymous": 1, "bot": 1, "hidden": 1}
    assert result["api_timestamp_agrees"] == result["api_revisions"] == 18


def test_bulk_revert_is_detected_without_naming_the_editor(evidence):
    folder, ts = evidence
    get_json, _ = fake_api(ts)
    result = backfill.build(str(folder), get_json=get_json, pause=0)
    assert result["bulk_revert_editors"] == 1 and result["bulk_revert_tags"] == 12
    text = (folder / "backfill.csv").read_text(encoding="utf-8")
    for name in ("Bulk", "TidyBot", "192.0.2.7", "~2026"):
        assert name not in text
    rows = list(csv.DictReader(open(folder / "backfill.csv", encoding="utf-8")))
    assert len({r["editor"] for r in rows if r["rev_id"] in {str(i) for i in range(3, 15)}}) == 1
    assert next(r for r in rows if r["rev_id"] == "19")["editor"] == ""  # hidden users get no hash


def test_salt_changes_between_runs_so_hashes_cannot_be_linked(evidence):
    folder, ts = evidence
    get_json, _ = fake_api(ts)
    backfill.build(str(folder), get_json=get_json, pause=0)
    first = (folder / "backfill.csv").read_text(encoding="utf-8")
    backfill.build(str(folder), get_json=get_json, pause=0)
    assert first != (folder / "backfill.csv").read_text(encoding="utf-8")
    assert backfill.verify(str(folder)) == []


def test_requests_are_batched_and_closed_wikis_skipped(evidence):
    folder, ts = evidence
    get_json, calls = fake_api(ts)
    endpoints = backfill.api_endpoints(get_json)
    assert endpoints == {"xxwiki": API}
    many = list(range(1, 121))
    backfill.fetch_revisions(get_json, API, many)
    assert sum(1 for _, p in calls if p.get("prop") == "revisions") == 3  # 120 ids -> 50 + 50 + 20


def test_verify_catches_an_edited_figure_and_a_missing_row(evidence):
    folder, ts = evidence
    get_json, _ = fake_api(ts)
    backfill.build(str(folder), get_json=get_json, pause=0)
    published = json.loads((folder / "backfill.json").read_text())
    published["matched_total"] += 1
    (folder / "backfill.json").write_text(json.dumps(published))
    assert any("matched_total" in p for p in backfill.verify(str(folder)))
    lines = (folder / "backfill.csv").read_text().splitlines()
    (folder / "backfill.csv").write_text("\n".join(lines[:-1]) + "\n")
    assert any("one row per revert tag" in p for p in backfill.verify(str(folder)))


@pytest.mark.parametrize("rev,bots,kind", [
    ({"user": "A"}, set(), "registered"),
    ({"user": "A"}, {"A"}, "bot"),
    ({"user": "~2026-1-2", "temp": True}, set(), "temporary"),
    ({"user": "~2026-1-2"}, set(), "temporary"),
    ({"user": "2001:db8::1", "anon": True}, set(), "anonymous"),
    ({"userhidden": True}, set(), "hidden"),
])
def test_editor_type(rev, bots, kind):
    assert backfill.editor_type(rev, bots) == kind


def test_median_and_epoch():
    assert backfill.median([]) is None
    assert backfill.median([3, 1, 2]) == 2.0
    assert backfill.median([1, 2, 3, 4]) == 2.5
    assert backfill.epoch("1970-01-01T00:01:00Z") == 60


class _Resp:
    def __init__(self, status=200, body=None, retry_after=None):
        self.status_code, self._body = status, body or {}
        self.headers = {"Retry-After": retry_after} if retry_after else {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self._body


def _fake_get(monkeypatch, responses):
    requests = pytest.importorskip("requests")
    queue = list(responses)
    monkeypatch.setattr(requests, "get", lambda *a, **k: queue.pop(0))
    return queue


def test_http_retries_honor_retry_after_and_log_the_reason(monkeypatch, capsys):
    _fake_get(monkeypatch, [_Resp(429, retry_after="7"), _Resp(503), _Resp(200, {"error": {"code": "maxlag"}}),
                            _Resp(200, {"query": {"pages": []}})])
    waits = []
    body = backfill.http_get_json("https://www.wikidata.org/w/api.php", {"action": "query"}, sleep=waits.append)
    assert body == {"query": {"pages": []}}
    assert waits == [7.0, 4.0, 8.0]  # Retry-After, then backoff, then at least 5 s for maxlag
    err = capsys.readouterr().err
    assert "after HTTP 429" in err and "after HTTP 503" in err and "after maxlag" in err


def test_http_gives_up_with_the_last_reason(monkeypatch):
    _fake_get(monkeypatch, [_Resp(200, {"error": {"code": "maxlag"}}, retry_after="5")] * 3)
    with pytest.raises(RuntimeError, match=r"gave up after 3 attempts \(last: maxlag\)"):
        backfill.http_get_json("https://www.wikidata.org/w/api.php", {}, retries=3, sleep=lambda s: None)
