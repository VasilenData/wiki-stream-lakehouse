"""The pinned upstream contract: Wikimedia's JSON Schemas, checked per event, compared with upstream."""
import copy
import hashlib
import json
from pathlib import Path

import pytest

from wikistream import contract
from wikistream.contract import Contract, pinned, upstream
from wikistream.producer import STREAMS, publish
from wikistream.schema import REVERTS_TOPIC

CASES = json.loads((Path(__file__).resolve().parents[1] / "web" / "fixtures" / "parse_cases.json").read_text("utf-8"))
EDIT = next(c["raw"] for c in CASES["edits"] if c["name"] == "edit")
V1 = next(c["raw"] for c in CASES["reverts"] if c["name"] == "v1: newly reverted")
SOURCES = json.loads((contract.SCHEMAS / "SOURCES.json").read_text("utf-8"))["schemas"]


def test_every_pinned_schema_loads_under_its_own_id():
    schemas = pinned()
    assert sorted(schemas) == [
        "/mediawiki/recentchange/1.0.0",
        "/mediawiki/recentchange/1.0.1",
        "/mediawiki/revision/tags-change/1.0.0",
        "/mediawiki/revision/tags-change/1.0.1",
        "/mediawiki/revision/tags_change/1.0.0",
    ]
    assert all(s["$schema"] == "https://json-schema.org/draft-07/schema#" for s in schemas.values())
    assert all(e["url"].startswith(contract.REPOSITORY) and len(e["sha256"]) == 64 for e in SOURCES.values())


def test_conforming_events_of_both_streams_pass():
    check = Contract()
    assert check.check(EDIT) is None
    assert check.check(V1) is None
    assert check.summary()["conforming"] == 2 and check.summary()["nonconforming"] == 0


@pytest.mark.parametrize(
    "mutate, reason",
    [
        (lambda e: e.update(id="1981234567"), "id: type"),
        (lambda e: e.pop("meta"), "meta: required"),
        (lambda e: e["revision"].pop("rev_id"), "revision/rev_id: required"),
        (lambda e: e.update(surprise=1), "(root): additionalProperties"),  # v1 forbids unknown fields
        (lambda e: e["tags"].append({"name": "mw-reverted"}), "tags/2: additionalProperties"),
    ],
)
def test_a_broken_event_is_counted_by_path_and_rule(mutate, reason):
    raw = copy.deepcopy(EDIT if reason.startswith(("id", "meta")) else V1)
    mutate(raw)
    check = Contract()
    assert check.check(raw) == reason
    summary = check.summary()
    assert (summary["checked"], summary["conforming"], summary["nonconforming"]) == (1, 0, 1)


def test_examples_never_carry_event_values():
    raw = copy.deepcopy(EDIT)
    raw["user"] = {"name": "SecretUserName"}  # wrong type: the value must not reach the stats
    check = Contract()
    assert check.check(raw) == "user: type"
    assert "SecretUserName" not in json.dumps(check.summary())


def test_unpinned_versions_and_missing_schema_are_counted_separately():
    check = Contract()
    future = dict(EDIT, **{"$schema": "/mediawiki/recentchange/2.0.0"})
    assert check.check(future) == "unpinned version"
    assert check.check({"id": 1}) == "unpinned version"
    assert check.check("not an event") == "unpinned version"
    summary = check.summary()
    assert summary["unpinned_version"] == 3 and summary["versions"] == {}
    assert [e["schema"] for e in summary["examples"]] == ["/mediawiki/recentchange/2.0.0", "(missing)", "(missing)"]


def test_an_event_from_the_wrong_family_is_flagged():
    check = Contract(expected="/mediawiki/revision/tags_change/")
    assert check.check(EDIT) == "unexpected family"
    assert check.summary()["nonconforming"] == 1


def test_examples_are_capped():
    check = Contract()
    for _ in range(20):
        check.check({"$schema": "/nope/1.0.0"})
    assert len(check.summary()["examples"]) == contract.MAX_EXAMPLES and check.summary()["unpinned_version"] == 20


class FakeProducer:
    def __init__(self):
        self.values, self.callbacks = [], []

    def produce(self, topic, key, value, on_delivery):
        self.values.append(value)
        self.callbacks.append(on_delivery)

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        for callback in self.callbacks:
            callback(None, None)
        return 0


def test_the_contract_observes_and_never_changes_what_is_published():
    broken = copy.deepcopy(V1)
    broken["surprise"] = True  # breaks the v1 schema, but slim_revert still finds a revert
    other = copy.deepcopy(V1)
    other["revision"]["rev_id"] = 1265432200
    events = [V1, broken, other, {"$schema": "/x/1.0.0"}]
    _, topic, normalize, encoder, family = STREAMS["reverts"]
    plain, checked = FakeProducer(), FakeProducer()
    without = publish(iter(events), plain, topic=topic, normalize=normalize, encoder=encoder)
    with_contract = publish(iter(events), checked, topic=topic, normalize=normalize, encoder=encoder,
                            contract=Contract(expected=family))
    assert plain.values == checked.values and len(plain.values) == 3
    assert "schema" not in without
    assert with_contract["schema"]["checked"] == 4
    assert (with_contract["schema"]["nonconforming"], with_contract["schema"]["unpinned_version"]) == (1, 1)


def test_streams_point_at_the_supported_tags_stream():
    assert STREAMS["reverts"][0].endswith("/mediawiki.revision_tags_change.v1")
    assert STREAMS["reverts-legacy"][0].endswith("/mediawiki.revision-tags-change")
    assert STREAMS["reverts"][1] == STREAMS["reverts-legacy"][1] == REVERTS_TOPIC


def fake_repository(new=(), deprecated=(), changed=()):
    """Wikimedia's schema repository as a function of URL. A pinned file serves b"pinned:<url>"."""
    families = {}
    for sid in SOURCES:
        family, _, version = sid.strip("/").rpartition("/")
        families.setdefault(family, set()).add(version)
    urls = {e["url"]: sid for sid, e in SOURCES.items()}

    def get(url):
        if url in urls:
            return b"edited" if urls[url] in changed else b"pinned:" + url.encode()
        family = url.removeprefix(contract.REPOSITORY).rstrip("/")
        names = set(families[family]) | {v for f, v in new if f == family}
        listing = [{"name": n, "type": "file"} for v in names for n in (v, v + ".yaml")]
        listing += [{"name": n, "type": "file"} for n in ("CHANGELOG.md", "current.yaml", "latest", "latest.yaml")]
        if family in deprecated:
            listing.append({"name": "DEPRECATED.md", "type": "file"})
        return json.dumps(listing).encode()

    return get


@pytest.fixture
def pinned_hash(tmp_path, monkeypatch):
    """A copy of SOURCES.json whose digests match the fake repository's pinned files."""
    sources = json.loads((contract.SCHEMAS / "SOURCES.json").read_text("utf-8"))
    for entry in sources["schemas"].values():
        entry["sha256"] = hashlib.sha256(b"pinned:" + entry["url"].encode()).hexdigest()
    (tmp_path / "SOURCES.json").write_text(json.dumps(sources), encoding="utf-8")
    monkeypatch.setattr(contract, "SCHEMAS", tmp_path)


def test_upstream_without_changes_reports_no_drift(pinned_hash):
    report = upstream(fake_repository())
    assert report["drift"] is False and report["changed_files"] == []
    assert report["families"]["mediawiki/recentchange"]["published"] == ["1.0.0", "1.0.1"]


def test_upstream_reports_new_versions_deprecations_and_edited_files(pinned_hash):
    report = upstream(fake_repository(new=[("mediawiki/revision/tags_change", "1.1.0")],
                                      deprecated=["mediawiki/revision/tags-change"],
                                      changed=["/mediawiki/recentchange/1.0.1"]))
    assert report["drift"] is True
    assert report["families"]["mediawiki/revision/tags_change"]["new_versions"] == ["1.1.0"]
    assert report["families"]["mediawiki/revision/tags-change"]["deprecated"] is True
    assert report["families"]["mediawiki/recentchange"]["deprecated"] is False
    assert report["changed_files"] == ["/mediawiki/recentchange/1.0.1"]
