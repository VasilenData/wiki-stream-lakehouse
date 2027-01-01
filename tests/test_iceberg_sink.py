import pytest

pytest.importorskip("pyiceberg")
pytest.importorskip("sqlalchemy")

from wikistream.iceberg_sink import append_events, read_events, snapshot_count  # noqa: E402
from wikistream.synthetic import BASE, make  # noqa: E402


def sample():
    return [make(1, "enwiki", BASE, bot=True, delta=-5), make(2, "dewiki", BASE + 60, rev_id=7), make(3, "enwiki", BASE + 61)]


def test_round_trip_preserves_every_row(tmp_path):
    recs = sample()
    assert append_events(tmp_path, recs) == 3
    got = read_events(tmp_path).to_pylist()
    assert sorted(got, key=lambda r: r["id"]) == recs


def test_each_append_is_a_new_snapshot_and_rows_accumulate(tmp_path):
    append_events(tmp_path, sample()[:2])
    append_events(tmp_path, sample()[2:])
    assert snapshot_count(tmp_path) == 2
    assert sorted(r["id"] for r in read_events(tmp_path).to_pylist()) == [1, 2, 3]


def test_empty_append_creates_table_without_snapshot(tmp_path):
    assert append_events(tmp_path, []) == 0
    assert read_events(tmp_path).num_rows == 0
    assert snapshot_count(tmp_path) == 0


def test_empty_append_after_data_keeps_snapshot_and_rows(tmp_path):
    append_events(tmp_path, sample())
    before = snapshot_count(tmp_path)
    assert append_events(tmp_path, []) == 0
    assert snapshot_count(tmp_path) == before == 1
    assert sorted(r["id"] for r in read_events(tmp_path).to_pylist()) == [1, 2, 3]


def test_required_column_rejects_missing_value(tmp_path):
    bad = make(1, "enwiki", BASE)
    bad["event_ts"] = None
    with pytest.raises(Exception):
        append_events(tmp_path, [bad])
