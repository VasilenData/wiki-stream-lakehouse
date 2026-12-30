"""Daily live-run history: rows come from evidence folders and can be recomputed from them."""

import csv
import shutil
import subprocess
from pathlib import Path

import pytest

from wikistream import history

REPO = Path(__file__).resolve().parent.parent
RUN = REPO / "docs" / "evidence" / "revert-join-2026-12-27"
SCRIPT = REPO / "scripts" / "live_run.sh"


@pytest.fixture
def repo(tmp_path):
    """A minimal repo layout: one evidence folder and an empty docs/live."""
    shutil.copytree(RUN, tmp_path / "docs" / "evidence" / RUN.name)
    (tmp_path / "docs" / "live").mkdir()
    return tmp_path


def test_row_carries_the_published_figures():
    r = history.row(RUN, "2026-12-27", root=REPO)
    assert r["evidence"] == "docs/evidence/revert-join-2026-12-27"
    assert (r["edits"], r["revert_tags"], r["joined_within_30m"]) == ("141619", "1427", "356")
    assert (r["human_pct"], r["bot_pct"]) == ("0.63", "0.07")  # within 30 minutes
    assert (r["matched_pct"], r["unresolved"], r["capture_minutes"]) == ("99.9", "2", "60")
    assert r["restarted_after_sigkill"] == r["archive_exact"] == r["streaming_equals_batch"] == "true"
    assert r["window_fully_observed"] == "true"  # revert tags were captured 30 minutes past the last edit


def test_committed_history_verifies():
    assert history.verify(REPO / "docs" / "live" / "history.csv") == []


def test_append_replaces_a_rerun_on_the_same_day_and_keeps_order(repo):
    h = repo / "docs" / "live" / "history.csv"
    folder = repo / "docs" / "evidence" / RUN.name
    history.append(folder, h, "2026-12-29", "https://example.invalid/run/2")
    history.append(folder, h, "2026-12-27")
    history.append(folder, h, "2026-12-29", "https://example.invalid/run/3")
    rows = history.read(h)
    assert [r["date"] for r in rows] == ["2026-12-27", "2026-12-29"]
    assert rows[1]["run_url"].endswith("/3")
    assert history.verify(h) == []


def test_verify_catches_an_edited_row(repo):
    h = repo / "docs" / "live" / "history.csv"
    history.append(repo / "docs" / "evidence" / RUN.name, h, "2026-12-27")
    rows = history.read(h)
    rows[0]["human_pct"] = "0.90"
    with h.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=history.FIELDS, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    assert history.verify(h) == ["2026-12-27 human_pct: stored '0.90', folder gives '0.63'"]


def test_pruned_folders_keep_their_rows(repo):
    live = repo / "docs" / "live"
    h = live / "history.csv"
    for day in ("2026-12-29", "2026-12-30", "2026-12-31"):
        shutil.copytree(RUN, live / day)
        history.append(live / day, h)
    (live / "notes").mkdir()
    assert history.prune(live, keep=2) == ["2026-12-29"]
    assert sorted(p.name for p in live.iterdir() if p.is_dir()) == ["2026-12-30", "2026-12-31", "notes"]
    assert [r["date"] for r in history.read(h)] == ["2026-12-29", "2026-12-30", "2026-12-31"]
    assert history.verify(h) == []


def test_append_rejects_a_folder_without_a_date(repo):
    with pytest.raises(ValueError):
        history.append(repo / "docs" / "evidence" / RUN.name, repo / "docs" / "live" / "history.csv")


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_live_run_script_parses_and_waits_on_producer_pids():
    assert subprocess.run(["bash", "-n", str(SCRIPT)], check=False).returncode == 0
    body = SCRIPT.read_text()
    assert 'wait "$PE" "$PR"' in body
    assert "while pgrep" not in body  # the 2026-12-27 wait loop matched its own shell
    assert body.index("stamp sigkill") < body.index("stamp restart") < body.index('"${JOB[@]}" --once')
    assert "for attempt in 1 2 3" in body  # the API-dependent batch step gets three tries


def test_schema_breaks_sum_both_producers_and_stay_blank_for_older_runs():
    from wikistream.history import _schema_breaks

    clean = {"nonconforming": 0, "unpinned_version": 0}
    assert _schema_breaks({"edits": {"acknowledged": 5}, "reverts": {"acknowledged": 1}}) is None
    assert _schema_breaks({"edits": {"schema": clean}, "reverts": {"schema": clean}}) == 0
    assert _schema_breaks({"edits": {"schema": {"nonconforming": 2, "unpinned_version": 1}},
                           "reverts": {"schema": {"nonconforming": 0, "unpinned_version": 4}}}) == 7
