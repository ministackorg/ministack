"""Check the assignments that independent CI jobs compute from the same collection."""

import json
import sys
from pathlib import Path

import pytest


@pytest.fixture
def selector(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import select_test_shard

    path = tmp_path / "weights.json"
    path.write_text(json.dumps({
        "seconds": {"slow.py": 100, "fast.py": 1, "medium.py": 45, "deleted.py": 200},
        "seconds_per_test": 2,
    }))
    monkeypatch.setattr(select_test_shard, "WEIGHTS_PATH", path)
    return select_test_shard


def test_docker_weights_only_apply_to_collected_files(selector):
    counts = {"slow.py": 1, "fast.py": 100, "medium.py": 2, "new.py": 25}
    # The new file weighs 50 seconds, so it precedes the 45-second file.
    expected = [["slow.py"], ["new.py", "medium.py", "fast.py"]]
    weights = selector.docker_weights(counts, json.loads(selector.WEIGHTS_PATH.read_text()))
    assert selector.build_shards(weights, 2) == expected


@pytest.mark.parametrize("mode", ["parallel", "serial"])
def test_control_plane_still_uses_counts(selector, mode, monkeypatch, capsys):
    counts = {"fast.py": 100, "slow.py": 1, "medium.py": 2}
    monkeypatch.setattr(selector, "collect_by_file", lambda mode: counts)
    monkeypatch.setattr(sys, "argv", [
        "select_test_shard.py", "--mode", mode, "--shard-count", "2", "--shard-index", "0",
    ])
    selector.main()
    assert capsys.readouterr() == ("fast.py\n", "")


def test_docker_shards_agree_across_collection_orders(selector):
    counts = {"c.py": 1, "b.py": 1, "a.py": 1}
    expected = [["a.py", "c.py"], ["b.py"]]
    for order in (counts, dict(reversed(counts.items()))):
        assert selector.build_shards(order, 2) == expected
    assert selector.build_shards({}, 2) == [[], []]


def test_docker_cli_excludes_before_balancing(selector, monkeypatch, capsys):
    counts = {"slow.py": 1, "medium.py": 2, "fast.py": 100}
    monkeypatch.setattr(selector, "collect_by_file", lambda mode: counts)
    monkeypatch.setattr(sys, "argv", [
        "select_test_shard.py", "--mode", "data_plane", "--shard-count", "2",
        "--shard-index", "0", "--exclude", "slow.py", "--format", "json",
    ])
    selector.main()
    out, err = capsys.readouterr()
    assert json.loads(out) == ["medium.py"]
    assert "Docker shard 0: tests=2, files=1, estimated 45.0s" in err
    assert "Docker shard 1: tests=100, files=1, estimated 1.0s" in err
    assert "97.8%" in err


def test_empty_docker_diagnostics(selector, capsys):
    selector.report_shards([[], []], {}, {})
    assert "0.0%" in capsys.readouterr().err


@pytest.fixture
def updater(selector, monkeypatch):
    import update_shard_weights

    monkeypatch.setattr(update_shard_weights, "WEIGHTS_PATH", selector.WEIGHTS_PATH)
    monkeypatch.setattr(sys, "argv", ["update_shard_weights.py", "--runs", "1"])
    return update_shard_weights


LOG = """2027-01-01T10:00:00.0000000Z collecting ... collected 4 items / 2 deselected / 2 selected
2027-01-01T10:00:04.0000000Z tests/test_a.py::test_a[1::int] PASSED [ 50%]
2027-01-01T10:00:05.0000000Z tests/test_a.py::test_b SKIPPED [100%]
"""


def test_median_durations_and_per_test_fallback(updater):
    samples = [updater.parse_log(LOG.replace("00:05.", end)) for end in ("00:05.", "00:06.", "01:00.")]
    assert updater.calibrate(samples) == {"seconds": {"tests/test_a.py": 6}, "seconds_per_test": 3}


@pytest.mark.parametrize("second", [LOG, LOG.split("SKIPPED")[0], LOG.replace("00:05.", "00:03.")])
def test_refresh_rejects_duplicate_partial_or_unordered_logs(updater, monkeypatch, second):
    before = updater.WEIGHTS_PATH.read_text()
    mock_downloads(updater, monkeypatch, second)
    with pytest.raises(ValueError):
        updater.main()
    assert updater.WEIGHTS_PATH.read_text() == before


def mock_downloads(updater, monkeypatch, second):
    jobs = [{"name": f"data plane (docker, {i}, 2)", "id": i, "conclusion": "success"} for i in range(2)]
    responses = {
        "workflows/ci.yml/runs?status=success&per_page=1": json.dumps({"workflow_runs": [{"id": 42}]}),
        "runs/42/jobs?per_page=100": json.dumps({"jobs": jobs}),
        "jobs/0/logs": LOG,
        "jobs/1/logs": second,
    }
    monkeypatch.setattr(updater, "api", responses.__getitem__)


def test_refresh_writes_snapshot_with_provenance(updater, monkeypatch, capsys):
    mock_downloads(updater, monkeypatch, LOG.replace("test_a.py", "test_c.py"))
    updater.main()
    assert json.loads(updater.WEIGHTS_PATH.read_text()) == {
        "run_ids": [42], "seconds": {"tests/test_a.py": 5, "tests/test_c.py": 5}, "seconds_per_test": 2.5,
    }
    err = capsys.readouterr().err
    assert "Before" in err and "After" in err
