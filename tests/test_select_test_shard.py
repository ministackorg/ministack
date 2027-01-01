"""Check the assignments that independent CI jobs compute from the same collection."""

import json
import sys
from pathlib import Path

import pytest


@pytest.fixture
def selector(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import select_test_shard

    monkeypatch.setattr(select_test_shard, "DATA_PLANE_SECONDS", {
        "slow.py": 100, "fast.py": 1, "medium.py": 45, "deleted.py": 200,
    })
    monkeypatch.setattr(select_test_shard, "DATA_PLANE_SECONDS_PER_TEST", 2)
    return select_test_shard


def test_docker_weights_only_apply_to_collected_files(selector):
    counts = {"slow.py": 1, "fast.py": 100, "medium.py": 2, "new.py": 25}
    # The new file weighs 50 seconds, so it precedes the 45-second file.
    expected = [["slow.py"], ["new.py", "medium.py", "fast.py"]]
    assert selector.build_shards(counts, 2, mode="data_plane") == expected


@pytest.mark.parametrize("mode", ["parallel", "serial"])
def test_control_plane_still_uses_counts(selector, mode):
    counts = {"fast.py": 100, "slow.py": 1, "medium.py": 2}
    assert selector.build_shards(counts, 2, mode=mode) == [["fast.py"], ["medium.py", "slow.py"]]


def test_docker_shards_agree_across_collection_orders(selector):
    counts = {"c.py": 1, "b.py": 1, "a.py": 1}
    expected = [["a.py", "c.py"], ["b.py"]]
    for order in (counts, dict(reversed(counts.items()))):
        assert selector.build_shards(order, 2, mode="data_plane") == expected
    assert selector.build_shards({}, 2, mode="data_plane") == [[], []]


def test_docker_cli_excludes_before_balancing(selector, monkeypatch, capsys):
    counts = {"slow.py": 1, "medium.py": 2, "fast.py": 100}
    monkeypatch.setattr(selector, "collect_by_file", lambda mode: counts)
    monkeypatch.setattr(sys, "argv", [
        "select_test_shard.py", "--mode", "data_plane", "--shard-count", "2",
        "--shard-index", "0", "--exclude", "slow.py", "--format", "json",
    ])
    selector.main()
    assert json.loads(capsys.readouterr().out) == ["medium.py"]
