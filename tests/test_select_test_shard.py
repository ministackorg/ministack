"""Check the assignments that independent CI jobs compute from the same collection."""

import io
import json
import re
import sys
import zipfile
from collections import Counter
from pathlib import Path

import pytest
import yaml


@pytest.fixture
def selector(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import select_test_shard

    path = tmp_path / "data_plane.json"
    path.write_text(json.dumps({
        "seconds": {"slow.py": 100, "fast.py": 1, "medium.py": 45, "deleted.py": 200},
        "seconds_per_test": 2,
    }))
    monkeypatch.setattr(select_test_shard, "PROFILE_DIR", tmp_path)
    return select_test_shard


def test_docker_weights_only_apply_to_collected_files(selector):
    counts = {"slow.py": 1, "fast.py": 100, "medium.py": 2, "new.py": 25}
    # The new file weighs 50 seconds, so it precedes the 45-second file.
    expected = [["slow.py"], ["new.py", "medium.py", "fast.py"]]
    weights = selector.file_weights(counts, selector.profile("data_plane"))
    assert selector.build_shards(weights, 2) == expected


@pytest.mark.parametrize("mode", ["parallel", "serial"])
def test_missing_profile_uses_counts(selector, mode, monkeypatch, capsys):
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
    assert "data_plane shard 0: tests=2, files=1, estimated 45.0s" in err
    assert "data_plane shard 1: tests=100, files=1, estimated 1.0s" in err
    assert "97.8%" in err


def test_empty_docker_diagnostics(selector, capsys):
    selector.report_shards([[], []], {}, {}, "data_plane")
    assert "0.0%" in capsys.readouterr().err


def test_parallel_estimate_uses_three_workers_and_file_count_order(selector):
    counts = {"a": 4, "b": 3, "c": 2, "d": 1}
    weights = {"a": 8, "b": 7, "c": 4, "d": 9}
    assert selector.elapsed(list(reversed(counts)), counts, weights, "parallel") == 13
    assert selector.elapsed(list(counts), counts, weights, "serial") == 28


@pytest.mark.parametrize("mode", ["parallel", "serial", "data_plane"])
def test_profile_coverage_and_order(selector, mode):
    counts = {f"test_{i}.py": i + 1 for i in range(20)}
    snapshot = {"seconds": {"test_1.py": 95, "test_7.py": 40}, "seconds_per_test": 0.1}
    plan = selector.plan(counts, mode, 3, snapshot)
    assert plan == selector.plan(dict(reversed(counts.items())), mode, 3, snapshot)
    assert sorted(f for shard in plan for f in shard) == sorted(counts)
    assert plan[0][0] == "test_1.py"


def test_junit_groups_cases_and_includes_skips(selector, tmp_path):
    import shard_timings

    path = tmp_path / "shard.xml"
    path.write_text("""<testsuites><testsuite tests="2" errors="0" failures="0">
        <testcase file="tests/example.py" time="1.25"/>
        <testcase file="tests/example.py" time="0.5"><skipped/></testcase>
        </testsuite></testsuites>""")
    assert shard_timings.summarize(path) == {"counts": {"tests/example.py": 2}, "seconds": {"tests/example.py": 1.75}}
    path.write_text(path.read_text().replace('tests="2"', 'tests="3"'))
    with pytest.raises(ValueError):
        shard_timings.summarize(path)


@pytest.fixture
def updater(selector):
    import update_shard_weights

    return update_shard_weights


def history(n, durations):
    return {i: (Counter(dict.fromkeys(durations, 1)), Counter(durations)) for i in range(n)}


def test_median_and_fallback(updater):
    samples = history(10, {"a": 2, "b": 6})
    samples[0][1]["b"] = 200
    assert updater.calibrate(samples) == {
        "run_ids": list(range(10)), "seconds": {"a": 2, "b": 6}, "seconds_per_test": 4,
    }


@pytest.mark.parametrize("n,extra,eligible", [(9, 50, False), (10, 14, False), (10, 15, True)])
def test_thresholds(updater, n, extra, eligible):
    # Count balancing puts a and c together. Weight balancing pairs a with d.
    samples = history(n, {"a": 50 + extra, "b": 50, "c": 50, "d": 50 - extra})
    assert (updater.evaluate("serial", samples) is not None) == eligible


def test_small_relative_improvement_skipped(updater):
    assert updater.evaluate("serial", history(20, {"a": 520, "b": 500, "c": 500, "d": 480})) is None


def test_invalid_or_missing_artifacts(updater, monkeypatch):
    assert updater.sample({}, "serial") is None
    monkeypatch.setattr(updater, "download", lambda _: {"counts": {"tests/a.py": 1}, "seconds": {"tests/a.py": 1}})
    with pytest.raises(ValueError, match="overlapping"):
        updater.sample({"timings-serial-0": 1, "timings-serial-1": 2}, "serial")


def test_refresh_writes_only_eligible_profiles(updater, selector, monkeypatch):
    def api(path):
        if path.startswith("workflows/"):
            assert "event=push" in path and "status=success" in path and "branch=main" in path
            return json.dumps({"workflow_runs": [{"id": i} for i in range(10)]})
        if path.startswith("runs/"):
            return json.dumps({"artifacts": [
                {"id": i, "name": f"timings-serial-{i}", "expired": False} for i in range(2)
            ]})
        durations = {"a": 90, "c": 50} if path == "artifacts/0/zip" else {"b": 50, "d": 10}
        files = {f"tests/{k}.py": v for k, v in durations.items()}
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as archive:
            archive.writestr("timings.json", json.dumps({"counts": dict.fromkeys(files, 1), "seconds": files}))
        return buf.getvalue()

    monkeypatch.setattr(updater, "api", api)
    monkeypatch.setattr(sys, "argv", ["update_shard_weights.py", "--dry-run"])
    docker = selector.profile("data_plane")
    updater.main()
    assert selector.profile("serial") is None
    monkeypatch.setattr(sys, "argv", ["update_shard_weights.py"])
    updater.main()
    assert selector.profile("serial")["run_ids"] == list(range(10))
    assert selector.profile("parallel") is None
    assert selector.profile("data_plane") == docker
    assert updater.evaluate("serial", history(10, selector.profile("serial")["seconds"])) is None


@pytest.mark.parametrize("observations", [1, 9, 10])
def test_new_file_requires_minimum_history(updater, observations):
    samples = history(10, {"b": 20, "c": 20, "d": 20})
    for i in range(observations):
        counts, durations = samples[i]
        counts["a"] = 1
        durations["a"] = 120
    result = updater.calibrate(samples)
    if observations < 10:
        assert "a" not in result["seconds"]
        assert result["seconds_per_test"] == 20
        assert updater.evaluate("serial", samples) is None
    else:
        assert updater.evaluate("serial", samples)["seconds"]["a"] == 120


def test_no_stable_files_skips_lane(updater):
    samples = {i: (Counter({str(i): 1}), Counter({str(i): 12})) for i in range(10)}
    assert updater.evaluate("serial", samples) is None


def test_matrix_matches_selector_and_timing_failures_are_optional(selector):
    jobs = yaml.safe_load((selector.REPO_ROOT / ".github/workflows/ci.yml").read_text())["jobs"]
    matrix = []
    for name in ("control-plane", "data-plane"):
        job = jobs[name]
        matrix.extend((row["mode"], row["shard_index"], row["shard_count"])
                      for row in job["strategy"]["matrix"]["include"])
        steps = job["steps"]
        summary = next(step for step in steps if step.get("id") == "timings")
        upload = next(step for step in steps if step.get("with", {}).get("path") == "timings.json")
        assert summary["continue-on-error"] and upload["continue-on-error"]
        assert upload["if"] == "steps.timings.outcome == 'success'"
        test_step = next(step for step in steps if "--junitxml=shard.xml" in step.get("run", ""))
        assert not test_step.get("continue-on-error")
        if name == "control-plane":
            assert re.search(rf"-n {selector.PARALLEL_WORKERS} --dist=loadfile\b", test_step["run"])
    assert sorted(matrix) == sorted((mode, i, n) for mode, n in selector.SHARD_COUNTS.items() for i in range(n))
