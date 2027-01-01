"""Refresh Docker estimates with python scripts/update_shard_weights.py --runs 10.

Requires gh authenticated for ministackorg/ministack. Review and commit the
JSON diff. No download happens during CI. Each sequential pytest completion
is charged the interval since the preceding completion (initially collection
end), so estimates include fixtures and may change with image cache reuse.
"""

import argparse
import json
import re
import subprocess
import sys
from collections import Counter, defaultdict
from datetime import datetime
from statistics import median

from select_test_shard import WEIGHTS_PATH, build_shards, docker_weights, report_shards


def api(path):
    # Errors following redirects can include signed log URLs.
    return subprocess.check_output(
        ["gh", "api", f"repos/ministackorg/ministack/actions/{path}"], text=True, stderr=subprocess.PIPE,
    )


def parse_log(log):
    counts, seconds = Counter(), Counter()
    selected = None
    for line in log.splitlines():
        # Actions UTC timestamps include seven fractional digits. Keep microseconds.
        if match := re.search(r"collected (\d+) items?(?: / \d+ deselected / (\d+) selected)?$", line):
            selected = int(match[2] or match[1])
            previous = datetime.fromisoformat(line[:26])
        elif selected and (match := re.search(r"Z (tests/\S+?\.py)::.* (?:PASSED|SKIPPED|XFAIL|XPASS)\b", line)):
            now = datetime.fromisoformat(line[:26])
            if now < previous:
                raise ValueError("out-of-order timestamps")
            counts[match[1]] += 1
            seconds[match[1]] += (now - previous).total_seconds()
            previous = now
    if not selected or counts.total() != selected:
        raise ValueError(f"expected {selected} selected tests, found {counts.total()} completions")
    return counts, seconds


def docker_run(run_id):
    jobs = json.loads(api(f"runs/{run_id}/jobs?per_page=100"))["jobs"]
    counts, seconds = Counter(), Counter()
    for i in range(2):
        name = f"data plane (docker, {i}, 2)"
        job = next((j for j in jobs if j["name"] == name and j["conclusion"] == "success"), None)
        if not job:
            raise ValueError(f"run {run_id} has no successful {name}")
        files, times = parse_log(api(f"jobs/{job['id']}/logs"))
        if counts.keys() & files.keys():
            raise ValueError(f"run {run_id} split a file across Docker jobs")
        counts.update(files)
        seconds.update(times)
    return counts, seconds


def calibrate(runs):
    samples = defaultdict(list)
    rates = []
    for counts, times in runs:
        rates.append(times.total() / counts.total())
        for path, duration in times.items():
            samples[path].append(duration)
    return {
        "seconds": {f: max(0.01, round(median(values), 2)) for f, values in sorted(samples.items())},
        "seconds_per_test": max(0.01, round(median(rates), 2)),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=10)
    args = parser.parse_args()
    if not 1 <= args.runs <= 100:
        parser.error("--runs must be between 1 and 100")
    runs = json.loads(api(f"workflows/ci.yml/runs?status=success&per_page={args.runs}"))["workflow_runs"]
    ids = [r["id"] for r in runs]
    if len(ids) != args.runs:
        raise ValueError(f"only {len(ids)} successful runs available")
    samples = [docker_run(run_id) for run_id in ids]
    snapshot = {"run_ids": ids, **calibrate(samples)}
    counts = samples[0][0]
    updated = docker_weights(counts, snapshot)
    current = docker_weights(counts, json.loads(WEIGHTS_PATH.read_text()))
    for label, weights in [("Before", current), ("After", updated)]:
        print(f"{label} (latest collection, both scored with refreshed estimates)", file=sys.stderr)
        report_shards(build_shards(weights, 2), counts, updated)
    WEIGHTS_PATH.write_text(json.dumps(snapshot, indent=2) + "\n")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        sys.exit(f"Could not refresh Docker weights: {exc}")
