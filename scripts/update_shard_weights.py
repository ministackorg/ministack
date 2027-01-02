"""Propose independent profile updates from successful default-branch CI runs.

Run with an authenticated gh CLI. See scripts/shard_weights/README.md.
"""

import argparse
import io
import json
import math
import os
import re
import subprocess
import zipfile
from collections import Counter, defaultdict
from statistics import median

import select_test_shard as selector

MIN_SAMPLES = 10


def api(path):
    repo = os.environ.get("GITHUB_REPOSITORY", "ministackorg/ministack")
    return subprocess.check_output(["gh", "api", f"repos/{repo}/actions/{path}"], stderr=subprocess.PIPE)


def download(artifact_id):
    archive = api(f"artifacts/{artifact_id}/zip")
    with zipfile.ZipFile(io.BytesIO(archive)) as z:
        if z.getinfo("timings.json").file_size > 1_000_000:
            raise ValueError("unexpected timing report size")
        return json.loads(z.read("timings.json"))


def sample(artifacts, mode):
    counts, seconds = Counter(), Counter()
    for i in range(selector.SHARD_COUNTS[mode]):
        key = f"timings-{mode}-{i}"
        if key not in artifacts:
            return None
        report = download(artifacts[key])
        files, times = report["counts"], report["seconds"]
        if not files or files.keys() != times.keys() or counts.keys() & files.keys():
            raise ValueError(f"{key}: inconsistent or overlapping files")
        for path, n in files.items():
            t = times[path]
            if (not re.fullmatch(r"tests/(?:\w+/)*\w+\.py", path) or type(n) is not int or n < 1
                    or not math.isfinite(t) or t < 0):
                raise ValueError(f"{key}: invalid timing record")
        counts.update(files)
        seconds.update(times)
    return counts, seconds


def calibrate(samples):
    by_file = defaultdict(list)
    for _, times in samples.values():
        for path, duration in times.items():
            by_file[path].append(duration)

    # A new or rarely selected file must not skew either its own weight or
    # the fallback rate for every other new file.
    supported = {path: values for path, values in by_file.items() if len(values) >= MIN_SAMPLES}
    if not supported:
        return None
    rates = []
    for counts, times in samples.values():
        files = counts.keys() & supported.keys()
        if files:
            rates.append(sum(times[f] for f in files) / sum(counts[f] for f in files))
    return {
        "run_ids": list(samples),
        "seconds": {f: max(0.01, round(median(v), 2)) for f, v in sorted(supported.items())},
        "seconds_per_test": max(0.01, round(median(rates), 3)),
    }


def evaluate(mode, samples):
    if len(samples) < MIN_SAMPLES:
        print(f"- {mode}: {len(samples)}/{MIN_SAMPLES} complete runs required. No change.")
        return None
    candidate = calibrate(samples)
    counts, _ = next(iter(samples.values()))
    if not candidate or counts.keys().isdisjoint(candidate["seconds"]):
        print(f"- {mode}: no current file has {MIN_SAMPLES} samples. No change.")
        return None
    weights = selector.file_weights(counts, candidate)

    def estimate(snapshot):
        shards = selector.plan(counts, mode, selector.SHARD_COUNTS[mode], snapshot)
        return [selector.elapsed(files, counts, weights, mode) for files in shards]

    before = estimate(selector.profile(mode))
    after = estimate(candidate)
    peak = max(before)
    saved = peak - max(after)
    spread = (peak - min(before)) / peak
    eligible = spread > 0.10 and saved >= 15 and saved / peak >= 0.05
    print(f"- {mode}: {len(samples)} runs, estimated slowest shard {peak:.1f}s → {max(after):.1f}s "
          f"({saved / peak:.1%} saving), current imbalance {spread:.1%}. "
          f"{'Update' if eligible else 'No change'}.")
    return candidate if eligible else None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=20)
    parser.add_argument("--branch", default="main")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if not MIN_SAMPLES <= args.runs <= 100:
        parser.error("--runs must be between 10 and 100")
    runs = json.loads(api(f"workflows/ci.yml/runs?event=push&status=success&branch={args.branch}"
                          f"&per_page={args.runs}"))["workflow_runs"]
    samples = {mode: {} for mode in selector.SHARD_COUNTS}
    for run in runs:
        run_id = run["id"]
        items = json.loads(api(f"runs/{run_id}/artifacts?per_page=100"))["artifacts"]
        artifacts = {a["name"]: a["id"] for a in items if not a["expired"]}
        for mode, history in samples.items():
            pair = sample(artifacts, mode)
            if pair:
                history[run_id] = pair

    # Finish validation and evaluation of every lane before writing any file.
    updates = {mode: evaluate(mode, history) for mode, history in samples.items()}
    for mode, snapshot in updates.items():
        if snapshot and not args.dry_run:
            path = selector.PROFILE_DIR / f"{mode}.json"
            path.write_text(json.dumps(snapshot, indent=2) + "\n")


if __name__ == "__main__":
    main()
