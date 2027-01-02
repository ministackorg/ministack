"""Collect tests and select one shard for a static CI matrix runner.

Each control-plane or data-plane matrix runner invokes this script with its own mode,
shard index, and shard count. The script collects the current test files,
balances them for that mode, and emits only the files assigned to that
runner. The matrix is deliberately defined in the workflow; this script
does not create or plan the matrix itself.
"""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


SHARD_COUNTS = {"parallel": 3, "serial": 2, "data_plane": 2}
PARALLEL_WORKERS = 3
PROFILE_DIR = Path(__file__).with_name("shard_weights")


def profile(mode):
    path = PROFILE_DIR / f"{mode}.json"
    return json.loads(path.read_text()) if path.exists() else None


def file_weights(counts, snapshot):
    if not snapshot:
        return counts
    return {
        path: snapshot["seconds"].get(path, count * snapshot["seconds_per_test"])
        for path, count in counts.items()
    }


def elapsed(files, counts, weights, mode):
    if mode != "parallel":
        return sum(weights[f] for f in files)
    # xdist loadfile queues larger test counts first. Approximate its dynamic
    # dispatch by assigning the next whole file to the first free worker.
    workers = [0.0] * PARALLEL_WORKERS
    for f in sorted(files, key=counts.__getitem__, reverse=True):
        workers[workers.index(min(workers))] += weights[f]
    return max(workers)


def report_shards(shards, counts, weights, mode):
    totals = []
    for i, files in enumerate(shards):
        seconds = elapsed(files, counts, weights, mode)
        totals.append(seconds)
        tests = sum(counts[f] for f in files)
        print(f"{mode} shard {i}: tests={tests}, files={len(files)}, estimated {seconds:.1f}s", file=sys.stderr)
    spread = (max(totals) - min(totals)) / max(totals) if max(totals) else 0
    print(f"Estimated imbalance (range / slowest): {spread:.1%}", file=sys.stderr)


def collect_by_file(mode: str | None = None) -> dict[str, dict[str, int]] | dict[str, int]:
    """Collect test counts per file, split by mode, in a single pytest pass.

    Returns ``{file: {"parallel": n, "serial": n, "data_plane": n}}``. When ``mode`` is given,
    returns the flat ``{file: n}`` for that mode only (files with 0 omitted),
    which is the shape the sharding helpers consume.

    One pass rather than one per ``-m`` filter: collection dominates the
    shard-planning job, and both counts come out of the same collected set.
    """
    from _collect_plan_plugin import COLLECT_PLAN_FILENAME

    out_path = REPO_ROOT / COLLECT_PLAN_FILENAME
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        p for p in (str(Path(__file__).resolve().parent), env.get("PYTHONPATH", "")) if p
    )
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "--no-header",
         "-p", "_collect_plan_plugin", "tests/"],
        capture_output=True, text=True, env=env, cwd=REPO_ROOT,
    )
    # 0 = ok, 5 = no tests collected (valid for a suite with no matching tests)
    if result.returncode not in (0, 5) or not out_path.exists():
        print(result.stdout[-2000:] if result.stdout else "", file=sys.stderr)
        print(result.stderr[-2000:] if result.stderr else "", file=sys.stderr)
        raise SystemExit(
            f"pytest --collect-only failed (exit {result.returncode}) "
            f"— aborting to avoid silently skipping tests"
        )

    counts: dict[str, dict[str, int]] = json.loads(out_path.read_text())
    out_path.unlink(missing_ok=True)

    if mode is None:
        return counts
    return {f: c[mode] for f, c in counts.items() if c.get(mode)}


def build_shards(weights: dict[str, float], n: int) -> list[list[str]]:
    """Assign whole files to the lightest shard, breaking equal weights by path."""
    shards, totals = [[] for _ in range(n)], [0] * n
    for f in sorted(weights, key=lambda path: (-weights[path], path)):
        i = min(range(n), key=totals.__getitem__)
        shards[i].append(f)
        totals[i] += weights[f]
    return shards


def plan(counts, mode, n, snapshot):
    weights = file_weights(counts, snapshot)
    if mode != "parallel" or not snapshot:
        return build_shards(weights, n)

    # Break equal projected finish times by work, then by shard index.
    shards = [[] for _ in range(n)]
    for f in sorted(weights, key=lambda path: (-weights[path], path)):
        def cost(files):
            return elapsed(files + [f], counts, weights, mode), sum(weights[x] for x in files)

        min(shards, key=cost).append(f)
    return shards


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--shard-index", type=int, required=True)
    p.add_argument("--shard-count", type=int, required=True)
    p.add_argument("--mode", choices=SHARD_COUNTS, required=True)
    p.add_argument("--exclude", action="append", default=[])
    p.add_argument("--format", choices=["shell", "json"], default="shell")
    args = p.parse_args()

    if args.shard_count <= 0:
        raise SystemExit("--shard-count must be greater than 0")
    if not 0 <= args.shard_index < args.shard_count:
        raise SystemExit("--shard-index must be in range [0, --shard-count)")

    counts = collect_by_file(args.mode)
    counts = {f: c for f, c in counts.items() if f not in args.exclude}
    snapshot = profile(args.mode)
    shards = plan(counts, args.mode, args.shard_count, snapshot)
    if snapshot:
        report_shards(shards, counts, file_weights(counts, snapshot), args.mode)
    selected = shards[args.shard_index]

    if args.format == "json":
        print(json.dumps(selected))
    else:
        print(" ".join(selected))


if __name__ == "__main__":
    main()
