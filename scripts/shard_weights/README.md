# Test shard maintenance

Each matrix job reads its own lane's committed JSON snapshot. The selector
only assigns files in the current pytest collection. Unseen files use the
lane's median seconds per test multiplied by the number of selected tests.
With no snapshot, selection uses counts. Authorization runs both modes over
the same contract suite and is excluded.

* Parallel uses three shards with three xdist workers each. For each file in
  descending duration order, try each shard and choose the earliest projected
  finish. Model loadfile by scheduling in descending test-count order on the
  next available worker. This approximates prefetch, fixture and runner costs.
* Serial and data_plane use two sequential shards each. Assign the largest
  remaining file to the lightest shard. Serial starts with count balancing
  because historical replay showed less than 15 seconds of potential savings.
* Keep SHARD_COUNTS and the worker count in select_test_shard.py in sync with
  the CI matrix. Initial parallel estimates use per-worker log intervals from
  the listed runs. The Docker snapshot uses sequential log intervals.

## Refreshing estimates

On pushes, CI reduces pytest xunit1 reports to file counts and total test
seconds, including setup and teardown. Only the small JSON summaries are
uploaded for timing analysis. Artifacts expire after 30 days. For a preview
from a checkout with Python 3.10+ and authenticated gh, run:

    python scripts/update_shard_weights.py --runs 20 --dry-run

Omit --dry-run to write qualifying snapshots. GITHUB_REPOSITORY defaults to
ministackorg/ministack. Use --branch to select the default branch if different
from main. Historical runs without these artifacts are ignored.

The maintenance workflow evaluates every other Monday at 06:17 UTC or on
manual dispatch from the default branch. For each lane it needs at least 10
complete samples among the last 20 successful default-branch pushes. Missing
or expired shards exclude that run from the affected lane. Timing summary
and upload failures do not fail the test job.
Malformed or overlapping records abort the update. A file needs at least 10
observations before its duration contributes to either a per-file median
or the fallback rate. Until then its selected count determines its weight.
Both assignments use counts from the newest complete sample and are scored
against the same refreshed medians.

A change requires a current spread above 10% (range divided by slowest
shard), at least 5% improvement and at least 15 seconds saved on the slowest
shard. These are estimates. Check actual job durations and coverage in CI.

Qualifying profiles share one review PR on ci/automated-shard-weights. No
changes means no PR. The repository must allow GitHub Actions to create pull
requests. GitHub may suppress or require approval for CI on token-created
PRs. Check required runs before merging. The workflow never merges changes.
