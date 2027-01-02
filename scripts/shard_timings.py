"""Reduce pytest xunit1 reports to file counts and total test seconds before upload."""

import json
import math
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path


def summarize(path):
    counts, seconds = Counter(), Counter()
    suite = ET.parse(path).getroot().find("testsuite")
    if suite is None or int(suite.attrib["failures"]) or int(suite.attrib["errors"]):
        raise ValueError("expected one successful pytest suite")
    for case in suite.findall("testcase"):
        file = case.attrib["file"]
        duration = float(case.attrib["time"])
        if not math.isfinite(duration) or duration < 0:
            raise ValueError("invalid test duration")
        counts[file] += 1
        seconds[file] += duration
    if not counts or counts.total() != int(suite.attrib["tests"]):
        raise ValueError("incomplete test report")
    return {"counts": counts, "seconds": seconds}


if __name__ == "__main__":
    Path("timings.json").write_text(json.dumps(summarize(sys.argv[1]), sort_keys=True))
