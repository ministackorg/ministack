# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""The JSON path subset EventBridge and EventBridge Pipes evaluate in target parameters.

A path is ``$`` followed by ``.field`` and ``[index]`` steps, where a field is
letters, digits, ``_``, ``-`` and ``/``, and ``*`` in either step selects every
child. Callers decide how a selected value is rendered into their parameter.
"""

import re

_PATH = re.compile(r"\$(?:\.[A-Za-z0-9_/*-]+|\[(?:[0-9]+|\*)\])*")
_STEP = re.compile(r"\.([A-Za-z0-9_/*-]+)|\[([0-9]+|\*)\]")

NO_MATCH = object()


def is_json_path(value) -> bool:
    """Whether the whole of ``value`` is a path; a path inside a longer string is a literal."""
    return isinstance(value, str) and _PATH.fullmatch(value) is not None


def select_json_path(path: str, document):
    """The value at ``path``: a list of every match once a step is ``*``, or ``NO_MATCH``."""
    nodes = [document]
    multiple = False
    for field, index in _STEP.findall(path):
        wildcard = field == "*" or index == "*"
        multiple = multiple or wildcard
        selected = []
        for node in nodes:
            if wildcard:
                if isinstance(node, dict):
                    selected.extend(node.values())
                elif isinstance(node, list):
                    selected.extend(node)
            elif field and isinstance(node, dict) and field in node:
                selected.append(node[field])
            elif index and isinstance(node, list) and int(index) < len(node):
                selected.append(node[int(index)])
        nodes = selected
    if not nodes:
        return NO_MATCH
    return nodes if multiple else nodes[0]
