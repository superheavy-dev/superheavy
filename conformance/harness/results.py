"""Per-test outcomes: read from JUnit XML, written as a summary, compared with a baseline."""

import collections
import json
import pathlib
import xml.etree.ElementTree as ET

OUTCOMES = ("passed", "failed", "error", "skipped")
KNOWN_DIFFERENCES = pathlib.Path(__file__).resolve().parent.parent / "known-differences.json"


def from_junit(paths) -> dict[str, str]:
    outcomes: dict[str, str] = {}
    for path in paths:
        for case in ET.parse(path).getroot().iter("testcase"):
            name = case.get("name", "")
            classname = case.get("classname", "")
            test_id = f"{classname}::{name}" if classname else name
            if case.find("failure") is not None:
                outcome = "failed"
            elif case.find("error") is not None:
                outcome = "error"
            elif case.find("skipped") is not None:
                outcome = "skipped"
            else:
                outcome = "passed"
            outcomes[test_id] = worse(outcomes.get(test_id), outcome)
    return outcomes


def worse(previous: str | None, outcome: str) -> str:
    if previous is None:
        return outcome
    return min(previous, outcome, key=lambda o: ("error", "failed", "passed", "skipped").index(o))


def counts(tests: dict[str, str]) -> dict[str, int]:
    tally = collections.Counter(tests.values())
    return {outcome: tally.get(outcome, 0) for outcome in OUTCOMES}


def write_summary(path: pathlib.Path, summary: dict) -> None:
    summary = dict(summary, counts=counts(summary["tests"]))
    summary["tests"] = dict(sorted(summary["tests"].items()))
    path.write_text(json.dumps(summary, indent=2) + "\n")


def known_differences(run: dict) -> dict[str, str]:
    """Test ids, with reasons, that fail only because the front door's certificate comes from a private CA."""
    if run["endpoint"] == "direct" or not run.get("ca_file"):
        return {}
    return json.loads(KNOWN_DIFFERENCES.read_text()).get(run["suite"], {})


def compare(baseline: dict, run: dict, known: dict[str, str] | None = None) -> dict:
    base, now = baseline["tests"], run["tests"]
    known = known or {}
    regressed = sorted(t for t, o in base.items() if o == "passed" and now.get(t, "missing") != "passed")
    return {
        "regressed": [t for t in regressed if t not in known],
        "known": {t: known[t] for t in regressed if t in known},
        "stale": {t: reason for t, reason in sorted(known.items()) if t not in regressed},
        "fixed": sorted(t for t, o in now.items() if o == "passed" and base.get(t) not in (None, "passed")),
        "new": sorted(t for t in now if t not in base),
        "missing": sorted(t for t in base if t not in now),
    }
