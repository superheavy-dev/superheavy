"""Per-test outcomes: read from JUnit XML, written as a summary, compared with a baseline."""

import collections
import json
import pathlib
import re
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


def junit_failure_text(paths) -> dict[str, str]:
    texts: dict[str, str] = collections.defaultdict(str)
    for path in paths:
        for case in ET.parse(path).getroot().iter("testcase"):
            name = case.get("name", "")
            classname = case.get("classname", "")
            test_id = f"{classname}::{name}" if classname else name
            for element in case:
                if element.tag in ("failure", "error", "skipped"):
                    texts[test_id] += f"{element.get('message') or ''}\n{element.text or ''}\n"
    return dict(texts)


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


def known_differences(run: dict) -> dict[str, dict]:
    """Test ids that fail only because of the test setup, each with the outcome and failure cause that show it."""
    if run["endpoint"] == "direct" or not run.get("ca_file"):
        return {}
    return json.loads(KNOWN_DIFFERENCES.read_text()).get(run["suite"], {})


def evidence(known: dict[str, dict], tests: dict[str, str], failure_text: dict[str, str]) -> dict[str, str]:
    """For each known difference whose outcome and failure text match its entry, the text that matched its cause."""
    found = {}
    for test, entry in known.items():
        match = re.search(entry["cause"], failure_text.get(test, "")) if tests.get(test) == entry["outcome"] else None
        if match:
            found[test] = match.group(0)
    return found


def explained(entry: dict | None, outcome: str, evidence: str | None) -> bool:
    return bool(entry and outcome == entry["outcome"] and evidence is not None and re.search(entry["cause"], evidence))


def compare(baseline: dict, run: dict, known: dict[str, dict] | None = None) -> dict:
    base, now = baseline["tests"], run["tests"]
    known = known or {}
    found = run.get("evidence", {})
    regressed = sorted(t for t, o in base.items() if o == "passed" and now.get(t, "missing") != "passed")
    setup = [t for t in regressed if explained(known.get(t), now.get(t, "missing"), found.get(t))]
    return {
        "regressed": [t for t in regressed if t not in setup],
        "known": {t: known[t]["reason"] for t in setup},
        "stale": {t: entry["reason"] for t, entry in sorted(known.items()) if t not in regressed},
        "fixed": sorted(t for t, o in now.items() if o == "passed" and base.get(t) not in (None, "passed")),
        "new": sorted(t for t in now if t not in base),
        "missing": sorted(t for t in base if t not in now),
    }
