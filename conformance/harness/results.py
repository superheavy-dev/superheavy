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


def junit_failures(paths) -> dict[str, list[str]]:
    """Each test's failures, one text per failure or error element."""
    failures: dict[str, list[str]] = collections.defaultdict(list)
    for path in paths:
        for case in ET.parse(path).getroot().iter("testcase"):
            name = case.get("name", "")
            classname = case.get("classname", "")
            test_id = f"{classname}::{name}" if classname else name
            for element in case:
                if element.tag in ("failure", "error"):
                    failures[test_id].append(f"{element.get('message') or ''}\n{element.text or ''}")
    return dict(failures)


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


def evidence(known: dict[str, dict], tests: dict[str, str], failures: dict[str, list[str]]) -> dict[str, list[str]]:
    """For each known difference with its listed outcome whose every failure matches its cause, the matched texts."""
    found = {}
    for test, entry in known.items():
        reported = failures.get(test, []) if tests.get(test) == entry["outcome"] else []
        matches = [re.search(entry["cause"], text) for text in reported]
        if matches and all(matches):
            found[test] = [match.group(0) for match in matches]
    return found


def explained(entry: dict | None, outcome: str, evidence: list[str] | None) -> bool:
    return bool(entry and outcome == entry["outcome"] and evidence and all(re.search(entry["cause"], text) for text in evidence))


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
