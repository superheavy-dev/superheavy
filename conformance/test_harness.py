import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from harness import endpoint, results


class EndpointTest(unittest.TestCase):
    def test_direct_is_the_account_host_over_https(self):
        e = endpoint.parse("direct", "MyOrg-Acct1", None)
        self.assertEqual((e.protocol, e.host, e.port, e.direct, e.label), ("https", "myorg-acct1.snowflakecomputing.com", 443, True, "direct"))

    def test_front_door_url_keeps_scheme_host_port_and_ca(self):
        e = endpoint.parse("https://localhost:8443", "a-b", "/tmp/ca.pem")
        self.assertEqual((e.protocol, e.host, e.port, e.ca_file, e.direct), ("https", "localhost", 8443, "/tmp/ca.pem", False))
        self.assertEqual(e.label, "https://localhost:8443")

    def test_default_ports(self):
        self.assertEqual(endpoint.parse("http://frontdoor", "a-b", None).port, 80)
        self.assertEqual(endpoint.parse("https://frontdoor", "a-b", None).port, 443)

    def test_rejects_paths_unknown_schemes_and_ca_for_direct(self):
        for spec in ("ftp://x", "https://x/path", "https://x?q=1", "frontdoor:443"):
            with self.assertRaises(ValueError, msg=spec):
                endpoint.parse(spec, "a-b", None)
        with self.assertRaises(ValueError):
            endpoint.parse("direct", "a-b", "/tmp/ca.pem")

    def test_loopback_hosts_map_to_the_docker_host(self):
        self.assertEqual(endpoint.container_host(endpoint.parse("https://127.0.0.1:8443", "a-b", None)), "host.docker.internal")
        self.assertEqual(endpoint.container_host(endpoint.parse("https://sh.example.com", "a-b", None)), "sh.example.com")


class ResultsTest(unittest.TestCase):
    def test_junit_outcomes_and_repeated_cases_keep_the_worst(self):
        xml = """<testsuites><testsuite>
<testcase classname="A" name="ok"/>
<testcase classname="A" name="bad"><failure/></testcase>
<testcase classname="A" name="broken"><error/></testcase>
<testcase classname="A" name="skip"><skipped/></testcase>
<testcase classname="A" name="flaky"/>
<testcase classname="A" name="flaky"><failure/></testcase>
</testsuite></testsuites>"""
        with tempfile.NamedTemporaryFile("w", suffix=".xml") as f:
            f.write(xml)
            f.flush()
            tests = results.from_junit([f.name])
        self.assertEqual(tests, {"A::ok": "passed", "A::bad": "failed", "A::broken": "error", "A::skip": "skipped", "A::flaky": "failed"})
        self.assertEqual(results.counts(tests), {"passed": 1, "failed": 2, "error": 1, "skipped": 1})

    def test_compare_flags_only_baseline_passes_that_stop_passing(self):
        baseline = {"tests": {"a": "passed", "b": "failed", "c": "passed", "d": "skipped"}}
        run = {"tests": {"a": "failed", "b": "passed", "d": "skipped", "e": "passed"}}
        self.assertEqual(results.compare(baseline, run), {"regressed": ["a", "c"], "fixed": ["b"], "new": ["e"], "missing": ["c"]})


if __name__ == "__main__":
    unittest.main()
