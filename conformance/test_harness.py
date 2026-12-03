import base64
import json
import os
import pathlib
import shutil
import sys
import tempfile
import time
import types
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

    def test_default_port(self):
        self.assertEqual(endpoint.parse("https://frontdoor", "a-b", None).port, 443)

    def test_rejects_plain_http_paths_unknown_schemes_and_ca_for_direct(self):
        for spec in ("http://frontdoor:8080", "ftp://x", "https://x/path", "https://x?q=1", "frontdoor:443"):
            with self.assertRaises(ValueError, msg=spec):
                endpoint.parse(spec, "a-b", None)
        with self.assertRaises(ValueError):
            endpoint.parse("direct", "a-b", "/tmp/ca.pem")

    def test_credentials_in_the_url_are_refused_without_echoing_them(self):
        with self.assertRaises(ValueError) as caught:
            endpoint.parse("https://user:hunter2@frontdoor:8443", "a-b", None)
        self.assertNotIn("hunter2", str(caught.exception))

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


@unittest.skipUnless(shutil.which("go"), "needs the Go toolchain for test2json")
class GoShardTest(unittest.TestCase):
    def test_a_long_key_line_is_redacted_before_test2json_splits_it(self):
        from harness.suites import gosnowflake

        der = os.urandom(1200)
        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            pem = tmp / "key.p8"
            body = base64.b64encode(der).decode()
            pem.write_text("-----BEGIN PRIVATE KEY-----\n" + "\n".join(body[i:i + 64] for i in range(0, len(body), 64)) + "\n-----END PRIVATE KEY-----\n")
            secret = base64.urlsafe_b64encode(der).decode()
            binary = tmp / "fake.test"
            binary.write_text(f"#!/bin/sh\necho '=== RUN   TestKey'\necho 'dsn: privateKey={secret}&role=R'\necho '--- PASS: TestKey (0.00s)'\necho PASS\n")
            binary.chmod(0o755)
            ctx = types.SimpleNamespace(out=tmp)
            outcomes = gosnowflake.execute(ctx, "example.com/pkg", binary, tmp, ["TestKey"], dict(os.environ), "run", gosnowflake.redactor(str(pem)), "1m")
            events = [json.loads(line) for line in (tmp / "run.jsonl").read_text().splitlines()]
            written = "".join(e.get("Output", "") for e in events) + (tmp / "run.log").read_text()
        self.assertEqual(outcomes, {"gosnowflake" + "example.com/pkg".removeprefix(gosnowflake.MODULE) + "::TestKey": "passed"})
        self.assertNotIn(secret[:200], written.replace("\n", ""))
        self.assertIn("<private key>", written)

    def test_a_shard_that_crashes_after_passing_tests_is_not_a_result(self):
        from harness.suites import gosnowflake

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            binary = tmp / "crash.test"
            binary.write_text("#!/bin/sh\necho '=== RUN   TestA'\necho '--- PASS: TestA (0.00s)'\necho '=== RUN   TestB'\necho 'panic: boom'\nexit 2\n")
            binary.chmod(0o755)
            with self.assertRaises(RuntimeError):
                gosnowflake.execute(types.SimpleNamespace(out=tmp), "example.com/pkg", binary, tmp, ["TestA", "TestB"], dict(os.environ), "run", lambda text: text, "1m")

    def run_fake_shard(self, script):
        from harness.suites import gosnowflake

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            binary = tmp / "fake.test"
            binary.write_text("#!/bin/sh\n" + script)
            binary.chmod(0o755)
            return gosnowflake.execute(types.SimpleNamespace(out=tmp), gosnowflake.MODULE, binary, tmp, ["TestT"], dict(os.environ), "run", lambda text: text, "1m")

    def test_subtests_that_differ_only_in_a_timestamp_keep_separate_ids(self):
        outcomes = self.run_fake_shard(
            "echo '=== RUN   TestT'\n"
            "echo '=== RUN   TestT/2026-12-01_05:58:42.1_-0800_PST'\n"
            "echo '=== RUN   TestT/2026-12-02_05:58:42.1_-0800_PST'\n"
            "echo '--- PASS: TestT (0.00s)'\n"
            "echo '    --- PASS: TestT/2026-12-01_05:58:42.1_-0800_PST (0.00s)'\n"
            "echo '    --- PASS: TestT/2026-12-02_05:58:42.1_-0800_PST (0.00s)'\n"
            "echo PASS\n"
        )
        self.assertEqual(len(outcomes), 3)

    def test_two_tests_reporting_one_id_fail_the_run(self):
        with self.assertRaises(RuntimeError):
            self.run_fake_shard(
                "echo '=== RUN   TestT'\necho '--- PASS: TestT (0.00s)'\n"
                "echo '=== RUN   TestT'\necho '--- PASS: TestT (0.00s)'\necho PASS\n"
            )

    def test_a_selected_test_that_never_reports_fails_the_run(self):
        from harness.suites import gosnowflake

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            binary = tmp / "partial.test"
            binary.write_text("#!/bin/sh\necho '=== RUN   TestA'\necho '--- PASS: TestA (0.00s)'\necho PASS\n")
            binary.chmod(0o755)
            with self.assertRaises(RuntimeError):
                gosnowflake.execute(types.SimpleNamespace(out=tmp), gosnowflake.MODULE, binary, tmp, ["TestA", "TestB"], dict(os.environ), "run", lambda text: text, "1m")


class JdbcCleanupTest(unittest.TestCase):
    def test_a_worker_left_by_an_exited_launcher_is_killed_before_returning(self):
        from harness.suites import jdbc

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            source = tmp / "source"
            source.mkdir()
            pidfile = tmp / "worker.pid"
            (source / "mvnw").write_text(f"#!/bin/sh\nsleep 300 &\necho $! > {pidfile}\nexit 2\n")
            (source / "mvnw").chmod(0o755)
            out = tmp / "out"
            out.mkdir()
            with self.assertRaises(RuntimeError):
                jdbc.run_jobs(types.SimpleNamespace(out=out), source, dict(os.environ), {"Core": "CoreTestSuite"}, {"Core": "S"}, 30)
            worker = int(pidfile.read_text())
            deadline = time.monotonic() + 5
            while (alive := running(worker)) and time.monotonic() < deadline:
                time.sleep(0.05)
            if alive:
                os.kill(worker, 9)
        self.assertFalse(alive)


def running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    stat = pathlib.Path(f"/proc/{pid}/stat")
    if not pathlib.Path("/proc").is_dir():
        return True
    try:
        return stat.read_text().rpartition(")")[2].split()[0] != "Z"
    except OSError:
        return False


if __name__ == "__main__":
    unittest.main()
