import base64
import contextlib
import io
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from harness import account, endpoint, results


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

    def test_containers_reach_a_loopback_endpoint_under_its_own_name(self):
        def resolve(addresses):
            def getaddrinfo(host, port, *args, **kwargs):
                if host not in addresses:
                    raise socket.gaierror(host)
                return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, 0)) for address in addresses[host]]

            return mock.patch("socket.getaddrinfo", getaddrinfo)

        names = {"a-b.localtest.me": ["127.0.0.1"], "v6.example": ["::1"], "sh.example.com": ["203.0.113.7"], "mixed.example": ["127.0.0.1", "203.0.113.7"]}
        with resolve(names):
            args = {spec: endpoint.docker_args(endpoint.parse(spec, "a-b", None)) for spec in (
                "https://a-b.localtest.me:8443", "https://v6.example", "https://127.0.0.1:8443", "https://localhost:8443",
                "https://sh.example.com", "https://mixed.example", "https://unknown.example",
            )}
            direct = endpoint.docker_args(endpoint.parse("direct", "a-b", None))
        self.assertEqual(args, {
            "https://a-b.localtest.me:8443": ["--add-host", "a-b.localtest.me:host-gateway"],
            "https://v6.example": ["--add-host", "v6.example:host-gateway"],
            "https://127.0.0.1:8443": ["--add-host", "host.docker.internal:host-gateway"],
            "https://localhost:8443": ["--add-host", "host.docker.internal:host-gateway"],
            "https://sh.example.com": [],
            "https://mixed.example": [],
            "https://unknown.example": [],
        })
        self.assertEqual(direct, [])

    def test_docker_keeps_a_loopback_name_and_mounts_the_ca(self):
        from harness.suites import odbc

        e = endpoint.Endpoint("https", "frontdoor.test", 8443, "ca.pem", False)
        with mock.patch.object(endpoint, "resolves_to_loopback", return_value=True):
            options = endpoint.docker_args(e) + odbc.trust_mount(e)
        self.assertEqual(options[:2], ["--add-host", "frontdoor.test:host-gateway"])
        self.assertEqual(options[2:], ["-v", f"{pathlib.Path('ca.pem').resolve()}:{odbc.CA_IN_CONTAINER}:ro"])

    def test_docker_leaves_a_public_name_alone(self):
        from harness.suites import odbc

        e = endpoint.Endpoint("https", "acct.snowflakecomputing.com", 443, None, True)
        with mock.patch.object(endpoint, "resolves_to_loopback", return_value=False):
            self.assertEqual(endpoint.docker_args(e) + odbc.trust_mount(e), [])

    def test_odbc_reaches_loopback_addresses_and_localhost_through_the_docker_host(self):
        from harness.suites import odbc

        acct = account.Account("a-b", "U", "/k.p8", "R", "W", "D")
        for host in ("127.0.0.1", "::1", "localhost"):
            e = endpoint.Endpoint("https", host, 8443, None, False)
            ctx = types.SimpleNamespace(account=acct, endpoint=e)
            self.assertEqual(odbc.connection(ctx, "S")["SERVER"], "host.docker.internal", host)
            self.assertEqual(endpoint.docker_args(e), ["--add-host", "host.docker.internal:host-gateway"], host)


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
        self.assertEqual(results.compare(baseline, run), {"regressed": ["a", "c"], "known": {}, "stale": {}, "fixed": ["b"], "new": ["e"], "missing": ["c"]})

    def test_known_differences_are_reported_apart_and_stale_ones_are_flagged(self):
        baseline = {"tests": {"a": "passed", "b": "passed", "c": "passed"}}
        run = {"tests": {"a": "failed", "b": "failed", "c": "passed"}, "evidence": {"b": ["CRL validation failed"]}}
        known = {
            "b": {"outcome": "failed", "cause": "CRL validation failed", "reason": "no CRL"},
            "c": {"outcome": "failed", "cause": "OCSP", "reason": "no OCSP URL"},
            "gone": {"outcome": "failed", "cause": "x", "reason": "renamed upstream"},
        }
        diff = results.compare(baseline, run, known)
        self.assertEqual(diff["regressed"], ["a"])
        self.assertEqual(diff["known"], {"b": "no CRL"})
        self.assertEqual(diff["stale"], {"c": "no OCSP URL", "gone": "renamed upstream"})

    def test_a_known_difference_needs_its_outcome_and_matching_evidence(self):
        entry = {"outcome": "failed", "cause": r"CRL validation failed: \w+", "reason": "no CRL"}
        baseline = {"tests": {"t": "passed"}}
        cases = {
            "failed with matching evidence": ({"t": "failed"}, {"t": ["CRL validation failed: chain"]}, False),
            "failed with no evidence": ({"t": "failed"}, {}, True),
            "failed with empty evidence": ({"t": "failed"}, {"t": []}, True),
            "failed for another cause": ({"t": "failed"}, {"t": ["Connection refused"]}, True),
            "failed for the cause and another": ({"t": "failed"}, {"t": ["CRL validation failed: chain", "Connection refused"]}, True),
            "error instead of failed": ({"t": "error"}, {"t": ["CRL validation failed: chain"]}, True),
            "skipped": ({"t": "skipped"}, {"t": ["CRL validation failed: chain"]}, True),
            "absent": ({}, {"t": ["CRL validation failed: chain"]}, True),
        }
        for name, (tests, found, regresses) in cases.items():
            with self.subTest(name):
                diff = results.compare(baseline, {"tests": tests, "evidence": found}, {"t": entry})
                self.assertEqual(diff["regressed"] == ["t"], regresses)
                self.assertEqual("t" in diff["known"], not regresses)

    def test_evidence_records_the_matched_causes_only_when_every_failure_matches(self):
        known = {
            "t": {"outcome": "failed", "cause": r"CRL validation failed: \w+", "reason": "no CRL"},
            "u": {"outcome": "error", "cause": "OCSP", "reason": "no OCSP URL"},
            "v": {"outcome": "failed", "cause": "OCSP", "reason": "no OCSP URL"},
            "w": {"outcome": "failed", "cause": "OCSP", "reason": "no OCSP URL"},
        }
        tests = {"t": "failed", "u": "failed", "v": "failed", "w": "failed"}
        failures = {
            "t": ["login to host.example failed. CRL validation failed: chain revoked; key=abc"],
            "u": ["OCSP"], "v": ["timeout"], "w": ["OCSP responder", "assert 1 == 2"],
        }
        self.assertEqual(results.evidence(known, tests, failures), {"t": ["CRL validation failed: chain"]})

    def test_failures_come_from_junit_failure_and_error_elements(self):
        xml = """<testsuite>
<testcase classname="A" name="bad"><failure message="boom">trace</failure></testcase>
<testcase classname="A" name="broken"><error message="io"/></testcase>
<testcase classname="A" name="ok"/>
<testcase classname="A" name="skip"><skipped message="later"/></testcase>
</testsuite>"""
        with tempfile.NamedTemporaryFile("w", suffix=".xml") as f:
            f.write(xml)
            f.flush()
            found = results.junit_failures([f.name])
        self.assertEqual(found, {"A::bad": ["boom\ntrace"], "A::broken": ["io\n"]})

    def test_known_differences_apply_only_through_a_front_door_with_a_ca_file(self):
        entries = json.loads(results.KNOWN_DIFFERENCES.read_text())["jdbc"]
        front_door = {"suite": "jdbc", "endpoint": "https://acct.localtest.me:8443", "ca_file": True}
        self.assertEqual(results.known_differences(front_door), entries)
        self.assertEqual(results.known_differences(dict(front_door, ca_file=False)), {})
        self.assertEqual(results.known_differences(dict(front_door, endpoint="direct")), {})
        self.assertEqual(results.known_differences({"suite": "jdbc", "endpoint": "https://acct.localtest.me:8443"}), {})

    def test_every_known_difference_names_a_suite_an_outcome_a_cause_and_a_reason(self):
        import re

        from harness import cli

        for suite, entries in json.loads(results.KNOWN_DIFFERENCES.read_text()).items():
            self.assertIn(suite, cli.SUITES)
            self.assertTrue(entries, suite)
            self.assertTrue(hasattr(cli.suite_module(suite), "failures"), suite)
            for test, entry in entries.items():
                self.assertEqual(set(entry), {"outcome", "cause", "reason"}, test)
                self.assertIn(entry["outcome"], ("failed", "error"), test)
                self.assertTrue(re.compile(entry["cause"]).pattern.strip(), test)
                self.assertTrue(entry["reason"].strip(), test)

    def test_compare_passes_when_every_regression_is_known(self):
        from harness import cli

        test, entry = next(iter(json.loads(results.KNOWN_DIFFERENCES.read_text())["jdbc"].items()))
        reason = entry["reason"]
        baseline = {"suite": "jdbc", "endpoint": "direct", "tests": {test: "passed", "other": "passed"}}
        run = {
            "suite": "jdbc", "endpoint": "https://acct.localtest.me:8443", "ca_file": True,
            "tests": {test: entry["outcome"], "other": "passed"},
            "evidence": {test: ["Certificate Revocation check failed. Could not retrieve OCSP Response"]},
        }
        with tempfile.TemporaryDirectory() as tmp:
            paths = []
            for name, summary in (("baseline", baseline), ("run", run)):
                path = pathlib.Path(tmp) / f"{name}.json"
                path.write_text(json.dumps(summary))
                paths.append(str(path))
            with contextlib.redirect_stdout(io.StringIO()) as printed:
                self.assertEqual(cli.compare(types.SimpleNamespace(baseline=paths[0], run=paths[1])), 0)
            self.assertEqual(json.loads(printed.getvalue().split("\n}\n")[0] + "\n}")["known"], {test: reason})
            pathlib.Path(paths[1]).write_text(json.dumps(dict(run, ca_file=False)))
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(cli.compare(types.SimpleNamespace(baseline=paths[0], run=paths[1])), 1)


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
            outcomes = gosnowflake.execute(ctx, on_host, "example.com/pkg", binary, tmp, ["TestKey"], {}, "run", account.redactor(str(pem)), "1m")
            events = [json.loads(line) for line in (tmp / "run.jsonl").read_text().splitlines()]
            written = "".join(e.get("Output", "") for e in events) + (tmp / "run.log").read_text()
        self.assertEqual(outcomes, {"gosnowflake" + "example.com/pkg".removeprefix(gosnowflake.MODULE) + "::TestKey": "passed"})
        self.assertNotIn(secret[:200], written.replace("\n", ""))
        self.assertIn("[private key]", written)

    def test_a_shard_that_crashes_after_passing_tests_is_not_a_result(self):
        from harness.suites import gosnowflake

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            binary = tmp / "crash.test"
            binary.write_text("#!/bin/sh\necho '=== RUN   TestA'\necho '--- PASS: TestA (0.00s)'\necho '=== RUN   TestB'\necho 'panic: boom'\nexit 2\n")
            binary.chmod(0o755)
            with self.assertRaises(RuntimeError):
                gosnowflake.execute(types.SimpleNamespace(out=tmp), on_host, "example.com/pkg", binary, tmp, ["TestA", "TestB"], {}, "run", lambda text: text, "1m")

    def test_an_exit_that_disagrees_with_the_raw_results_is_not_a_result(self):
        from harness.suites import gosnowflake

        cases = {
            "exit 1 after every test passed": ("--- PASS: TestA (0.00s)\nPASS", 1),
            "exit 0 after a failure": ("--- FAIL: TestA (0.00s)\nFAIL", 0),
            "a started subtest without a result": ("=== RUN   TestA/sub\n--- PASS: TestA (0.00s)\nPASS", 0),
            "no package result": ("--- PASS: TestA (0.00s)", 0),
        }
        for name, (body, code) in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as tmp:
                tmp = pathlib.Path(tmp)
                binary = tmp / "fake.test"
                binary.write_text(f"#!/bin/sh\necho '=== RUN   TestA'\ncat <<'EOF'\n{body}\nEOF\nexit {code}\n")
                binary.chmod(0o755)
                with self.assertRaises(RuntimeError):
                    gosnowflake.execute(types.SimpleNamespace(out=tmp), on_host, gosnowflake.MODULE, binary, tmp, ["TestA"], {}, "run", lambda text: text, "1m")

    def test_failures_of_a_test_include_its_subtests_reported_lines(self):
        from harness.suites import gosnowflake

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            binary = tmp / "fake.test"
            binary.write_text("#!/bin/sh\necho '=== RUN   TestA'\necho '=== RUN   TestA/sub'\necho '    a_test.go:9: no CRL'\necho '        detail'\necho '--- FAIL: TestA/sub (0.00s)'\necho '--- FAIL: TestA (0.00s)'\necho FAIL\nexit 1\n")
            binary.chmod(0o755)
            gosnowflake.execute(types.SimpleNamespace(out=tmp), on_host, gosnowflake.MODULE, binary, tmp, ["TestA"], {}, "run", lambda text: text, "1m")
            found = gosnowflake.failures(tmp)
        self.assertEqual(found["gosnowflake::TestA"], ["a_test.go:9: no CRL\ndetail"])
        self.assertEqual(found["gosnowflake::TestA/sub"], ["a_test.go:9: no CRL\ndetail"])

    def test_only_the_snowflake_connection_crl_assertion_is_a_known_go_difference(self):
        from harness import cli
        from harness.suites import gosnowflake

        baseline = json.loads((cli.BASELINE_DIR / "gosnowflake.json").read_text())
        ids = [gosnowflake.test_id(gosnowflake.MODULE, t) for t in ("TestCrlE2E", "TestCrlE2E/Successful_flow")]
        for lines, regresses in (((1127,), False), ((1138,), True), ((1127, 1138), True)):
            with self.subTest(lines=lines), tempfile.TemporaryDirectory() as tmp:
                out = pathlib.Path(tmp)
                events = [{"Package": gosnowflake.MODULE, "Action": "output", "Test": "TestCrlE2E", "Output": "=== RUN   TestCrlE2E\n"}]
                events += [
                    {"Package": gosnowflake.MODULE, "Action": "output", "Test": "TestCrlE2E/Successful_flow",
                     "Output": f'    crl_test.go:{line}: [2026-12-03T16:01:55Z] expected "false" to be equal to "true" but was not. \n'}
                    for line in lines
                ]
                (out / "root-0.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
                run = {"suite": "gosnowflake", "endpoint": "https://a.localtest.me:8443", "ca_file": True, "tests": dict(baseline["tests"], **dict.fromkeys(ids, "failed"))}
                known = results.known_differences(run)
                run["evidence"] = results.evidence(known, run["tests"], gosnowflake.failures(out))
                diff = results.compare(baseline, run, known)
            self.assertEqual(diff["regressed"], ids if regresses else [])

    def run_fake_shard(self, script):
        from harness.suites import gosnowflake

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            binary = tmp / "fake.test"
            binary.write_text("#!/bin/sh\n" + script)
            binary.chmod(0o755)
            return gosnowflake.execute(types.SimpleNamespace(out=tmp), on_host, gosnowflake.MODULE, binary, tmp, ["TestT"], {}, "run", lambda text: text, "1m")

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
                gosnowflake.execute(types.SimpleNamespace(out=tmp), on_host, gosnowflake.MODULE, binary, tmp, ["TestA", "TestB"], {}, "run", lambda text: text, "1m")

    def test_every_container_is_removed_before_the_schemas_are_dropped(self):
        from harness.suites import gosnowflake

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            log = tmp / "calls.log"
            bin_dir = tmp / "bin"
            bin_dir.mkdir()
            (bin_dir / "docker").write_text(
                f"#!/bin/sh\necho \"docker $*\" >> {log}\n"
                "case \"$*\" in *-test.list*) echo TestPing; echo TestOther ;; run*) exit 2 ;; esac\n"
            )
            (bin_dir / "docker").chmod(0o755)
            source = tmp / "source"
            source.mkdir()
            key = tmp / "key.p8"
            key.write_text("-----BEGIN PRIVATE KEY-----\n" + base64.b64encode(os.urandom(64)).decode() + "\n-----END PRIVATE KEY-----\n")
            out = tmp / "out"
            out.mkdir()

            class Cursor:
                def execute(self, statement):
                    with open(log, "a") as calls:
                        calls.write(f"sql {statement}\n")

            connection = mock.MagicMock()
            connection.__enter__.return_value.cursor.return_value = Cursor()
            ctx = types.SimpleNamespace(
                endpoint=endpoint.parse("direct", "a-b", None), out=out, cache=tmp, run_id="7",
                account=types.SimpleNamespace(private_key_path=str(key), account="a-b", user="U", role="R", warehouse="W", database="DB"),
            )
            with contextlib.ExitStack() as patches:
                patches.enter_context(mock.patch.dict(os.environ, {"PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"}))
                patches.enter_context(mock.patch.object(gosnowflake, "checkout", return_value=source))
                patches.enter_context(mock.patch.object(gosnowflake, "build", return_value={gosnowflake.MODULE: tmp / "gosnowflake.test"}))
                patches.enter_context(mock.patch.object(gosnowflake.accounts, "connect", return_value=connection))
                with self.assertRaises(RuntimeError):
                    gosnowflake.run(ctx)
            calls = log.read_text().splitlines()
        removal = next(i for i, call in enumerate(calls) if call.startswith("docker rm -f"))
        first_drop = next(i for i, call in enumerate(calls) if call.startswith("sql DROP SCHEMA"))
        started = [call.split("--name ")[1].split()[0] for call in calls if call.startswith("docker run")]
        self.assertEqual(started, ["superheavy-conformance-gosnowflake-7-list-root", "superheavy-conformance-gosnowflake-7-preflight"])
        self.assertEqual(calls[removal].split()[3:], started)
        self.assertLess(removal, first_drop)

    def test_a_closed_run_starts_no_container_and_names_never_repeat(self):
        from harness.suites import gosnowflake

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            ctx = types.SimpleNamespace(
                endpoint=endpoint.parse("direct", "a-b", None), run_id="7", out=tmp,
                account=types.SimpleNamespace(private_key_path=str(tmp / "key.p8")),
            )
            containers = gosnowflake.Containers(ctx, tmp, tmp / "bin")
            containers.command("root-0", tmp / "x.test", tmp, {}, [])
            with self.assertRaises(RuntimeError):
                containers.command("root-0", tmp / "x.test", tmp, {}, [])
            with mock.patch.object(gosnowflake.subprocess, "run") as run:
                containers.close()
            self.assertEqual(run.call_args.args[0], ["docker", "rm", "-f", "superheavy-conformance-gosnowflake-7-root-0"])
            with self.assertRaises(RuntimeError):
                containers.command("root-1", tmp / "x.test", tmp, {}, [])

    def test_the_container_trusts_the_mounted_ca_bundle_and_reads_the_key_read_only(self):
        from harness.suites import gosnowflake

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            (tmp / "pkg").mkdir()
            account = types.SimpleNamespace(private_key_path=str(tmp / "key.p8"), user="U", role="R", warehouse="W", database="D", account="a-b")
            ctx = types.SimpleNamespace(endpoint=endpoint.parse("https://127.0.0.1:8443", "a-b", str(tmp / "bundle.pem")), run_id="7", out=tmp, account=account)
            command = gosnowflake.Containers(ctx, tmp, tmp / "bin").command("root-0", tmp / "bin" / "x.test", tmp / "pkg", gosnowflake.environment(ctx), ["-test.list", ".*"])
            passwd = (tmp / "container-passwd").read_text()
        pairs = list(zip(command, command[1:]))
        self.assertIn(("-v", f"{tmp / 'key.p8'}:{gosnowflake.KEY_IN_CONTAINER}:ro"), pairs)
        self.assertIn(("-v", f"{(tmp / 'bundle.pem').resolve()}:{gosnowflake.CA_FILE_IN_CONTAINER}:ro"), pairs)
        self.assertIn(("-e", f"SSL_CERT_FILE={gosnowflake.CA_FILE_IN_CONTAINER}"), pairs)
        self.assertIn(("-e", f"SNOWFLAKE_TEST_PRIVATE_KEY={gosnowflake.KEY_IN_CONTAINER}"), pairs)
        self.assertIn(("--add-host", "host.docker.internal:host-gateway"), pairs)
        self.assertIn(("-v", f"{tmp}:{gosnowflake.SOURCE_MOUNT}:ro"), pairs)
        self.assertIn(("-v", f"{tmp / 'bin'}:{gosnowflake.BIN_MOUNT}:ro"), pairs)
        self.assertIn(("--user", f"{os.getuid()}:{os.getgid()}"), pairs)
        self.assertIn(("--log-driver", "none"), pairs)
        self.assertIn(("-v", f"{tmp / 'container-passwd'}:/etc/passwd:ro"), pairs)
        self.assertIn(f"conformance:x:{os.getuid()}:{os.getgid()}:", passwd)
        self.assertEqual(command[command.index(gosnowflake.IMAGE):], [
            gosnowflake.IMAGE, "sh", "-c", gosnowflake.COPY_AND_RUN, "sh",
            f"{gosnowflake.SOURCE_IN_CONTAINER}/pkg", f"{gosnowflake.BIN_IN_CONTAINER}/x.test", "-test.list", ".*",
        ])


def on_host(name, binary, directory, variables, args, **popen):
    return subprocess.run([str(binary), *args], **popen)


class DbtTrustTest(unittest.TestCase):
    def test_every_connection_gets_the_ca_file_only_when_one_is_set(self):
        from harness.suites import dbt

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            package = tmp / "snowflake" / "connector"
            package.mkdir(parents=True)
            (tmp / "snowflake" / "__init__.py").write_text("")
            (package / "__init__.py").write_text("def connect(*args, **kwargs):\n    return kwargs\n")
            probe = "import json, snowflake.connector; print(json.dumps([snowflake.connector.connect(account='a'), snowflake.connector.connect(extra_root_store_path='own')]))"

            def connect_kwargs(extra):
                env = {k: v for k, v in os.environ.items() if k != "SUPERHEAVY_CONFORMANCE_CA_FILE"}
                env.update(PYTHONPATH=f"{dbt.SITECUSTOMIZE}{os.pathsep}{tmp}", **extra)
                return json.loads(subprocess.run([sys.executable, "-c", probe], env=env, check=True, capture_output=True, text=True).stdout)

            with_ca = connect_kwargs({"SUPERHEAVY_CONFORMANCE_CA_FILE": "/ca/bundle.pem"})
            without_ca = connect_kwargs({})
        self.assertEqual(with_ca, [{"account": "a", "extra_root_store_path": "/ca/bundle.pem"}, {"extra_root_store_path": "own"}])
        self.assertEqual(without_ca, [{"account": "a"}, {"extra_root_store_path": "own"}])


@unittest.skipUnless(os.path.exists("/opt/homebrew/opt/openjdk@21/bin/keytool"), "needs keytool from JDK 21")
class MetabaseTrustTest(unittest.TestCase):
    def test_the_container_jvm_trusts_the_bundle_through_a_mounted_truststore(self):
        from harness.suites import metabase

        bundle = subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "/dev/null", "-subj", "/CN=Conformance Test CA", "-days", "1"],
            check=True, capture_output=True, text=True,
        ).stdout
        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            (tmp / "bundle.pem").write_text(bundle)
            ctx = types.SimpleNamespace(
                endpoint=endpoint.parse("https://127.0.0.1:8443", "a-b", str(tmp / "bundle.pem")), out=tmp,
                account=types.SimpleNamespace(private_key_path=str(tmp / "key.p8")),
            )
            command = metabase.docker_command(ctx, "mb", 3999)
            store = subprocess.run(
                [metabase.KEYTOOL, "-list", "-keystore", str(tmp / "truststore.p12"), "-storepass", "conformance"],
                check=True, capture_output=True, text=True,
            ).stdout
        pairs = list(zip(command, command[1:]))
        self.assertIn(("-v", f"{tmp / 'truststore.p12'}:{metabase.TRUSTSTORE_IN_CONTAINER}:ro"), pairs)
        options = next(value for flag, value in pairs if flag == "-e" and value.startswith("JAVA_TOOL_OPTIONS="))
        self.assertIn(f"-Djavax.net.ssl.trustStore={metabase.TRUSTSTORE_IN_CONTAINER}", options)
        self.assertNotIn(str(tmp), options)
        self.assertIn(("--add-host", "host.docker.internal:host-gateway"), pairs)
        self.assertIn(("--log-driver", "none"), pairs)
        self.assertNotIn("-d", command)
        self.assertIn("1 entry", store)

    def test_the_log_is_written_with_the_key_removed(self):
        from harness.suites import metabase

        with tempfile.TemporaryDirectory() as tmp:
            log = pathlib.Path(tmp) / "metabase.log"
            metabase.copy_redacted(io.StringIO("start\nkey SECRET in a line\n"), log, lambda text: text.replace("SECRET", "[private key]"))
            self.assertEqual(log.read_text(), "start\nkey [private key] in a line\n")

    def test_a_direct_run_mounts_no_truststore(self):
        from harness.suites import metabase

        with tempfile.TemporaryDirectory() as tmp:
            ctx = types.SimpleNamespace(endpoint=endpoint.parse("direct", "a-b", None), out=pathlib.Path(tmp), account=types.SimpleNamespace(private_key_path="/k.p8"))
            command = metabase.docker_command(ctx, "mb", 3999)
        self.assertFalse([arg for arg in command if "JAVA_TOOL_OPTIONS" in arg or "truststore" in arg or arg == "--add-host"])


TERMINATED_RUN = """
import pathlib, sys, time, types
from unittest import mock
from harness import account, cli
root = pathlib.Path(sys.argv[1])

def run(ctx):
    try:
        print("entered", flush=True)
        time.sleep(60)
    finally:
        (root / "workers-removed").touch()

def suspend(_):
    (root / "suspended").write_text(str((root / "workers-removed").exists()))

with mock.patch.object(account, "from_env", return_value=account.Account("a", "u", "/dev/null", "R", "W", "D")), \\
        mock.patch.object(cli, "suite_module", return_value=types.SimpleNamespace(run=run, VERSION="fixture")), \\
        mock.patch.object(cli, "suspend", side_effect=suspend):
    cli.main(["suite", "dbt", "--out", str(root / "out")])
"""


TERMINATED_METABASE_START = """
import pathlib, sys, time, types
from unittest import mock
from harness import account, cli
from harness.suites import metabase
root = pathlib.Path(sys.argv[1])

class Server:
    stdout = types.SimpleNamespace(close=lambda: None)
    def poll(self): return None
    def terminate(self): pass
    def wait(self, timeout=None): return 0

def starting_log_copier(*args, **kwargs):
    print("launched", flush=True)
    time.sleep(60)

def docker(command, **kwargs):
    if command[:3] == ["docker", "rm", "-f"]:
        (root / "removed").touch()

def suspend(_):
    (root / "suspended").write_text(str((root / "removed").exists()))

with mock.patch.object(account, "from_env", return_value=account.Account("a", "u", "/dev/null", "R", "W", "D")), \\
        mock.patch.object(account, "redactor", return_value=lambda text: text), \\
        mock.patch.object(metabase, "expected_rows", return_value={}), \\
        mock.patch.object(metabase.subprocess, "Popen", return_value=Server()), \\
        mock.patch.object(metabase.subprocess, "run", side_effect=docker), \\
        mock.patch.object(metabase.threading, "Thread", side_effect=starting_log_copier), \\
        mock.patch.object(cli, "suspend", side_effect=suspend):
    cli.main(["suite", "metabase", "--out", str(root / "out")])
"""


TERMINATED_DOTNET_START = """
import contextlib, pathlib, sys, time, types
from unittest import mock
from harness import account, cli
from harness.suites import dotnet
root = pathlib.Path(sys.argv[1])

class Cursor:
    def execute(self, *args):
        return types.SimpleNamespace(fetchone=lambda: ["AWS_US_WEST_2"], fetchall=lambda: [])

@contextlib.contextmanager
def connect(_):
    yield types.SimpleNamespace(cursor=Cursor)

def docker(command, **kwargs):
    if command[:3] == ["docker", "run", "-d"]:
        print("starting", flush=True)
        time.sleep(60)
    if command[:3] == ["docker", "rm", "-f"]:
        (root / "removed").touch()

def suspend(_):
    (root / "suspended").write_text(str((root / "removed").exists()))

with mock.patch.object(account, "from_env", return_value=account.Account("a", "u", "/dev/null", "R", "W", "D")), \\
        mock.patch.object(account, "redactor", return_value=lambda text: text), \\
        mock.patch.object(account, "connect", side_effect=connect), \\
        mock.patch.object(dotnet, "checkout", side_effect=lambda path: path), \\
        mock.patch.object(dotnet.subprocess, "run", side_effect=docker), \\
        mock.patch.object(cli, "suspend", side_effect=suspend):
    cli.main(["suite", "dotnet", "--out", str(root / "out")])
"""


TERMINATED_GO_SHARD_START = """
import contextlib, pathlib, sys, types
from unittest import mock
from harness import account, cli
from harness.suites import gosnowflake
root = pathlib.Path(sys.argv[1])

def record(event):
    with open(root / "events", "a") as events:
        events.write(event + "\\n")

class Cursor:
    def execute(self, statement, *args):
        record("sql " + statement.split()[0])

@contextlib.contextmanager
def connect(_):
    yield types.SimpleNamespace(cursor=Cursor)

with mock.patch.object(account, "from_env", return_value=account.Account("a", "u", "/dev/null", "R", "W", "D")), \\
        mock.patch.object(account, "redactor", return_value=lambda text: text), \\
        mock.patch.object(account, "connect", side_effect=connect), \\
        mock.patch.object(gosnowflake, "checkout", return_value=root / "source"), \\
        mock.patch.object(gosnowflake, "build", return_value={gosnowflake.MODULE: root / "bin" / "gosnowflake.test"}), \\
        mock.patch.object(cli, "suspend", side_effect=lambda _: record("suspend")):
    cli.main(["suite", "gosnowflake", "--out", str(root / "out")])
"""

STARTING_DOCKER = """#!/bin/sh
root="$ROOT"
if [ "$1" = rm ]; then
    shift 2
    echo "rm $*" >> "$root/events"
    for name in "$@"; do rm -f "$root/containers/$name"; done
    exit 0
fi
previous=
for arg in "$@"; do
    [ "$previous" = --name ] && name="$arg"
    previous="$arg"
done
case "$name" in
*-list-root) echo TestPing; echo TestOther; exit 0 ;;
*-preflight) printf '=== RUN   TestPing\\n--- PASS: TestPing (0.00s)\\nPASS\\n'; exit 0 ;;
esac
touch "$root/starting"
sleep 1
echo "create $name" >> "$root/events"
touch "$root/containers/$name"
i=0
while [ -e "$root/containers/$name" ] && [ $i -lt 100 ]; do sleep 0.1; i=$((i + 1)); done
exit 137
"""

FRAMED_PING = """#!/bin/sh
cat > /dev/null
echo '{"Action":"run","Test":"TestPing"}'
echo '{"Action":"pass","Test":"TestPing"}'
echo '{"Action":"pass"}'
"""


class RunnerSignalTest(unittest.TestCase):
    def test_sigterm_while_the_dotnet_container_starts_removes_it_before_suspending(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ, PYTHONPATH=str(pathlib.Path(__file__).resolve().parent), SUPERHEAVY_CONFORMANCE_CACHE=tmp)
            run = subprocess.Popen([sys.executable, "-c", TERMINATED_DOTNET_START, tmp], env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
            self.assertEqual(run.stdout.readline().strip(), "starting")
            run.terminate()
            run.wait(timeout=10)
            run.stdout.close()
            self.assertEqual((pathlib.Path(tmp) / "suspended").read_text(), "True")

    def test_sigterm_while_metabase_starts_removes_its_container_before_suspending(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ, PYTHONPATH=str(pathlib.Path(__file__).resolve().parent), SUPERHEAVY_CONFORMANCE_CACHE=tmp)
            run = subprocess.Popen([sys.executable, "-c", TERMINATED_METABASE_START, tmp], env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
            self.assertEqual(run.stdout.readline().strip(), "launched")
            run.terminate()
            run.wait(timeout=10)
            run.stdout.close()
            self.assertEqual((pathlib.Path(tmp) / "suspended").read_text(), "True")

    def test_sigterm_while_go_shards_start_removes_every_container_before_suspending(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            tools = root / "tools"
            for directory in (tools, root / "containers", root / "source", root / "bin"):
                directory.mkdir()
            for name, text in (("docker", STARTING_DOCKER), ("go", FRAMED_PING)):
                (tools / name).write_text(text)
                (tools / name).chmod(0o755)
            env = dict(
                os.environ, ROOT=tmp, PATH=f"{tools}{os.pathsep}{os.environ['PATH']}",
                PYTHONPATH=str(pathlib.Path(__file__).resolve().parent), SUPERHEAVY_CONFORMANCE_CACHE=tmp,
            )
            run = subprocess.Popen([sys.executable, "-c", TERMINATED_GO_SHARD_START, tmp], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            deadline = time.monotonic() + 30
            while not (root / "starting").exists() and run.poll() is None and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue((root / "starting").exists())
            run.terminate()
            run.wait(timeout=60)
            events = (root / "events").read_text().splitlines()
            left = sorted(path.name for path in (root / "containers").iterdir())
        suspended = events.index("suspend")
        self.assertEqual(events[suspended:], ["suspend"])
        created = [(i, event.split()[1]) for i, event in enumerate(events) if event.startswith("create ")]
        self.assertTrue(created)
        for i, name in created:
            self.assertTrue(any(event.startswith("rm ") and name in event.split()[1:] for event in events[i:suspended]), f"{name} was created after its last removal: {events}")
        self.assertEqual(left, [])

    def test_sigterm_removes_the_workers_and_then_suspends_the_warehouse(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ, PYTHONPATH=str(pathlib.Path(__file__).resolve().parent), SUPERHEAVY_CONFORMANCE_CACHE=tmp)
            run = subprocess.Popen([sys.executable, "-c", TERMINATED_RUN, tmp], env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
            self.assertEqual(run.stdout.readline().strip(), "entered")
            run.terminate()
            run.wait(timeout=10)
            run.stdout.close()
            self.assertEqual((pathlib.Path(tmp) / "suspended").read_text(), "True")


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


NODE_PATH = f"/opt/homebrew/opt/node@22/bin{os.pathsep}{os.environ.get('PATH', '')}"

STUB_MOCHA = """
const fs = require('fs');
const spec = JSON.parse(process.env.STUB_SPEC);
for (const event of spec.events) fs.appendFileSync(process.env.SUPERHEAVY_MOCHA_EVENTS, JSON.stringify(event) + '\\n');
if (spec.pidfile) {
  const child = require('child_process').spawn('sleep', ['300'], { stdio: 'ignore' });
  fs.writeFileSync(spec.pidfile, String(child.pid));
  child.unref();
}
process.exit(spec.code);
"""


def passed(*title_path):
    return {"outcome": "passed", "hook": False, "file": "test/integration/testX.js", "titlePath": list(title_path)}


@unittest.skipUnless(shutil.which("node", path=NODE_PATH), "needs Node.js")
class NodejsRunTest(unittest.TestCase):
    TESTS = {"testX.js::S > a": ["S", "a"], "testX.js::S > b": ["S", "b"]}

    def run_stub(self, events, code, tests=TESTS, pidfile=None):
        from harness.suites import nodejs

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            mocha = tmp / "source" / nodejs.MOCHA
            mocha.parent.mkdir(parents=True)
            mocha.write_text(STUB_MOCHA)
            out = tmp / "out"
            out.mkdir()
            env = dict(os.environ, PATH=NODE_PATH, STUB_SPEC=json.dumps({"events": events, "code": code, "pidfile": pidfile and str(pidfile)}))
            return nodejs.run_files(types.SimpleNamespace(out=out), tmp / "source", env, {"testX.js": tests}, {"testX.js": "S"}, lambda text: text, 30, "tests")

    def test_ordinary_failures_are_results(self):
        failed = dict(passed("S", "b"), outcome="failed")
        outcomes = self.run_stub([passed("S", "a"), failed, {"end": True, "failures": 1}], 1)
        self.assertEqual(outcomes, {"testX.js::S > a": "passed", "testX.js::S > b": "failed"})

    def test_a_runner_exit_that_does_not_match_its_failures_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.run_stub([passed("S", "a"), passed("S", "b"), {"end": True, "failures": 0}], 3)

    def test_a_runner_that_never_ends_its_run_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.run_stub([passed("S", "a"), passed("S", "b")], 0)

    def test_a_selected_test_that_never_reports_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.run_stub([passed("S", "a"), {"end": True, "failures": 0}], 0)

    def test_a_result_for_a_test_that_was_not_selected_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.run_stub([passed("S", "a"), passed("S", "b"), passed("S", "c"), {"end": True, "failures": 0}], 0)

    def test_tests_under_a_failed_hook_are_errors(self):
        hook = {"outcome": "failed", "hook": True, "phase": "beforeAll", "file": "test/integration/testX.js", "titlePath": ["S"]}
        outcomes = self.run_stub([hook, hook, {"end": True, "failures": 2}], 2)
        self.assertEqual(outcomes, {"testX.js::S > a": "error", "testX.js::S > b": "error"})

    def test_a_hook_that_fails_after_every_test_reported_fails_the_run(self):
        hook = {"outcome": "failed", "hook": True, "phase": "afterAll", "file": "test/integration/testX.js", "titlePath": ["S"]}
        with self.assertRaises(RuntimeError):
            self.run_stub([passed("S", "a"), passed("S", "b"), hook, {"end": True, "failures": 1}], 1)

    def test_a_teardown_failure_beside_known_setup_errors_fails_the_run(self):
        setup = {"outcome": "failed", "hook": True, "phase": "beforeEach", "file": "test/integration/testX.js", "titlePath": ["S"]}
        teardown = {"outcome": "failed", "hook": True, "phase": "afterAll", "file": "test/integration/testX.js", "titlePath": ["S"]}
        with self.assertRaises(RuntimeError):
            self.run_stub([setup, teardown, {"end": True, "failures": 2}], 2)

    def test_each_teardown_phase_and_an_unknown_phase_fail_the_run(self):
        for phase in ("afterEach", "afterAll", None):
            hook = {"outcome": "failed", "hook": True, "phase": phase, "file": "test/integration/testX.js", "titlePath": ["S"]}
            with self.subTest(phase), self.assertRaises(RuntimeError):
                self.run_stub([hook, {"end": True, "failures": 1}], 1)

    def test_a_child_left_by_an_exited_runner_is_killed_before_returning(self):
        with tempfile.TemporaryDirectory() as scratch:
            pidfile = pathlib.Path(scratch) / "child.pid"
            with self.assertRaises(RuntimeError):
                self.run_stub([{"end": True, "failures": 0}], 2, pidfile=pidfile)
            child = int(pidfile.read_text())
            deadline = time.monotonic() + 5
            while (alive := running(child)) and time.monotonic() < deadline:
                time.sleep(0.05)
            if alive:
                os.kill(child, 9)
        self.assertFalse(alive)


CONFORMANCE_MOCHA = pathlib.Path(__file__).resolve().parent / "mocha" / "node_modules"

SETUP_ERROR_SUITE = """
describe("S", () => {
  beforeEach(() => { throw new Error("known setup error"); });
  it("a", () => {});
  it("b", () => {});
});
"""

SETUP_AND_TEARDOWN_ERROR_SUITE = """
describe("S", () => {
  beforeEach(() => { throw new Error("known setup error"); });
  it("a", () => {});
  it("b", () => {});
  after(() => { throw new Error("teardown failed"); });
});
"""


@unittest.skipUnless(os.environ.get("CI") or (CONFORMANCE_MOCHA / "mocha").is_dir(), "needs Mocha: npm ci --prefix conformance/mocha")
class NodejsReporterTest(unittest.TestCase):
    def run_mocha(self, suite):
        from harness.suites import nodejs

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            source = tmp / "source"
            (source / nodejs.TEST_DIR).mkdir(parents=True)
            (source / "node_modules").symlink_to(CONFORMANCE_MOCHA)
            (source / nodejs.TEST_DIR / "testX.js").write_text(suite)
            out = tmp / "out"
            out.mkdir()
            tests = {"testX.js::S > a": ["S", "a"], "testX.js::S > b": ["S", "b"]}
            env = dict(os.environ, PATH=NODE_PATH)
            return nodejs.run_files(types.SimpleNamespace(out=out), source, env, {"testX.js": tests}, {"testX.js": "S"}, lambda text: text, 60, "tests")

    def test_tests_cut_short_by_a_failed_setup_hook_are_errors(self):
        self.assertEqual(self.run_mocha(SETUP_ERROR_SUITE), {"testX.js::S > a": "error", "testX.js::S > b": "error"})

    def test_a_failed_teardown_hook_beside_a_setup_error_fails_the_run(self):
        with self.assertRaisesRegex(RuntimeError, "teardown hook failed"):
            self.run_mocha(SETUP_AND_TEARDOWN_ERROR_SUITE)


class NodejsSelectionTest(unittest.TestCase):
    def test_two_tests_with_one_id_fail_the_run(self):
        from harness.suites import nodejs

        with mock.patch.dict(nodejs.EXCLUDED, clear=True):
            with self.assertRaises(RuntimeError):
                nodejs.select({"testX.js": [("testX.js::S > a", ["S", "a"]), ("testX.js::S > a", ["S", "a"])]})

    def test_excluded_files_suites_and_tests_are_not_selected(self):
        from harness.suites import nodejs

        exclusions = {"testA.js": "x", "testB.js::S": "x", "testB.js::T > t": "x"}
        listed = {
            "testA.js": [("testA.js::a", ["a"])],
            "testB.js": [("testB.js::S > s", ["S", "s"]), ("testB.js::SS > s", ["SS", "s"]), ("testB.js::T > t", ["T", "t"]), ("testB.js::T > tt", ["T", "tt"])],
        }
        with mock.patch.dict(nodejs.EXCLUDED, exclusions, clear=True):
            self.assertEqual(nodejs.select(listed), {"testB.js": {"testB.js::SS > s": ["SS", "s"], "testB.js::T > tt": ["T", "tt"]}})
            with self.assertRaises(RuntimeError):
                nodejs.select({"testB.js": listed["testB.js"]})


class RedactorTest(unittest.TestCase):
    def test_pem_lines_der_encodings_and_login_tokens_are_removed(self):
        der = os.urandom(1200)
        body = base64.b64encode(der).decode()
        lines = [body[i : i + 64] for i in range(0, len(body), 64)]
        with tempfile.TemporaryDirectory() as tmp:
            pem = pathlib.Path(tmp) / "key.p8"
            pem.write_text("-----BEGIN PRIVATE KEY-----\n" + "\n".join(lines) + "\n-----END PRIVATE KEY-----\n")
            redact = account.redactor(str(pem))
        token = "eyJhbGciOiJSUzI1NiJ9.eyJpc3MiOiJBLlUifQ.c2lnbmF0dXJl"
        text = redact(f"key: {lines[3]}\nder: {base64.urlsafe_b64encode(der).decode()}\ntoken={token}&x=1")
        self.assertNotIn(lines[3], text)
        self.assertNotIn(base64.urlsafe_b64encode(der).decode()[:100], text)
        self.assertNotIn(token, text)
        self.assertIn("token=[key-pair token]&x=1", text)

TRX_HEAD = '<TestRun xmlns="http://microsoft.com/schemas/VisualStudio/TeamTest/2010"><Results>'


def trx(*cases, errors=None) -> str:
    results = "".join(f'<UnitTestResult testName="N.C.{name}" outcome="{outcome}" testId="{i}"/>' for i, (_, name, outcome) in enumerate(cases))
    definitions = "".join(f'<UnitTest id="{i}"><TestMethod className="N.C" name="{method}"/></UnitTest>' for i, (method, _, _) in enumerate(cases))
    summary = "" if errors is None else f'<ResultSummary outcome="Failed"><Counters total="{len(cases)}" error="{errors}"/></ResultSummary>'
    return TRX_HEAD + results + "</Results><TestDefinitions>" + definitions + "</TestDefinitions>" + summary + "</TestRun>"


class DotnetRunnerTest(unittest.TestCase):
    def execute(self, script, document, expected, timeout=30, redact=lambda text: text):
        from harness.suites import dotnet

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            (tmp / "results.trx").write_text(document)
            outcomes = dotnet.execute(tmp, "tests", ["sh", "-c", script], ["cat", str(tmp / "results.trx")], expected, redact, timeout)
            return outcomes, (tmp / "tests.log").read_text() + (tmp / "tests.trx").read_text()

    def test_failed_tests_are_results_and_theory_rows_keep_their_arguments(self):
        document = trx(("A", "A(x: 1)", "Passed"), ("A", "A(x: 2)", "Failed"), ("B", "custom name", "NotExecuted"))
        outcomes, _ = self.execute("exit 1", document, {"N.C.A", "N.C.B"})
        self.assertEqual(outcomes, {"N.C::A(x: 1)": "passed", "N.C::A(x: 2)": "failed", "N.C::custom name": "skipped"})

    def test_a_runner_exit_other_than_test_failures_fails_the_run(self):
        for code in (2, 255):
            with self.assertRaises(RuntimeError, msg=code):
                self.execute(f"exit {code}", trx(("A", "A", "Passed")), {"N.C.A"})

    def test_a_selected_test_that_never_reports_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.execute("exit 0", trx(("A", "A", "Passed")), {"N.C.A", "N.C.B"})

    def test_a_fixture_error_outside_any_test_fails_the_run(self):
        for name, code, errors in (("exit 1 with an error count", 1, 1), ("exit 1 without one", 1, 0), ("exit 0 with an error count", 0, 1)):
            with self.subTest(name), self.assertRaises(RuntimeError):
                self.execute(f"exit {code}", trx(("A", "A", "Passed"), errors=errors), {"N.C.A"})

    def test_a_cleanup_error_beside_a_failed_test_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.execute("exit 1", trx(("A", "A", "Passed"), ("B", "B", "Failed"), errors=1), {"N.C.A", "N.C.B"})

    def test_failed_tests_without_a_cleanup_error_are_results(self):
        outcomes, _ = self.execute("exit 1", trx(("A", "A", "Passed"), ("B", "B", "Failed"), errors=0), {"N.C.A", "N.C.B"})
        self.assertEqual(outcomes, {"N.C::A": "passed", "N.C::B": "failed"})

    def test_two_results_with_one_id_fail_the_run(self):
        with self.assertRaises(RuntimeError):
            self.execute("exit 0", trx(("A", "A", "Passed"), ("A", "A", "Failed")), {"N.C.A"})

    def test_a_runner_past_its_deadline_is_killed_and_fails_the_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            pidfile = pathlib.Path(tmp) / "worker.pid"
            started = time.monotonic()
            with self.assertRaises(RuntimeError):
                self.execute(f"sleep 300 & echo $! > {pidfile}; wait", trx(("A", "A", "Passed")), {"N.C.A"}, timeout=1)
            self.assertLess(time.monotonic() - started, 30)
            worker = int(pidfile.read_text())
            deadline = time.monotonic() + 5
            while (alive := running(worker)) and time.monotonic() < deadline:
                time.sleep(0.05)
            if alive:
                os.kill(worker, 9)
        self.assertFalse(alive)

    def test_the_private_key_is_redacted_from_the_log_and_the_results(self):
        der = os.urandom(1200)
        body = base64.b64encode(der).decode()
        lines = [body[i:i + 64] for i in range(0, len(body), 64)]
        with tempfile.TemporaryDirectory() as tmp:
            pem = pathlib.Path(tmp) / "key.p8"
            pem.write_text("-----BEGIN PRIVATE KEY-----\n" + "\n".join(lines) + "\n-----END PRIVATE KEY-----\n")
            redact = account.redactor(str(pem))
        document = trx(("A", "A", "Passed")).replace("</Results>", f"<Output>{lines[3]}</Output></Results>")
        _, written = self.execute(f"echo {body}; echo {lines[5]}; exit 0", document, {"N.C.A"}, redact=redact)
        for secret in (body[:200], lines[3], lines[5]):
            self.assertNotIn(secret, written)
        self.assertIn("[private key]", written)

class OdbcProbeTest(unittest.TestCase):
    def execute(self, script, ids=("a", "b"), timeout=30, key_text=None):
        from harness.suites import odbc

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            key = tmp / "key.p8"
            key.write_text(key_text or "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\n-----END PRIVATE KEY-----\n")
            runner = tmp / "runner.sh"
            runner.write_text("#!/bin/sh\ncd \"$1\"\n" + script)
            runner.chmod(0o755)
            log = tmp / "probe.log"
            try:
                return odbc.execute([str(runner), str(tmp)], tmp, list(ids), timeout, account.redactor(str(key)), log)
            finally:
                self.log = log.read_text() if log.exists() else ""

    def observed(self, ids):
        return "echo '" + json.dumps({"driver": {}, "results": {i: {"rows": []} for i in ids}}) + "' > observed.json\n"

    def test_a_complete_run_returns_every_result(self):
        self.assertEqual(set(self.execute(self.observed(["a", "b"]))["results"]), {"a", "b"})

    def test_a_runner_that_exits_with_an_infrastructure_code_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.execute(self.observed(["a", "b"]) + "exit 2\n")

    def test_a_runner_that_cannot_connect_fails_the_run(self):
        with self.assertRaises(ConnectionError):
            self.execute("echo 'connect failed: 08001' >&2\nexit 3\n")

    def test_a_selected_test_that_never_reports_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.execute(self.observed(["a"]))

    def test_a_result_reported_twice_fails_the_run(self):
        script = "echo '{\"driver\": {}, \"results\": {\"a\": {}, \"a\": {}, \"b\": {}}}' > observed.json\n"
        with self.assertRaises(RuntimeError):
            self.execute(script)

    def test_two_checks_with_one_id_fail_before_running(self):
        with self.assertRaises(RuntimeError):
            self.execute(self.observed(["a"]), ids=("a", "a"))

    def test_a_hung_runner_and_its_children_are_killed_at_the_deadline(self):
        with tempfile.TemporaryDirectory() as keep:
            pidfile = pathlib.Path(keep) / "child.pid"
            started = time.monotonic()
            with self.assertRaises(RuntimeError):
                self.execute(f"sleep 60 &\necho $! > {pidfile}\nwait\n", timeout=1)
            child = int(pidfile.read_text())
        self.assertLess(time.monotonic() - started, 30)
        deadline = time.monotonic() + 5
        while (alive := running(child)) and time.monotonic() < deadline:
            time.sleep(0.05)
        if alive:
            os.kill(child, 9)
        self.assertFalse(alive)

    def test_the_private_key_never_reaches_the_log(self):
        body = base64.b64encode(os.urandom(600)).decode()
        lines = [body[i:i + 64] for i in range(0, len(body), 64)]
        key = "-----BEGIN PRIVATE KEY-----\n" + "\n".join(lines) + "\n-----END PRIVATE KEY-----\n"
        self.execute(f"echo 'key {body}'\necho '{lines[3]}'\n" + self.observed(["a", "b"]), key_text=key)
        self.assertNotIn(lines[3], self.log)
        self.assertNotIn(body[:100], self.log)
        self.assertIn("[private key]", self.log)

    def test_the_image_build_verifies_the_package_with_the_pinned_signing_key(self):
        from harness.suites import odbc

        with tempfile.TemporaryDirectory() as tmp:
            package = pathlib.Path(tmp) / "snowflake-odbc.deb"
            package.write_bytes(b"deb")
            with mock.patch.object(odbc.subprocess, "run", return_value=types.SimpleNamespace(returncode=0)) as build:
                odbc.build_image(package, pathlib.Path(tmp) / "build.log")
            copied = (pathlib.Path(tmp) / odbc.SIGNING_KEY.name).read_text()
        command = build.call_args.args[0]
        self.assertEqual(copied, odbc.SIGNING_KEY.read_text())
        self.assertIn(f"SIGNING_KEY_FINGERPRINT={odbc.SIGNING_KEY_FINGERPRINT}", command)
        self.assertIn(f"DRIVER_PACKAGE={package.name}", command)
        dockerfile = (odbc.PROBE_DIR / "Dockerfile").read_text()
        self.assertIn("VALIDSIG .* ${SIGNING_KEY_FINGERPRINT}", dockerfile)
        self.assertIn("COPY --from=verify", dockerfile)
        self.assertTrue(odbc.DRIVER_URL.endswith(".deb"))

    def test_the_private_key_never_reaches_the_observations_and_the_raw_file_is_removed(self):
        from harness.suites import odbc

        body = base64.b64encode(os.urandom(600)).decode()
        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            key = tmp / "key.p8"
            key.write_text(f"-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----\n")
            observed = {"driver": {}, "results": {"a": {"error": f"bad key {body}"}, "b": {"rows": [[body]]}}}
            runner = tmp / "runner.sh"
            runner.write_text(f"#!/bin/sh\ncat > {tmp / 'observed.json'} <<'EOF'\n{json.dumps(observed)}\nEOF\n")
            runner.chmod(0o755)
            report = odbc.execute([str(runner)], tmp, ["a", "b"], 30, account.redactor(str(key)), tmp / "probe.log")
            left = list(tmp.iterdir())
        self.assertNotIn(body, json.dumps(report))
        self.assertIn("[private key]", report["results"]["a"]["error"])
        self.assertNotIn(tmp / "observed.json", left)


class PythonConnector4RunnerTest(unittest.TestCase):
    SELECTED = ("test/integ/test_a.py::test_one", "test/integ/test_a.py::TestK::test_two[x::y]")
    PASSING_JUNIT = (
        '<testsuites><testsuite><testcase classname="test.integ.test_a" name="test_one"/>'
        '<testcase classname="test.integ.test_a.TestK" name="test_two[x::y]"><failure/></testcase></testsuite></testsuites>'
    )

    def run_stub(self, selected, junit, exit_code, extra="", report=True):
        from harness.suites import python_connector_4

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            out, scratch = tmp / "out", tmp / "scratch"
            out.mkdir()
            scratch.mkdir()
            stub = tmp / "pytest_stub.py"
            listing = "".join(test + "\n" for test in selected)
            stub.write_text(
                "import os, sys\n"
                "path = [a.split('=', 1)[1] for a in sys.argv if a.startswith('--junitxml=')][0]\n"
                f"open(os.environ['SUPERHEAVY_CONFORMANCE_SELECTED'], 'w').write({listing!r})\n"
                f"{extra}\n"
                + (f"open(path, 'w').write({junit!r})\n" if report else "")
                + f"sys.exit({exit_code})\n"
            )
            return python_connector_4.execute([sys.executable, str(stub)], tmp, dict(os.environ), out, scratch, lambda text: text, 30)

    def test_ordinary_failures_are_results(self):
        outcomes = self.run_stub(self.SELECTED, self.PASSING_JUNIT, 1)
        self.assertEqual(outcomes, {"test.integ.test_a::test_one": "passed", "test.integ.test_a.TestK::test_two[x::y]": "failed"})

    def test_an_infrastructure_exit_code_fails_the_run(self):
        for code in (2, 3, 4, 5):
            with self.assertRaises(RuntimeError, msg=code):
                self.run_stub(self.SELECTED, self.PASSING_JUNIT, code)

    def test_a_selected_test_that_never_reports_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.run_stub((*self.SELECTED, "test/integ/test_b.py::test_three"), self.PASSING_JUNIT, 1)

    def test_two_results_for_one_id_fail_the_run(self):
        doubled = self.PASSING_JUNIT.replace("</testsuite>", '<testcase classname="test.integ.test_a" name="test_one"/></testsuite>')
        with self.assertRaises(RuntimeError):
            self.run_stub(self.SELECTED, doubled, 0)

    def test_a_crashed_worker_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.run_stub(self.SELECTED, self.PASSING_JUNIT, 1, "print(\"worker 'gw3' crashed while running 'test/integ/test_a.py::test_one'\")")

    def test_a_runner_killed_before_its_report_fails_the_run_without_hanging(self):
        with self.assertRaises(RuntimeError):
            self.run_stub(self.SELECTED, self.PASSING_JUNIT, 0, "os.kill(os.getpid(), 9)")

    def test_a_runner_that_writes_no_report_fails_the_run(self):
        with self.assertRaises(RuntimeError):
            self.run_stub(self.SELECTED, self.PASSING_JUNIT, 1, report=False)

    def test_a_runner_past_the_deadline_is_killed_with_its_children(self):
        from harness.suites import python_connector_4

        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            out, scratch = tmp / "out", tmp / "scratch"
            out.mkdir()
            scratch.mkdir()
            pidfile = tmp / "child.pid"
            stub = tmp / "stub.sh"
            stub.write_text(f"#!/bin/sh\nsleep 300 &\necho $! > {pidfile}\nwait\n")
            stub.chmod(0o755)
            with self.assertRaises(RuntimeError):
                python_connector_4.execute([str(stub)], tmp, dict(os.environ), out, scratch, lambda text: text, 2)
            child = int(pidfile.read_text())
            deadline = time.monotonic() + 5
            while (alive := running(child)) and time.monotonic() < deadline:
                time.sleep(0.05)
            if alive:
                os.kill(child, 9)
        self.assertFalse(alive)

    def test_the_private_key_and_tokens_are_redacted(self):
        der = os.urandom(1200)
        body = base64.b64encode(der).decode()
        with tempfile.TemporaryDirectory() as tmp:
            pem = pathlib.Path(tmp) / "key.p8"
            lines = [body[i:i + 64] for i in range(0, len(body), 64)]
            pem.write_text("-----BEGIN PRIVATE KEY-----\n" + "\n".join(lines) + "\n-----END PRIVATE KEY-----\n")
            redact = account.redactor(str(pem))
        text = redact(f"a {body} b {lines[3]} c {base64.urlsafe_b64encode(der).decode()} d eyJhbGciOi.eyJpc3Mi.c2ln-_x e")
        self.assertNotIn(lines[3], text)
        self.assertNotIn("eyJhbGciOi", text)
        self.assertTrue(text.startswith("a [private key] b [private key] c [private key] d [key-pair token] e"))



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
