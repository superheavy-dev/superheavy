"""Offline tests for the benchmark harness: no Snowflake and no Superheavy needed."""

import collections
import datetime
import decimal
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import cli  # noqa: E402
import report  # noqa: E402
import stats  # noqa: E402
import workload  # noqa: E402


class Percentiles(unittest.TestCase):
    def test_nearest_rank_returns_observed_values(self):
        values = list(range(1, 101))
        self.assertEqual(stats.percentile(values, 50), 50)
        self.assertEqual(stats.percentile(values, 95), 95)
        self.assertEqual(stats.percentile(values, 99), 99)
        self.assertEqual(stats.percentile([7], 99), 7)

    def test_summary_counts_only_the_window_and_separates_errors(self):
        records = [
            (0.5, 0.1, "a", None, 1),
            (1.5, 0.2, "a", None, 3),
            (2.5, 0.4, "b", "ProgrammingError:604", 0),
            (3.5, 0.3, "b", None, 2),
            (9.0, 9.0, "b", None, 1),
        ]
        summary = stats.summarize(records, 1.0, 5.0)
        self.assertEqual(summary["requests"], 3)
        self.assertEqual(summary["ok"], 2)
        self.assertEqual(summary["errors"], 1)
        self.assertEqual(summary["error_codes"], {"ProgrammingError:604": 1})
        self.assertAlmostEqual(summary["qps"], 0.5)
        self.assertEqual(summary["rows"], 5)
        self.assertAlmostEqual(summary["p50_ms"], 200)


class Workload(unittest.TestCase):
    def test_viewers_follow_the_data_skew(self):
        tenants = collections.Counter(workload.viewer_tenant(i, 200) for i in range(200))
        self.assertEqual(tenants.most_common(1)[0][0], "T0001")
        self.assertGreater(len(tenants), 50)
        self.assertTrue(all(t.startswith("T") and 1 <= int(t[1:]) <= workload.TENANTS for t in tenants))

    def test_the_same_viewer_count_asks_for_the_same_tenants(self):
        first = [workload.viewer_tenant(i, 50) for i in range(50)]
        self.assertEqual(first, [workload.viewer_tenant(i, 50) for i in range(50)])

    def test_every_statement_is_scoped_to_the_viewer_s_tenant(self):
        for cached in (True, False):
            stream = workload.requests(3, 10, "BENCH", cached, "cell")
            tenant = workload.viewer_tenant(3, 10)
            for _ in range(3 * len(workload.TILES)):
                tile, sql = next(stream)
                self.assertIn(f"TENANT_ID = '{tenant}'", sql)
                self.assertNotIn("{", sql)

    def test_cold_statements_never_repeat_and_warm_ones_do(self):
        loads = 4 * len(workload.TILES)
        cold = workload.requests(0, 1, "BENCH", False, "cell")
        self.assertEqual(len({next(cold)[1] for _ in range(loads)}), loads)
        warm = workload.requests(0, 1, "BENCH", True, "cell")
        self.assertLess(len({next(warm)[1] for _ in range(loads)}), loads)

    def test_cold_statements_differ_between_cells(self):
        first = workload.requests(0, 10, "BENCH", False, "run:a:10:0")
        second = workload.requests(0, 10, "BENCH", False, "run:a:10:1")
        self.assertNotEqual(next(first)[1], next(second)[1])

    def test_a_dashboard_load_runs_every_tile_once(self):
        stream = workload.requests(0, 1, "BENCH", True, "cell")
        names = [next(stream)[0].name for _ in workload.TILES]
        self.assertEqual(sorted(names), sorted(t.name for t in workload.TILES))


class Comparison(unittest.TestCase):
    def test_numbers_compare_across_driver_types(self):
        self.assertTrue(cli.same(cli.normalize(decimal.Decimal("12.50")), cli.normalize(12.5)))
        self.assertFalse(cli.same(cli.normalize(decimal.Decimal("12.51")), cli.normalize(12.5)))

    def test_timestamps_compare_without_zone_and_dates_as_midnight(self):
        aware = datetime.datetime(2025, 12, 1, tzinfo=datetime.timezone.utc)
        self.assertEqual(cli.normalize(aware), cli.normalize(datetime.datetime(2025, 12, 1)))
        self.assertEqual(cli.normalize(datetime.date(2025, 12, 1)), cli.normalize(datetime.datetime(2025, 12, 1)))

    def test_check_compares_the_cold_statement_with_the_reference_warm_answer(self):
        answer = (["N"], [[1]])
        answers = {
            ("snowflake", "T0001", "kpi", ""): answer,
            ("snowflake", "T0001", "kpi", "~check"): answer,
            ("pgwire", "T0001", "kpi", ""): answer,
            ("pgwire", "T0001", "kpi", "~check"): (["N"], [[2]]),
        }
        mismatches, compared, _ = cli.compare(answers, "snowflake")
        self.assertEqual(compared, 3)
        self.assertEqual([(m["target"], m["variant"]) for m in mismatches], [("pgwire", "~check")])


def cell(**overrides):
    base = {
        "target": "t", "viewers": 10, "rep": 0, "requests": 20, "ok": 10, "errors": 10,
        "error_codes": {"X": 10}, "duration_s": 10.0, "qps": 1.0, "p50_ms": 5.0, "p95_ms": 9.0,
        "p99_ms": 9.0, "connect_errors": 0, "dropped_viewers": 0,
    }
    return {**base, **overrides}


class Report(unittest.TestCase):
    def test_a_per_query_charge_applies_to_failed_statements_too(self):
        [row] = report.summarize([cell()], {"t": "3.60+0.001"})
        self.assertAlmostEqual(row["dollars_per_hour"], 3.60 + 0.001 * 2 * 3600)
        self.assertAlmostEqual(row["queries_per_dollar"], 3600 / 10.8)

    def test_lost_viewers_are_reported_apart_from_statement_errors(self):
        rows = report.summarize([cell(connect_errors=3, dropped_viewers=1)], {})
        self.assertEqual(rows[0]["errors"], 10)
        self.assertEqual(rows[0]["viewers_lost"], 4)
        self.assertIn("| 10 / 20 | 4 of 10 |", report.markdown(rows, {}))


if __name__ == "__main__":
    unittest.main()
