import contextlib
import datetime
import decimal
import io
import os
import pathlib
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import sweep


class ValueTest(unittest.TestCase):
    def test_numbers_keep_the_column_scale_and_lose_negative_zero(self):
        self.assertEqual(sweep.value(decimal.Decimal("1.5"), "NUMBER(10,2)"), "1.50")
        self.assertEqual(sweep.value(decimal.Decimal("-0.00"), "NUMBER(10,2)"), "0.00")
        self.assertEqual(sweep.value(12345678901234567890, "NUMBER(38,0)"), "12345678901234567890")

    def test_other_types_use_the_golden_text(self):
        self.assertEqual(sweep.value(None, "VARCHAR"), sweep.NULL)
        self.assertEqual(sweep.value(0.1, "FLOAT"), "0.1")
        self.assertEqual(sweep.value(datetime.date(2024, 2, 29), "DATE"), "2024-02-29")
        self.assertEqual(sweep.value(datetime.datetime(2024, 1, 31, 23, 59, 59, 999999), "TIMESTAMP_NTZ(6)"), "2024-01-31 23:59:59.999999000")
        self.assertEqual(sweep.value(True, "BOOLEAN"), "true")

    def test_rowtypes_follow_snowflake_type_names(self):
        self.assertEqual(sweep.rowtype("FIXED", 7, 6), "NUMBER(7,6)")
        self.assertEqual(sweep.rowtype("REAL", None, None), "FLOAT")
        self.assertEqual(sweep.rowtype("TEXT", None, None), "VARCHAR")
        self.assertEqual(sweep.rowtype("TIMESTAMP_NTZ", 0, 9), "TIMESTAMP_NTZ(9)")
        self.assertEqual(sweep.rowtype("DATE", None, None), "DATE")

    def test_literals_survive_quotes_and_backslashes(self):
        self.assertEqual(sweep.literal("it's back\\slash"), "'it\\'s back\\\\slash'")


class PlanTest(unittest.TestCase):
    def test_estimate_scales_with_statements_and_sessions(self):
        e = sweep.estimate(10_200)
        self.assertEqual(e["serial"]["credits"], round(10_200 * 1.17 / 3600 * 1.1, 3))
        self.assertAlmostEqual(e["concurrent"]["credits"] * sweep.SESSIONS, e["serial"]["credits"], places=2)
        self.assertEqual(sweep.estimate(1)["concurrent"]["credits"], round(60 / 3600 * 1.1, 3))

    def test_groups_never_mix_session_variants(self):
        queries = [{"variant": v, "session": {"K": v}, "id": i} for i, v in enumerate(["a", "b", "c"] * 50)]
        units = sweep.groups(queries)
        self.assertEqual(sum(len(qs) for _, qs in units), len(queries))
        for session, qs in units:
            self.assertEqual({q["variant"] for q in qs}, {session["K"]})


class GateTest(unittest.TestCase):
    def test_sweep_refuses_without_the_explicit_switch(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(sweep, "export") as export, contextlib.redirect_stderr(io.StringIO()) as err:
            code = sweep.main(["sweep", "--out", "unused"])
        self.assertEqual(code, 2)
        self.assertIn(sweep.GATE, err.getvalue())
        export.assert_not_called()

    def test_sweep_refuses_without_an_account(self):
        with mock.patch.dict(os.environ, {sweep.GATE: "1"}, clear=True), mock.patch.object(sweep, "export") as export, contextlib.redirect_stderr(io.StringIO()) as err:
            code = sweep.main(["sweep", "--out", "unused"])
        self.assertEqual(code, 2)
        self.assertIn("SNOWFLAKE_ACCOUNT", err.getvalue())
        export.assert_not_called()


if __name__ == "__main__":
    unittest.main()
