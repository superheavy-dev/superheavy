import contextlib
import decimal
import io
import os
import pathlib
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import pyarrow as pa

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import sweep

BIG = decimal.Decimal("12345678901234567890123456789012.123456")


def connector_table(schema: pa.Schema, columns: list) -> pa.Table:
    """A result decoded by the pinned connector's own Arrow path, from an IPC stream shaped like Snowflake's."""
    from snowflake.connector import result_batch
    from snowflake.connector.arrow_context import ArrowConverterContext

    buf = pa.BufferOutputStream()
    with pa.ipc.new_stream(buf, schema) as writer:
        writer.write_batch(pa.record_batch(columns, schema=schema))
    tables = result_batch._create_nanoarrow_iterator(
        buf.getvalue().to_pybytes(), ArrowConverterContext({"TIMEZONE": "UTC"}), False, False, True, result_batch.IterUnit.TABLE_UNIT
    )
    return next(tables)


def field(name, arrow_type, logical, **extra):
    return pa.field(name, arrow_type, metadata={"logicalType": logical, **{k: str(v) for k, v in extra.items()}})


class AnswerTest(unittest.TestCase):
    def test_connector_values_keep_every_digit(self):
        schema = pa.schema([
            field("T", pa.int64(), "TIMESTAMP_NTZ", scale=9),
            field("U", pa.int64(), "TIMESTAMP_NTZ", scale=6),
            field("N", pa.decimal128(38, 6), "FIXED", precision=38, scale=6),
            field("P", pa.int64(), "FIXED", precision=10, scale=2),
            field("I", pa.int8(), "FIXED", precision=38, scale=0),
            field("D", pa.int32(), "DATE"),
            field("F", pa.float64(), "REAL"),
            field("B", pa.bool_(), "BOOLEAN"),
            field("V", pa.string(), "TEXT"),
        ])
        table = connector_table(schema, [
            [1704067200123456789, None], [-1, 1704067200123456], [BIG, None], [-5, 1050], [3, None],
            [19723, -1], [0.1, None], [True, None], ["São Paulo", None],
        ])
        types = ["TIMESTAMP_NTZ(9)", "TIMESTAMP_NTZ(6)", "NUMBER(38,6)", "NUMBER(10,2)", "NUMBER(38,0)", "DATE", "FLOAT", "BOOLEAN", "VARCHAR"]
        self.assertEqual(sweep.answer(table, types), [
            ["2024-01-01 00:00:00.123456789", "1969-12-31 23:59:59.999999000", "12345678901234567890123456789012.123456", "-0.05", "3", "2024-01-01", "0.1", "true", "São Paulo"],
            [None, "2024-01-01 00:00:00.123456000", None, "10.50", None, "1969-12-31", None, None, None],
        ])

    def test_a_string_backslash_n_is_not_null(self):
        self.assertEqual(sweep.answer(pa.table({"V": ["\\N", None]}), ["VARCHAR"]), [["\\N"], [None]])

    def test_an_answer_wider_than_28_digits_keeps_its_value(self):
        self.assertEqual(sweep.number(decimal.Decimal("50000000094999999.990000000000"), 12), "50000000094999999.990000000000")

    def test_numbers_lose_negative_zero_and_never_arrive_as_floats(self):
        self.assertEqual(sweep.number(decimal.Decimal("-0.00"), 2), "0.00")
        with self.assertRaises(sweep.HarnessError):
            sweep.number(0.5, 1)

    def test_a_column_count_mismatch_is_a_harness_error(self):
        with self.assertRaises(sweep.HarnessError):
            sweep.answer(pa.table({"A": [1]}), ["NUMBER(38,0)", "VARCHAR"])

    def test_rowtypes_follow_snowflake_type_names(self):
        self.assertEqual(sweep.rowtype("FIXED", 7, 6), "NUMBER(7,6)")
        self.assertEqual(sweep.rowtype("REAL", None, None), "FLOAT")
        self.assertEqual(sweep.rowtype("TEXT", None, None), "VARCHAR")
        self.assertEqual(sweep.rowtype("TIMESTAMP_NTZ", 0, 9), "TIMESTAMP_NTZ(9)")

    def test_literals_survive_quotes_and_backslashes(self):
        self.assertEqual(sweep.literal("it's back\\slash"), "'it\\'s back\\\\slash'")


class RunGroupTest(unittest.TestCase):
    def run_one(self, cursor):
        with mock.patch.object(sweep, "connect", return_value=mock.Mock(cursor=mock.Mock(return_value=cursor))):
            return sweep.run_group("S", {}, [dict(id="x", seed=1, index=2, sql="SELECT 1")])

    def test_only_snowflake_statement_errors_become_answers(self):
        from snowflake.connector.errors import ProgrammingError

        cursor = mock.Mock()
        cursor.execute.side_effect = ProgrammingError(msg="Division by zero", errno=100051, sqlstate="22012")
        self.assertEqual(self.run_one(cursor)[0]["error"], "100051 (22012): Division by zero")

    def test_a_wide_decimal_is_recorded_as_its_value(self):
        cursor = mock.Mock()
        cursor.description = [SimpleNamespace(name="C0", type_code=0, precision=38, scale=12)]
        wide = decimal.Decimal("50000000094999999.990000000000")
        cursor.fetch_arrow_all.return_value = pa.table({"C0": pa.array([wide], pa.decimal128(38, 12))})
        [record] = self.run_one(cursor)
        self.assertEqual(record["rows"], [["50000000094999999.990000000000"]])
        self.assertNotIn("error", record)

    def test_answers_come_through_the_cursor_api_the_runner_calls(self):
        from snowflake.connector.cursor import ResultMetadataV2, SnowflakeCursor
        from snowflake.connector.result_batch import ArrowResultBatch
        from snowflake.connector.result_set import ResultSet
        from snowflake.connector.arrow_context import ArrowConverterContext

        metadata = [ResultMetadataV2("A", 0, True, precision=38, scale=0)]
        for values, rows in (([7], [["7"]]), ([], [])):
            schema = pa.schema([field("A", pa.int64(), "FIXED", precision=38, scale=0)])
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, schema) as writer:
                writer.write_batch(pa.record_batch([values], schema=schema))
            ipc = sink.getvalue().to_pybytes() if values else b""
            batch = ArrowResultBatch.from_data(ipc, len(values), ArrowConverterContext({"TIMEZONE": "UTC"}), False, True, metadata, True)
            cursor = mock.Mock(
                _query_result_format="arrow",
                _prefetch_hook=None,
                _first_chunk_time=None,
                description=metadata,
                connection=SimpleNamespace(check_arrow_conversion_error_on_every_column=True),
            )
            cursor._result_set = ResultSet(cursor, [batch], 1, False)
            cursor.fetch_arrow_all.side_effect = lambda **kw: SnowflakeCursor.fetch_arrow_all(cursor, **kw)
            [record] = self.run_one(cursor)
            self.assertEqual(record["columns"], [["A", "NUMBER(38,0)"]])
            self.assertEqual(record["rows"], rows)

    def test_a_decoding_failure_fails_the_batch(self):
        cursor = mock.Mock()
        cursor.description = [SimpleNamespace(name="N", type_code=0, precision=38, scale=6)]
        cursor.fetch_arrow_all.side_effect = ValueError("decode")
        with self.assertRaises(ValueError):
            self.run_one(cursor)


class SweepTest(unittest.TestCase):
    def run_sweep(self, fail: str):
        admin, calls = mock.Mock(), []

        def execute(sql):
            calls.append(sql.split('"')[0].strip())
            if sql.startswith(fail):
                raise RuntimeError(fail)

        admin.cursor.return_value.execute.side_effect = execute
        env = {key: "dummy" for key in sweep.VARIABLES} | {sweep.GATE: "1"}
        with (
            tempfile.TemporaryDirectory() as out,
            mock.patch.dict(os.environ, env, clear=True),
            mock.patch.object(sweep, "connect", return_value=admin),
            mock.patch.object(sweep, "export", return_value=dict(tables=[], queries=[])),
            mock.patch.object(sweep, "run_compare"),
            contextlib.redirect_stderr(io.StringIO()),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with contextlib.suppress(RuntimeError, sweep.HarnessError):
                sweep.sweep(SimpleNamespace(start=0, count=0, out=out))
        return calls, admin.close.called

    def test_a_schema_it_failed_to_create_is_never_dropped(self):
        calls, closed = self.run_sweep("CREATE SCHEMA")
        self.assertEqual(calls, ["CREATE SCHEMA", "ALTER WAREHOUSE"])
        self.assertTrue(closed)

    def test_a_failed_drop_still_suspends_and_closes(self):
        calls, closed = self.run_sweep("DROP SCHEMA")
        self.assertEqual(calls, ["CREATE SCHEMA", "USE SCHEMA", "DROP SCHEMA IF EXISTS", "ALTER WAREHOUSE"])
        self.assertTrue(closed)

    def run_answered_sweep(self, fail: str):
        admin, calls = mock.Mock(), []

        def execute(sql):
            calls.append(sql.split('"')[0].strip())
            if sql.startswith(fail):
                raise RuntimeError("003001 (42501): SQL access control error: Insufficient privileges to operate on warehouse")

        admin.cursor.return_value.execute.side_effect = execute
        queries = [{"id": f"q{i}", "seed": 1, "index": i, "variant": "v", "session": {}, "sql": "SELECT 1"} for i in range(3)]

        def run_group(schema, session, qs):
            return [{"id": q["id"], "seed": 1, "index": q["index"], "sql": q["sql"], "columns": [], "rows": []} for q in qs]

        env = {key: "dummy" for key in sweep.VARIABLES} | {sweep.GATE: "1"}
        with (
            tempfile.TemporaryDirectory() as out,
            mock.patch.dict(os.environ, env, clear=True),
            mock.patch.object(sweep, "connect", return_value=admin),
            mock.patch.object(sweep, "export", return_value=dict(tables=[], queries=queries)),
            mock.patch.object(sweep, "run_group", side_effect=run_group),
            mock.patch.object(sweep, "run_compare") as compare,
            contextlib.redirect_stderr(io.StringIO()) as err,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            raised = None
            try:
                code = sweep.sweep(SimpleNamespace(start=0, count=0, out=out))
            except sweep.HarnessError as e:
                code, raised = None, e
            written = (pathlib.Path(out) / "snowflake.jsonl").read_text().splitlines()
        return code, raised, written, compare.called, err.getvalue()

    def test_a_refused_suspend_keeps_the_answers_and_warns(self):
        code, raised, written, compared, err = self.run_answered_sweep("ALTER WAREHOUSE")
        self.assertIsNone(raised)
        self.assertEqual(code, 0)
        self.assertEqual(len(written), 3)
        self.assertTrue(compared)
        self.assertIn("AUTO_SUSPEND", err)

    def test_answers_reach_disk_before_a_failed_cleanup(self):
        code, raised, written, compared, _ = self.run_answered_sweep("DROP SCHEMA")
        self.assertIsInstance(raised, sweep.HarnessError)
        self.assertEqual(len(written), 3)
        self.assertFalse(compared)

    def test_a_failed_work_unit_cancels_the_units_not_yet_started(self):
        import threading

        lock, ran, release = threading.Lock(), [], threading.Event()
        queries = [{"id": f"q{i}", "seed": 1, "index": i, "variant": "v", "session": {}, "sql": "SELECT 1"} for i in range(64)]

        def run_group(schema, session, qs):
            with lock:
                ran.append(len(qs))
                first = len(ran) == 1
            if first:
                raise RuntimeError("390114 (08001): Authentication token has expired")
            release.wait(1)
            return [{"id": q["id"], "seed": 1, "index": q["index"], "sql": q["sql"], "columns": [], "rows": []} for q in qs]

        env = {key: "dummy" for key in sweep.VARIABLES} | {sweep.GATE: "1"}
        with (
            tempfile.TemporaryDirectory() as out,
            mock.patch.dict(os.environ, env, clear=True),
            mock.patch.object(sweep, "connect", return_value=mock.Mock()),
            mock.patch.object(sweep, "export", return_value=dict(tables=[], queries=queries)),
            mock.patch.object(sweep, "run_group", side_effect=run_group),
            mock.patch.object(sweep, "run_compare") as compare,
        ):
            with self.assertRaises(RuntimeError):
                sweep.sweep(SimpleNamespace(start=0, count=0, out=out))
        self.assertLessEqual(len(ran), sweep.SESSIONS + 1)
        compare.assert_not_called()

    def test_schema_names_are_unique(self):
        calls = set()
        for _ in range(2):
            admin = mock.Mock()
            admin.cursor.return_value.execute.side_effect = lambda sql: calls.add(sql) if sql.startswith("CREATE") else None
            env = {key: "dummy" for key in sweep.VARIABLES} | {sweep.GATE: "1"}
            with (
                tempfile.TemporaryDirectory() as out,
                mock.patch.dict(os.environ, env, clear=True),
                mock.patch.object(sweep, "connect", return_value=admin),
                mock.patch.object(sweep, "export", return_value=dict(tables=[], queries=[])),
                mock.patch.object(sweep, "run_compare"),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                sweep.sweep(SimpleNamespace(start=0, count=0, out=out))
        self.assertEqual(len(calls), 2)

    def test_answers_must_cover_the_batch_exactly_once(self):
        queries = [{"id": "a"}, {"id": "b"}]
        sweep.check_complete(queries, [{"id": "b"}, {"id": "a"}])
        for results in ([], [{"id": "a"}], [{"id": "a"}, {"id": "a"}, {"id": "b"}], [{"id": "a"}, {"id": "c"}]):
            with self.assertRaises(sweep.HarnessError, msg=results):
                sweep.check_complete(queries, results)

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
