# /// script
# requires-python = ">=3.10"
# dependencies = ["snowflake-connector-python[pandas]==5.2.0"]
# [tool.uv]
# exclude-newer = "2026-12-01T00:00:00Z"
# ///
"""Drives Snowflake's Python connector through a front door that answers from a local mirror.

    uv run --script crates/frontdoor/tests/drivers/python_connector.py <host> <port>

Started by the drivers test in crates/frontdoor/tests/drivers.rs, which runs the front door and a
stand-in for Snowflake. Every expected value below is written out by hand. Exits non-zero on the
first check that fails.
"""

import datetime
import sys
import uuid
from decimal import Decimal

import snowflake.connector
from snowflake.connector.constants import FIELD_ID_TO_NAME

host, port = sys.argv[1], int(sys.argv[2])

ROWS = [
    (1, Decimal("12.50"), 3.2, "New York", True, datetime.date(2026, 11, 30),
     datetime.datetime(2026, 11, 30, 8, 15, 0, 123456)),
    (2, Decimal("7.25"), 1.75, "Chicago", False, datetime.date(2026, 12, 1),
     datetime.datetime(2026, 12, 1, 17, 45, 30)),
    (3, Decimal("-1.00"), 0.0, "São Paulo", None, datetime.date(2026, 12, 2), None),
    (4, None, None, None, True, None, datetime.datetime(1999, 12, 31, 23, 59, 59, 999999)),
    (12345678901234567890123, Decimal("99999999.99"), -2.5e-10, "", False,
     datetime.date(1970, 1, 1), datetime.datetime(1970, 1, 1)),
]

DESCRIPTION = [
    ("ID", "FIXED", 38, 0),
    ("FARE", "FIXED", 10, 2),
    ("DISTANCE", "REAL", None, None),
    ("CITY", "TEXT", None, None),
    ("PAID", "BOOLEAN", None, None),
    ("DAY", "DATE", None, None),
    ("STARTED", "TIMESTAMP_NTZ", 0, 9),
]

ALL = "select id, fare, distance, city, paid, day, started from trips order by id"


def check(name, got, want):
    if got != want:
        print(f"FAIL {name}\n  got:  {got!r}\n  want: {want!r}", flush=True)
        sys.exit(1)
    print(f"ok   {name}", flush=True)


def mirrored(name, cursor):
    """The front door names a statement it answers from the mirror with a fresh UUID; the
    stand-in's live query ids start with 01c0ffee."""
    query_id = cursor.sfqid
    check(f"{name}: answered from the mirror", str(uuid.UUID(query_id)) == query_id
          and not query_id.startswith("01c0ffee"), True)


def described(cursor):
    return [(d.name, FIELD_ID_TO_NAME[d.type_code], d.precision, d.scale) for d in cursor.description]


def typed(rows):
    return [tuple((type(v).__name__, v) for v in row) for row in rows]


def connect(result_format, **extra):
    return snowflake.connector.connect(
        account="acme",
        user="ALICE",
        password="stand-in",
        host=host,
        port=port,
        protocol="http",
        database="SALES",
        schema="PUBLIC",
        warehouse="WH",
        role="ANALYST",
        session_parameters={"PYTHON_CONNECTOR_QUERY_RESULT_FORMAT": result_format},
        login_timeout=30,
        network_timeout=30,
        **extra,
    )


def session(result_format):
    tag = result_format.lower()
    with connect(result_format) as connection:
        cursor = connection.cursor()
        check(f"{tag}: live statement", cursor.execute("select current_version()").fetchall(),
              [("9.40.1",)])

        cursor.execute(ALL)
        mirrored(f"{tag}: rows", cursor)
        check(f"{tag}: row values and types", typed(cursor.fetchall()), typed(ROWS))
        check(f"{tag}: description", described(cursor), DESCRIPTION)
        check(f"{tag}: rowcount", cursor.rowcount, len(ROWS))

        cursor.execute("select * from trips limit 0")
        mirrored(f"{tag}: zero-row probe", cursor)
        check(f"{tag}: zero-row probe rows", cursor.fetchall(), [])
        check(f"{tag}: zero-row probe description", described(cursor), DESCRIPTION)

        cursor.execute("select count(*) from trips")
        mirrored(f"{tag}: count", cursor)
        check(f"{tag}: count value", cursor.fetchall(), [(5,)])

        cursor.execute("select id, city from trips where city = %(city)s order by id",
                       {"city": "São Paulo"})
        mirrored(f"{tag}: client-side binding", cursor)
        check(f"{tag}: client-side binding rows", cursor.fetchall(), [(3, "São Paulo")])

        batches = connection.execute_string(
            "select count(*) from trips; select id, paid from trips where id = 2 order by id;"
        )
        for i, c in enumerate(batches):
            mirrored(f"{tag}: execute_string statement {i}", c)
        check(f"{tag}: execute_string rows", [c.fetchall() for c in batches],
              [[(5,)], [(2, False)]])

        cursor.execute("select id, fare from trips order by id")
        check(f"{tag}: fetchmany", (cursor.fetchone(), cursor.fetchmany(2), cursor.fetchall()),
              ((1, Decimal("12.50")), [(2, Decimal("7.25")), (3, Decimal("-1.00"))],
               [(4, None), (12345678901234567890123, Decimal("99999999.99"))]))

        dict_cursor = connection.cursor(snowflake.connector.DictCursor)
        dict_cursor.execute("select id, city from trips order by id")
        check(f"{tag}: DictCursor", dict_cursor.fetchone(), {"ID": 1, "CITY": "New York"})

        shown = cursor.execute("show tables in schema sales.public").fetchall()
        check(f"{tag}: SHOW TABLES", [r[1] for r in shown], ["TRIPS"])
        check(f"{tag}: repeated SHOW TABLES",
              cursor.execute("show tables in schema sales.public").fetchall(), shown)
        check(f"{tag}: DESCRIBE TABLE",
              [(r[0], r[1]) for r in cursor.execute("describe table trips").fetchall()],
              [("ID", "NUMBER(38,0)"), ("FARE", "NUMBER(10,2)"), ("DISTANCE", "FLOAT"),
               ("CITY", "VARCHAR(16777216)"), ("PAID", "BOOLEAN"), ("DAY", "DATE"),
               ("STARTED", "TIMESTAMP_NTZ(9)")])
        check(f"{tag}: INFORMATION_SCHEMA.COLUMNS",
              cursor.execute("select column_name, data_type from sales.information_schema.columns"
                             " where table_name = 'TRIPS' order by ordinal_position").fetchall(),
              [("ID", "NUMBER"), ("FARE", "NUMBER"), ("DISTANCE", "FLOAT"), ("CITY", "TEXT"),
               ("PAID", "BOOLEAN"), ("DAY", "DATE"), ("STARTED", "TIMESTAMP_NTZ")])

        check(f"{tag}: ALTER SESSION",
              cursor.execute("alter session set query_tag = 'drivers-e2e'").fetchall(),
              [("Statement executed successfully.",)])
        cursor.execute(ALL)
        mirrored(f"{tag}: rows after ALTER SESSION", cursor)
        check(f"{tag}: rows after ALTER SESSION", typed(cursor.fetchall()), typed(ROWS))

        if result_format == "ARROW":
            cursor.execute(ALL)
            mirrored("arrow: fetch_arrow_all", cursor)
            table = cursor.fetch_arrow_all()
            check("arrow: fetch_arrow_all columns", table.column_names,
                  [d[0] for d in DESCRIPTION])
            # The connector turns a scaled NUMBER into a float in Arrow tables unless the
            # connection sets arrow_number_to_decimal.
            check("arrow: fetch_arrow_all values",
                  [tuple(r.values()) for r in table.to_pylist()],
                  [(r[0], None if r[1] is None else float(r[1])) + r[2:] for r in ROWS])
            cursor.execute(ALL)
            frame = cursor.fetch_pandas_all()
            check("arrow: fetch_pandas_all shape", frame.shape, (5, 7))
            check("arrow: fetch_pandas_all cities", frame["CITY"].tolist()[:3],
                  ["New York", "Chicago", "São Paulo"])


def bound(name, cursor, sql, params, want):
    cursor.execute(sql, params)
    mirrored(name, cursor)
    check(f"{name}: rows", cursor.fetchall(), want)


def qmark_binding():
    with connect("JSON", paramstyle="qmark") as connection:
        cursor = connection.cursor()
        cursor.execute("select current_version()")
        bound("qmark binding", cursor, "select id, city from trips where id = ? order by id",
              (2,), [(2, "Chicago")])
        bound("qmark binding of text with a quote", cursor,
              "select id from trips where city = ? or city = ? order by id",
              ("it's", "São Paulo"), [(3,)])
        bound("qmark binding of a DATE", cursor,
              "select id from trips where day >= ? and id <= ? order by id",
              (datetime.date(2026, 12, 1), 10), [(2,), (3,)])
        try:
            cursor.execute("select id from trips where city = ?", (b"\x00",))
            check("qmark binding of BINARY: sent to Snowflake", "answered", "refused by the stand-in")
        except snowflake.connector.errors.ProgrammingError as e:
            check("qmark binding of BINARY: sent to Snowflake", e.sfqid.startswith("01c0ffee"), True)
    with connect("JSON", paramstyle="numeric") as connection:
        cursor = connection.cursor()
        cursor.execute("select current_version()")
        bound("numeric binding", cursor, "select id from trips where id = :2 or id = :1 order by id",
              (1, 3), [(1,), (3,)])


def format_switch():
    with connect("ARROW") as connection:
        cursor = connection.cursor()
        cursor.execute("select current_version()")
        cursor.execute("alter session set python_connector_query_result_format = 'JSON'")
        cursor.execute(ALL)
        mirrored("format switch", cursor)
        check("rows after switching to JSON", typed(cursor.fetchall()), typed(ROWS))


session("JSON")
session("ARROW")
format_switch()
qmark_binding()
print("all checks passed", flush=True)
