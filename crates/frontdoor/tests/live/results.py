# /// script
# requires-python = ">=3.10"
# dependencies = ["snowflake-connector-python==5.2.0"]
# ///
"""Checks that the Python connector gets the same results through a front door as directly.

Runs each query twice, once against Snowflake and once through the front door, in both result
formats Snowflake serves to the connector (JSON and Arrow), and compares the column metadata
and every row.

    uv run crates/frontdoor/tests/live/results.py <front-door-host> <port> <http|https>

Reads the same SNOWFLAKE_* variables as session_map.py and reads the generated tables in the
TESTDATA schema of SNOWFLAKE_DATABASE.
"""

import math
import os
import pathlib
import sys

import snowflake.connector
from cryptography.hazmat.primitives import serialization

QUERIES = [
    "select 1::number(38,0) n, 1.5::number(10,2) d, 1e300::float f, 'x'::varchar v, true b, null::int z",
    "select '2024-02-29'::date d, '23:59:59.123456789'::time t,"
    " '2024-02-29 12:34:56.123456789'::timestamp_ntz ntz,"
    " '2024-02-29 12:34:56.123456789 -08:00'::timestamp_tz tz,"
    " '2024-02-29 12:34:56.123456789'::timestamp_ltz ltz",
    "select to_binary('00ff', 'HEX') bin, parse_json('{\"a\": [1, 2.5, null]}') var,"
    " array_construct(1, 'a') arr, object_construct('k', 1) obj",
    "select seq4() i, i * 1.5 f, to_varchar(i) s, dateadd(second, i, '2020-01-01'::timestamp_ntz) t"
    " from table(generator(rowcount => 300000)) order by i",
]


def connect(**where):
    key = serialization.load_pem_private_key(
        pathlib.Path(os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]).read_bytes(), password=None
    )
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key=key,
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema="TESTDATA",
        **where,
    )


def canonical(row):
    # NaN never equals itself, so two identical results holding NaN would compare unequal.
    return tuple("NaN" if isinstance(v, float) and math.isnan(v) else v for v in row)


def run(connection, result_format, sql):
    cursor = connection.cursor()
    cursor.execute(f"alter session set python_connector_query_result_format = '{result_format}'")
    cursor.execute(sql)
    description = [tuple(d) for d in cursor.description]
    batches = len(cursor.get_result_batches() or [])
    return description, [canonical(row) for row in cursor.fetchall()], batches


def main():
    host, port, protocol = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    direct = connect()
    proxied = connect(host=host, port=port, protocol=protocol)
    tables = [row[1] for row in direct.cursor().execute("show terse tables in schema TESTDATA").fetchall()]
    queries = QUERIES + [f"select * from {t} order by all" for t in sorted(tables)]
    failures = 0
    for result_format in ("JSON", "ARROW"):
        for sql in queries:
            want = run(direct, result_format, sql)
            got = run(proxied, result_format, sql)
            same = want[:2] == got[:2]
            failures += not same
            label = sql if len(sql) < 70 else sql[:67] + "..."
            print(f"{'pass' if same else 'FAIL'} {result_format:5} rows={len(want[1]):>6} batches={got[2]:>3} {label}")
    direct.close()
    proxied.close()
    print(f"{failures} differences")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
