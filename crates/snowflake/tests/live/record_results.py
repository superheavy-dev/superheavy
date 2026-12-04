# /// script
# requires-python = ">=3.10"
# dependencies = ["snowflake-connector-python==4.1.0"]
# ///
"""Records Snowflake's own query responses for the result-format tests.

For every case in crates/snowflake/tests/recorded/results/cases.json, runs the case's
Snowflake SQL once with each result format the Python connector receives (JSON and Arrow) and
saves the `data` object of both responses, unchanged, to <case>.json next to cases.json. The
Rust tests then encode the same values and compare them with these bytes.

    uv run crates/snowflake/tests/live/record_results.py [case ...]

Reads SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH, SNOWFLAKE_ROLE and
SNOWFLAKE_WAREHOUSE. Every case is a constant or generator query, so no table is read.
"""

import json
import os
import pathlib
import sys
import uuid

import snowflake.connector
from cryptography.hazmat.primitives import serialization

HERE = pathlib.Path(__file__).resolve().parent.parent / "recorded" / "results"


def connect():
    key = serialization.load_pem_private_key(
        pathlib.Path(os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]).read_bytes(), password=None
    )
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key=key,
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        session_parameters={"TIMEZONE": "UTC", "QUERY_TAG": "superheavy-result-format-recording"},
    )


def response(connection, result_format, sql):
    connection.cursor().execute(
        f"alter session set python_connector_query_result_format = '{result_format}'"
    )
    # The connector's cursor decodes the rowset; cmd_query, which 5.x no longer has, returns the
    # response as sent.
    reply = connection.cmd_query(sql, connection._next_sequence_counter(), uuid.uuid4())
    if not reply.get("success"):
        raise SystemExit(f"{result_format} {sql}: {reply.get('message')}")
    data = reply["data"]
    if data.get("chunks"):
        raise SystemExit(f"{result_format} {sql}: the result did not fit inline")
    return {
        key: data.get(key)
        for key in ("queryResultFormat", "rowtype", "rowset", "rowsetBase64", "total", "returned")
        if key in data
    }


def main():
    cases = json.loads((HERE / "cases.json").read_text())
    wanted = set(sys.argv[1:])
    connection = connect()
    try:
        for case in cases:
            if wanted and case["name"] not in wanted:
                continue
            recorded = {
                "snowflake": case["snowflake"],
                "json": response(connection, "JSON", case["snowflake"]),
                "arrow": response(connection, "ARROW", case["snowflake"]),
            }
            path = HERE / f"{case['name']}.json"
            path.write_text(json.dumps(recorded, indent=2, ensure_ascii=False) + "\n")
            print(f"recorded {path.name}")
    finally:
        try:
            connection.cursor().execute(
                "alter warehouse identifier(%s) suspend", (os.environ["SNOWFLAKE_WAREHOUSE"],)
            )
        except snowflake.connector.errors.ProgrammingError:
            pass
        connection.close()


if __name__ == "__main__":
    main()
