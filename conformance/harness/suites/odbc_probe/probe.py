"""Runs a plan of ODBC operations through pyodbc and records what the driver returned.

The probe judges nothing: it writes each operation's observations, or the error the driver raised,
to a JSON file keyed by test id, and the harness compares them with the Python connector's reads.
Exit status 0 means every operation ran; 3 means the first connection failed.
"""

import datetime
import decimal
import hashlib
import json
import sys


def encode(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return {"bool": value}
    if isinstance(value, int):
        return {"int": str(value)}
    if isinstance(value, decimal.Decimal):
        return {"decimal": str(value)}
    if isinstance(value, float):
        return {"float": value.hex()}
    if isinstance(value, str):
        return {"str": value}
    if isinstance(value, (bytes, bytearray)):
        return {"bytes": bytes(value).hex()}
    if isinstance(value, datetime.datetime):
        return {"datetime": value.isoformat()}
    if isinstance(value, datetime.date):
        return {"date": value.isoformat()}
    if isinstance(value, datetime.time):
        return {"time": value.isoformat()}
    raise TypeError(f"cannot encode {type(value).__name__}")


def decode(value):
    if value is None:
        return None
    (kind, text), = value.items()
    return {
        "bool": lambda v: v,
        "int": int,
        "decimal": decimal.Decimal,
        "float": float.fromhex,
        "str": lambda v: v,
        "bytes": bytes.fromhex,
        "datetime": datetime.datetime.fromisoformat,
        "date": datetime.date.fromisoformat,
        "time": datetime.time.fromisoformat,
    }[kind](text)


def digest(rows) -> dict:
    hash = hashlib.sha256()
    count = 0
    for row in rows:
        hash.update(("\t".join("\\N" if v is None else str(v) for v in row) + "\n").encode())
        count += 1
    return {"rows": count, "sha256": hash.hexdigest()}


def connection_string(parameters: dict) -> str:
    return ";".join(f"{key}={{{value}}}" if ";" in str(value) else f"{key}={value}" for key, value in parameters.items())


def fetch(cursor, how: str):
    if how == "none":
        return {"rowcount": cursor.rowcount}
    if how == "all":
        return {"rows": [[encode(v) for v in row] for row in cursor.fetchall()]}
    size = int(how.removeprefix("digest:"))

    def batches():
        while True:
            batch = cursor.fetchmany(size)
            if not batch:
                return
            yield from (tuple(row) for row in batch)

    return digest(batches())


def describe(cursor):
    return [[d[0], d[1].__name__, d[3], d[4], d[5], d[6]] for d in cursor.description]


def run_query(connection, item):
    cursor = connection.cursor()
    cursor.execute(item["sql"], *[decode(p) for p in item.get("params", [])])
    observed = {"description": describe(cursor)} if cursor.description else {}
    observed.update(fetch(cursor, item.get("fetch", "all")))
    return observed


def run_columns(connection, item):
    cursor = connection.cursor()
    rows = cursor.columns(table=item["table"], schema=item["schema"], catalog=item["catalog"]).fetchall()
    return {"columns": [[r.column_name, r.data_type, r.type_name, r.column_size, r.decimal_digits, r.nullable, r.ordinal_position] for r in rows]}


def run_script(pyodbc, parameters, item):
    connection = pyodbc.connect(connection_string(parameters), autocommit=item.get("autocommit", True))
    try:
        steps = []
        for step in item["steps"]:
            if step.get("call") == "commit":
                connection.commit()
                steps.append({})
                continue
            if step.get("call") == "rollback":
                connection.rollback()
                steps.append({})
                continue
            cursor = connection.cursor()
            if "many" in step:
                cursor.executemany(step["sql"], [[decode(p) for p in row] for row in step["many"]])
                steps.append({"rowcount": cursor.rowcount})
                continue
            cursor.execute(step["sql"], *[decode(p) for p in step.get("params", [])])
            steps.append(fetch(cursor, step.get("fetch", "none")))
        return {"steps": steps}
    finally:
        connection.close()


def main(plan_path: str, out_path: str) -> int:
    import pyodbc

    plan = json.load(open(plan_path))
    parameters = plan["connection"]
    try:
        connection = pyodbc.connect(connection_string(parameters), autocommit=True)
    except pyodbc.Error as error:
        print(f"connect failed: {error}", file=sys.stderr)
        return 3
    observed = {
        "driver": {
            "driver_version": connection.getinfo(pyodbc.SQL_DRIVER_VER),
            "driver_odbc_version": connection.getinfo(pyodbc.SQL_DRIVER_ODBC_VER),
            "dbms_version": connection.getinfo(pyodbc.SQL_DBMS_VER),
            "pyodbc": pyodbc.version,
        },
        "results": {},
    }
    for item in plan["items"]:
        try:
            if item["kind"] == "query":
                result = run_query(connection, item)
            elif item["kind"] == "columns":
                result = run_columns(connection, item)
            else:
                result = run_script(pyodbc, parameters, item)
        except pyodbc.Error as error:
            result = {"error": str(error)}
        observed["results"][item["id"]] = result
        print(f"{item['id']}: {'error' if 'error' in result else 'ran'}", flush=True)
    connection.close()
    with open(out_path, "w") as out:
        json.dump(observed, out)
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
