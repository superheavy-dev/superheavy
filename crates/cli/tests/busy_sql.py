"""Runs the busy-stretch statement --show-sql prints in SQLite and checks that two sizes inside
one busy stretch stay visible, so the estimate can skip a warehouse resized during the window."""
import json, sqlite3, subprocess, sys

inventory = subprocess.check_output([*sys.argv[1:], "--show-sql"], text=True)
sql = inventory.split("-- Busy stretches for the uptime replay", 1)[1].split("\n", 1)[1].split(";", 1)[0]
db = sqlite3.connect(":memory:")
db.execute("create table query_history(warehouse_name, cluster_number, query_type, execution_status, "
           "query_parameterized_hash, start_time, end_time, warehouse_size, warehouse_type)")
db.executemany("insert into query_history values (?,?,?,?,?,?,?,?,?)", [
    ("BI_WH", 1, "SELECT", "SUCCESS", "first", 0, 3500000, "X-Small", "STANDARD"),
    ("BI_WH", 1, "SELECT", "SUCCESS", "second", 3500000, 3600000, "Small", "STANDARD"),
])
sql = sql.replace("snowflake.account_usage.", "").replace("::variant", "").replace("::timestamp_tz", "")
sql = sql.replace("date_part(epoch_millisecond,", "date_part('epoch_millisecond',")
db.create_function("date_part", 2, lambda unit, v: v)
db.create_function("iff", 3, lambda p, t, f: t if p else f)
db.create_function("parse_json", 1, lambda v: v)
db.create_function("array_contains", 2, lambda v, arr: v in json.loads(arr))
db.create_function("decode", -1, lambda x, *args: dict(zip(args[:-1:2], args[1::2])).get(x, args[-1]))
db.create_aggregate("any_value", 1, type("Any", (), {"step": lambda s, v: setattr(s, "v", v),
                                                     "finalize": lambda s: s.v}))
rows = db.execute(sql, ('["first", "second"]', 0, 86400000)).fetchall()
assert len(rows) == 1, rows
largest, smallest = rows[0][5], rows[0][7]
assert (largest, smallest) == (2, 1), rows
print("two sizes in one busy stretch: largest", largest, "smallest", smallest)
