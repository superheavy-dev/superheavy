"""Runs the lookback statement --show-sql prints in SQLite, with Snowflake's NULL and date
semantics supplied as functions, and checks that the newest 8 hours are always left out and
that the window starts on a UTC day boundary or at the account's first metering."""
import datetime as dt, re, sqlite3, subprocess, sys

sql = subprocess.check_output([*sys.argv[1:], "--show-sql"], text=True)
sql = next(line for line in sql.splitlines() if line.startswith("select to_varchar(f,"))
assert sql.count("?::int") == 2 and "dateadd(hour, -8" in sql
sql = sql.replace("snowflake.account_usage.", "").replace("?::int", "?")
sql = re.sub(r"\b(dateadd|date_trunc|datediff)\((day|hour|second),", r"\1('\2',", sql)
sql = sql.replace("current_timestamp()", "fixture_clock()")

HOUR, DAY = 3600, 86400
now = int(dt.datetime(2026, 12, 4, 18, 41, tzinfo=dt.timezone.utc).timestamp())
units = {"second": 1, "hour": HOUR, "day": DAY}


def connect():
    db = sqlite3.connect(":memory:")
    db.create_function("fixture_clock", 0, lambda: now)
    db.create_function("dateadd", 3, lambda unit, n, t: None if t is None else t + n * units[unit])
    db.create_function("date_trunc", 2, lambda unit, t: None if t is None else t // units[unit] * units[unit])
    db.create_function("datediff", 3, lambda unit, a, b: (b - a) // units[unit])
    db.create_function("to_varchar", 2, lambda t, fmt: t)
    db.create_function("iff", 3, lambda c, a, b: a if c else b)
    extremum = lambda f: (lambda *v: None if None in v else f(v))
    db.create_function("least", -1, extremum(min))
    db.create_function("greatest", -1, extremum(max))
    for table, col in [("query_history", "start_time"), ("query_attribution_history", "start_time"),
                       ("access_history", "query_start_time"), ("metering_history", "start_time")]:
        db.execute(f"create table {table}({col} integer)")
    return db


cutoff = (now - 8 * HOUR) // HOUR * HOUR
cases = [
    ("every history populated", {"query_history": now - HOUR, "query_attribution_history": now - HOUR,
                                 "access_history": now - HOUR}, cutoff),
    ("empty access history", {"query_history": now - HOUR, "query_attribution_history": now - HOUR}, cutoff),
    ("every recent history empty", {}, cutoff),
    ("attribution lags past 8 hours", {"query_history": now - HOUR, "access_history": now - HOUR,
                                       "query_attribution_history": now - 11 * HOUR - 600},
     (now - 11 * HOUR - 600) // HOUR * HOUR),
]
for label, newest, expected_end in cases:
    for days, first in [(30, now - 33 * DAY), (30, now - 2 * DAY + 5 * HOUR), (1, now - 33 * DAY)]:
        db = connect()
        for table, t in newest.items():
            db.execute(f"insert into {table} values (?)", [t])
        db.executemany("insert into metering_history values (?)",
                       [[t] for t in range(first, now, HOUR)])
        start, end, seconds = db.execute(sql, [days, days]).fetchone()
        assert end == expected_end, (label, days, end, expected_end)
        assert seconds == end - start and 0 <= seconds <= days * DAY, (label, days, start, end)
        assert start % DAY == 0 or start == first, (label, days, start, first)
        print(f"{label}, {days} days: ends {end - expected_end:+d} s from the cutoff, starts at "
              f"{'midnight' if start % DAY == 0 else 'first metering'}")
