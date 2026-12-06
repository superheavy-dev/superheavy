"""Summaries of one measured cell: latency percentiles, throughput and error counts."""

import collections
import math


def percentile(values, q: float) -> float:
    """The nearest-rank percentile of `values`, so every reported latency is one that was observed."""
    if not values:
        return math.nan
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100 * len(ordered)))
    return ordered[rank - 1]


def summarize(records, window_start: float, window_end: float) -> dict:
    """Summarizes requests that completed inside [window_start, window_end).

    Each record is (completed_at, latency_seconds, tile, error_code_or_None, rows).
    """
    inside = [r for r in records if window_start <= r[0] < window_end]
    ok = [r for r in inside if r[3] is None]
    errors = collections.Counter(r[3] for r in inside if r[3] is not None)
    latencies = [r[1] * 1000 for r in ok]
    seconds = window_end - window_start
    by_tile = collections.defaultdict(list)
    for r in ok:
        by_tile[r[2]].append(r[1] * 1000)
    return {
        "requests": len(inside),
        "ok": len(ok),
        "errors": sum(errors.values()),
        "error_rate": (sum(errors.values()) / len(inside)) if inside else math.nan,
        "error_codes": dict(errors),
        "rows": sum(r[4] for r in ok),
        "qps": len(ok) / seconds,
        "p50_ms": percentile(latencies, 50),
        "p95_ms": percentile(latencies, 95),
        "p99_ms": percentile(latencies, 99),
        "max_ms": max(latencies) if latencies else math.nan,
        "tiles_p50_ms": {tile: percentile(values, 50) for tile, values in sorted(by_tile.items())},
        "tiles_p95_ms": {tile: percentile(values, 95) for tile, values in sorted(by_tile.items())},
    }
