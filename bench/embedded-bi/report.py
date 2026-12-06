"""Turns a results file into a summary table (Markdown and CSV) and a chart (SVG and PNG)."""

import collections
import csv
import json
import math
import pathlib
import statistics


def median(values):
    values = [v for v in values if v is not None and not math.isnan(v)]
    return statistics.median(values) if values else math.nan


def spread(values):
    values = [v for v in values if v is not None and not math.isnan(v)]
    return (min(values), max(values)) if values else (math.nan, math.nan)


def pairs(items):
    out = {}
    for item in items:
        key, _, value = item.rpartition("=")
        out[key] = value
    return out


def summarize(cells, rates):
    groups = collections.defaultdict(list)
    for cell in cells:
        groups[(cell["target"], cell["viewers"])].append(cell)
    rows = []
    for (target, viewers), runs in sorted(groups.items()):
        qps = [r["qps"] for r in runs]
        fixed, _, per_query = rates.get(target, "").partition("+")
        row = {
            "target": target,
            "viewers": viewers,
            "runs": len(runs),
            "qps": median(qps),
            "qps_min": spread(qps)[0],
            "qps_max": spread(qps)[1],
            "p50_ms": median([r["p50_ms"] for r in runs]),
            "p95_ms": median([r["p95_ms"] for r in runs]),
            "p95_min": spread([r["p95_ms"] for r in runs])[0],
            "p95_max": spread([r["p95_ms"] for r in runs])[1],
            "p99_ms": median([r["p99_ms"] for r in runs]),
            "requests": sum(r["requests"] for r in runs),
            "errors": sum(r["errors"] for r in runs),
            "viewers_lost": sum(r.get("connect_errors", 0) + r.get("dropped_viewers", 0) for r in runs),
            "attempts_per_s": median([r["requests"] / r["duration_s"] for r in runs]),
            "error_codes": dict(sum((collections.Counter(r["error_codes"]) for r in runs), collections.Counter())),
            "server_cores": median([r.get("server_cores_mean") for r in runs]),
            "server_rss_mb": max((r.get("server_rss_mb_max") or 0) for r in runs) or None,
            "generator_cores": median([r.get("generator_cores_mean") for r in runs]),
            "load1": median([r.get("load1_mean") for r in runs]),
        }
        row["dollars_per_hour"] = (float(fixed) + float(per_query or 0) * row["attempts_per_s"] * 3600) if fixed else None
        row["error_rate"] = row["errors"] / row["requests"] if row["requests"] else math.nan
        row["queries_per_dollar"] = row["qps"] * 3600 / row["dollars_per_hour"] if row["dollars_per_hour"] else None
        rows.append(row)
    return rows


def fmt(value, digits=0):
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "n/a"
    return f"{value:,.{digits}f}"


def markdown(rows, names):
    lines = [
        "| System | Viewers | QPS (median, range) | p50 ms | p95 ms (median, range) | p99 ms | Statement errors | Viewers lost | Superheavy CPU cores / RSS MB | Queries per dollar |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in rows:
        resources = f"{fmt(r['server_cores'], 1)} / {fmt(r['server_rss_mb'])}" if r["server_rss_mb"] else "n/a"
        lines.append(
            f"| {names.get(r['target'], r['target'])} | {r['viewers']} | {fmt(r['qps'], 1)} ({fmt(r['qps_min'], 1)}–{fmt(r['qps_max'], 1)}) "
            f"| {fmt(r['p50_ms'])} | {fmt(r['p95_ms'])} ({fmt(r['p95_min'])}–{fmt(r['p95_max'])}) | {fmt(r['p99_ms'])} "
            f"| {r['errors']} / {r['requests']:,} | {r['viewers_lost']} of {r['viewers'] * r['runs']} | {resources} | {fmt(r['queries_per_dollar'])} |"
        )
    return "\n".join(lines) + "\n"


def chart(rows, names, out: pathlib.Path):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.size": 10, "svg.fonttype": "none", "axes.spines.top": False, "axes.spines.right": False})
    targets = list(dict.fromkeys(r["target"] for r in rows))
    figure, axes = plt.subplots(1, 3, figsize=(15, 4.6), constrained_layout=True)
    panels = (
        ("qps", "Throughput (queries per second)", False),
        ("p95_ms", "p95 latency (ms, log scale)", True),
        ("queries_per_dollar", "Queries per dollar (log scale)", True),
    )
    for axis, (key, title, log) in zip(axes, panels):
        for target in targets:
            points = [(r["viewers"], r[key]) for r in rows if r["target"] == target and r[key] is not None and not math.isnan(r[key])]
            if not points:
                continue
            xs, ys = zip(*points)
            axis.plot(xs, ys, marker="o", linewidth=2, label=names.get(target, target))
        axis.set_title(title)
        axis.set_xlabel("Concurrent viewers")
        axis.set_xticks(sorted({r["viewers"] for r in rows}))
        axis.grid(True, alpha=0.3)
        if log:
            axis.set_yscale("log")
    axes[0].legend(loc="best", fontsize=9)
    figure.suptitle("Embedded analytics dashboard: 8 tiles, 500 tenants, 20M orders (median of runs)")
    figure.savefig(out.with_suffix(".svg"))
    figure.savefig(out.with_suffix(".png"), dpi=160)


def main(args) -> int:
    cells = [json.loads(line) for line in pathlib.Path(args.results).read_text().splitlines() if line.strip()]
    rates = pairs(args.rate)
    names = pairs(getattr(args, "name", []) or [])
    rows = summarize(cells, rates)
    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.with_suffix(".md").write_text(markdown(rows, names))
    with out.with_suffix(".csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    chart(rows, names, out)
    print(out.with_suffix(".md").read_text())
    return 0
