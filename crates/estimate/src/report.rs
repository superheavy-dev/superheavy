use std::collections::BTreeMap;
use std::fmt::Write as _;

use superheavy_core::rightsizing::{Action, Assessment, Verdict, recommendations};

use crate::{
    AUTO_SUSPEND_SECONDS, CENSUS_CREDITS, CENSUS_INTERVAL_SECONDS, COPIES_PER_CYCLE,
    COPY_IDLE_SECONDS, COPY_METADATA_CREDITS, DAYS_PER_MONTH, Estimate, Inputs, POLL_CREDITS,
    POLL_CREDITS_PER_EXTRA_SCHEMA, POLL_CREDITS_PER_TABLE, POLL_INTERVAL_SECONDS, Plan, Range,
    SHORT_LOOKBACK_DAYS, Share, Tier, UNLOAD_BYTES_PER_MINUTE, billed_cloud_services,
    copy_overhead_seconds, partial_day, solo_resume_factor,
};

const TOP: usize = 10;

/// One line of the machine-readable output. FORMULA names the other items it is computed from,
/// or the view it is read from, so the file can be recalculated in a spreadsheet.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub section: &'static str,
    pub item: String,
    pub value: f64,
    pub unit: &'static str,
    pub formula: String,
}

fn row(
    section: &'static str,
    item: impl Into<String>,
    value: f64,
    unit: &'static str,
    formula: impl Into<String>,
) -> Row {
    Row {
        section,
        item: item.into(),
        value: value + 0.0,
        unit,
        formula: formula.into(),
    }
}

pub fn share_label(share: Share) -> &'static str {
    match share {
        Share::Policy => "touches a table or data under a row or column policy",
        Share::NotBaseTable => "reads a view or other non-table object, or has no lineage",
        Share::Construct => "uses a construct outside the allowlist",
        Share::Unlisted => "reads a table of unknown size (shared database or dropped)",
        Share::TooLarge => "eligible, but its tables exceed the 500 GB mirror",
        Share::BelowRatio => "eligible, but saves less than twice its sync cost",
        Share::Served => "eligible and recommended",
    }
}

fn verdict_label(verdict: &Verdict) -> String {
    match verdict {
        Verdict::Suspends => "suspends: every query on it moves off".into(),
        Verdict::FewerClusters { from, to } => format!("shrinks: peak clusters {from} to {to}"),
        Verdict::RunsLess => "splits: served reads leave, it runs for the rest".into(),
        Verdict::StaysUp => "stays up: other work keeps it running".into(),
        Verdict::CostsMore => {
            "costs more: without the reads its other work resumes more often".into()
        }
        Verdict::NeverSuspends => "stays up: AUTO_SUSPEND is off".into(),
        Verdict::Unchanged => "unchanged: no served reads".into(),
        Verdict::NotModelled(reason) => format!("not estimated: {reason}"),
    }
}

fn action_key(action: Action) -> &'static str {
    match action {
        Action::Suspend => "suspend",
        Action::Shrink { .. } => "shrink",
        Action::Split => "split",
    }
}

pub(crate) fn action_label(action: Action) -> String {
    match action {
        Action::Suspend => "suspend: every query on it moves off".into(),
        Action::Shrink { from, to } => format!("shrink: peak clusters {from} to {to}"),
        Action::Split => "split: served reads leave, it runs for the rest".into(),
    }
}

/// The ALTER WAREHOUSE statements that apply an assessment's recommendations, for the user to
/// review and run. The estimate never runs them.
pub fn statements(assessment: &Assessment) -> Vec<String> {
    let name = identifier(&assessment.name);
    let mut statements = Vec::new();
    if let Some(tune) = assessment.tune {
        statements.push(format!(
            "ALTER WAREHOUSE {name} SET AUTO_SUSPEND = {};",
            tune.auto_suspend_seconds
        ));
    }
    statements
}

fn identifier(name: &str) -> String {
    let mut chars = name.chars();
    let plain = chars
        .next()
        .is_some_and(|c| c.is_ascii_uppercase() || c == '_')
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_' || c == '$');
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

fn spend_lines(estimate: &Estimate) -> [(&'static str, &'static str, f64, &'static str); 8] {
    let spend = &estimate.spend;
    [
        (
            "reads",
            "Dashboard and agent reads (successful SELECTs)",
            spend.reads,
            "QUERY_ATTRIBUTION_HISTORY compute of successful SELECTs that ran on a warehouse",
        ),
        (
            "other_queries",
            "Other queries (loads, transforms, DML)",
            spend.other_queries,
            "QUERY_ATTRIBUTION_HISTORY compute of every query, minus reads",
        ),
        (
            "reconciliation",
            "Metering vs per-query attribution (edges, lag)",
            spend.reconciliation,
            "WAREHOUSE_METERING_HISTORY credits_attributed_compute_queries minus QUERY_ATTRIBUTION_HISTORY compute, per warehouse that reports attribution",
        ),
        (
            "not_split",
            "Warehouses without an idle split (e.g. adaptive)",
            spend.not_split,
            "credits_used_compute minus QUERY_ATTRIBUTION_HISTORY compute, for warehouses whose credits_attributed_compute_queries is NULL",
        ),
        (
            "idle",
            "Idle warehouse time",
            spend.idle,
            "WAREHOUSE_METERING_HISTORY credits_used_compute minus credits_attributed_compute_queries",
        ),
        (
            "cloud_services",
            "Cloud services above the daily 10% allowance",
            spend.cloud_services,
            "sum over UTC days covered in full of max(0, cloud services - 0.1 x warehouse compute), METERING_HISTORY",
        ),
        (
            "cloud_services_provisional",
            "Cloud services, partly covered last day (estimate)",
            spend.cloud_services_provisional,
            "the same for the last UTC day, which the lookback covers only in part, so its allowance is provisional",
        ),
        (
            "other_services",
            "Serverless and other services",
            spend.other_services,
            "METERING_HISTORY compute of services other than warehouses",
        ),
    ]
}

fn role_spend(inputs: &Inputs) -> Vec<((&str, &str), f64)> {
    let mut by_role: BTreeMap<(&str, &str), f64> = BTreeMap::new();
    for g in &inputs.workload.groups {
        *by_role.entry((&g.role, &g.user)).or_default() += g.compute;
    }
    let mut by_role: Vec<_> = by_role.into_iter().collect();
    by_role.sort_by(|a, b| b.1.total_cmp(&a.1));
    by_role
}

fn day_billed(d: &superheavy_snowflake::account_usage::DayCredits) -> f64 {
    d.warehouse_compute
        + d.other_compute
        + billed_cloud_services(d.cloud_services, d.warehouse_compute)
}

/// Every figure of the estimate as rows.
pub fn rows(inputs: &Inputs, plan: &Plan, estimate: &Estimate) -> Vec<Row> {
    let price = inputs.price.usd;
    let m = estimate.months_per_window;
    let mut rows = vec![
        row(
            "input",
            "lookback_days",
            inputs.lookback.days,
            "days",
            format!("{} to {}", inputs.lookback.from, inputs.lookback.to),
        ),
        row(
            "input",
            "months_per_lookback",
            m,
            "ratio",
            format!("{DAYS_PER_MONTH} / lookback_days"),
        ),
        row(
            "input",
            "credit_price",
            price,
            "USD/credit",
            if inputs.price.assumed {
                "assumed on-demand Enterprise list price, us-east-1"
            } else {
                "given"
            },
        ),
    ];
    let spend = spend_lines(estimate);
    for (item, _, credits, basis) in spend {
        rows.push(row(
            "spend",
            format!("{item}_credits"),
            credits,
            "credits",
            basis,
        ));
        rows.push(row(
            "spend",
            format!("{item}_usd_per_month"),
            credits * m * price,
            "USD/month",
            format!("{item}_credits x months_per_lookback x credit_price"),
        ));
    }
    rows.push(row(
        "spend",
        "total_usd_per_month",
        estimate.spend.total() * m * price,
        "USD/month",
        "sum of the spend lines",
    ));

    for w in &inputs.metering.warehouses {
        rows.push(row(
            "by_warehouse",
            format!("{}.compute_credits", w.warehouse),
            w.compute,
            "credits",
            "WAREHOUSE_METERING_HISTORY credits_used_compute",
        ));
        if let Some(attributed) = w.attributed_compute {
            rows.push(row(
                "by_warehouse",
                format!("{}.idle_credits", w.warehouse),
                w.compute - attributed,
                "credits",
                "credits_used_compute minus credits_attributed_compute_queries",
            ));
        }
        rows.push(row(
            "by_warehouse",
            format!("{}.cloud_services_credits", w.warehouse),
            w.cloud_services,
            "credits",
            "WAREHOUSE_METERING_HISTORY, before the daily allowance",
        ));
    }
    for ((role, user), credits) in role_spend(inputs) {
        rows.push(row(
            "by_role_user",
            format!("{role}/{user}"),
            credits,
            "credits",
            "QUERY_ATTRIBUTION_HISTORY compute of all queries",
        ));
    }
    for d in &inputs.metering.days {
        rows.push(row(
            "by_day",
            format!("{}.billed_credits", d.day),
            day_billed(d),
            "credits",
            "compute + max(0, cloud services - 0.1 x warehouse compute), METERING_HISTORY",
        ));
    }

    let read_total: f64 = plan.shares.values().sum();
    for (share, credits) in &plan.shares {
        rows.push(row(
            "eligibility",
            format!("{share:?}_read_credits"),
            *credits,
            "credits",
            share_label(*share),
        ));
    }
    rows.push(row(
        "eligibility",
        "read_credits_in_families",
        read_total,
        "credits",
        "sum of the share lines",
    ));
    for (construct, credits) in &plan.constructs {
        rows.push(row(
            "constructs",
            construct.clone(),
            *credits,
            "credits",
            "attributed compute of reads using the construct",
        ));
    }

    rows.push(row(
        "plan",
        "mirrored_tables",
        plan.tables.len() as f64,
        "tables",
        "tables of the served families",
    ));
    rows.push(row(
        "plan",
        "hot_set_gb",
        plan.hot_set_bytes as f64 / 1e9,
        "GB",
        "TABLE_STORAGE_METRICS active bytes of the mirrored tables",
    ));
    rows.push(row(
        "plan",
        "sync_credits_per_day",
        plan.sync_credits_per_day,
        "credits/day",
        format!(
            "sum over tables of copies/day x max(bytes / {:.0} GB/min, {COPY_IDLE_SECONDS} s + {AUTO_SUSPEND_SECONDS} s / min(tables, {COPIES_PER_CYCLE})) x 1 credit/hour / 3600",
            UNLOAD_BYTES_PER_MINUTE / 1e9
        ),
    ));
    rows.push(row(
        "plan",
        "daemon_cloud_services_credits_per_day",
        plan.daemon_cloud_services_per_day,
        "credits/day",
        format!(
            "0 when no table is mirrored, else polls/day x ({POLL_CREDITS:e} + {POLL_CREDITS_PER_EXTRA_SCHEMA:e} x (schemas - 1) + {POLL_CREDITS_PER_TABLE:e} x tables) + censuses/day x {CENSUS_CREDITS:e} + copies/day x {COPY_METADATA_CREDITS:e}, with a poll every {POLL_INTERVAL_SECONDS} s and a census every {CENSUS_INTERVAL_SECONDS} s; estimated from one short daemon run"
        ),
    ));

    for a in &estimate.warehouses {
        let name = &a.name;
        rows.push(row(
            "warehouse",
            format!("{name}.metered_compute_credits"),
            a.metered_compute,
            "credits",
            "WAREHOUSE_METERING_HISTORY",
        ));
        rows.push(row(
            "warehouse",
            format!("{name}.replay_all_credits"),
            a.replay_all,
            "credits",
            "uptime replay with every query",
        ));
        rows.push(row(
            "warehouse",
            format!("{name}.replay_rest_credits"),
            a.replay_rest,
            "credits",
            "uptime replay without the served reads",
        ));
        rows.push(row(
            "warehouse",
            format!("{name}.avoided_compute_low_credits"),
            a.avoided_compute_low,
            "credits",
            "least over suspend delays from AUTO_SUSPEND to AUTO_SUSPEND + 30 s of min(metered_compute, replay_all - replay_rest), taken where runs merge or reach the 60 s resume minimum",
        ));
        rows.push(row(
            "warehouse",
            format!("{name}.avoided_compute_high_credits"),
            a.avoided_compute_high,
            "credits",
            "most over suspend delays from AUTO_SUSPEND to AUTO_SUSPEND + 30 s of min(metered_compute, replay_all - replay_rest), taken where runs merge or reach the 60 s resume minimum",
        ));
        if let Some(tune) = a.tune {
            rows.push(row(
                "warehouse",
                format!("{name}.auto_suspend_60_saves_credits"),
                tune.saves_compute,
                "credits",
                "metered x (1 - replay at AUTO_SUSPEND 60 / replay_all)",
            ));
        }
    }

    for r in recommendations(&estimate.warehouses) {
        let key = format!("{}.{}", r.warehouse, action_key(r.action));
        if let Action::Shrink { from, to } = r.action {
            rows.push(row(
                "rightsizing",
                format!("{key}_peak_clusters_before"),
                from.into(),
                "clusters",
                "most clusters running at once in the uptime replay with every query",
            ));
            rows.push(row(
                "rightsizing",
                format!("{key}_peak_clusters_after"),
                to.into(),
                "clusters",
                "most clusters running at once in the uptime replay without the served reads",
            ));
        }
        for (end, credits) in [("low", r.saves_compute_low), ("high", r.saves_compute_high)] {
            rows.push(row(
                "rightsizing",
                format!("{key}_saves_{end}_credits_per_month"),
                estimate.per_month(credits),
                "credits/month",
                format!(
                    "{}.avoided_compute_{end}_credits x months_per_lookback",
                    r.warehouse
                ),
            ));
            rows.push(row(
                "rightsizing",
                format!("{key}_saves_{end}_usd_per_month"),
                estimate.per_month(credits) * price,
                "USD/month",
                format!("{key}_saves_{end}_credits_per_month x credit_price"),
            ));
        }
    }

    let saved = estimate.snowflake_saved_credits_per_month();
    let net = estimate.net_usd_per_month(price);
    let range = estimate.avoided_compute_range;
    rows.extend([
        row("savings", "avoided_compute_low_credits_per_month", estimate.per_month(range.low), "credits/month", "sum of warehouse avoided_compute_low_credits x months_per_lookback"),
        row("savings", "avoided_compute_high_credits_per_month", estimate.per_month(range.high), "credits/month", "sum of warehouse avoided_compute_high_credits x months_per_lookback"),
        row("savings", "cloud_services_saved_credits_per_month", estimate.per_month(estimate.cloud_services_saved), "credits/month", "(billed cloud services before - after) x months_per_lookback; after = sum over days of max(0, cloud services x (1 - served share) + daemon cloud services - 0.1 x (warehouse compute x (1 - avoided share) + sync))"),
        row("savings", "cloud_services_increase_bound_credits_per_month", estimate.per_month(estimate.cloud_services_increase_bound), "credits/month", "sum over UTC days, each bounded on its own, of the cloud-services rise if that day lost min(removed, its compute) and gained the daemon cloud services, where removed is the metered compute of every warehouse with served reads, modelled or not (a bound on what their removal takes off before any it adds elsewhere), x months_per_lookback"),
        row("savings", "sync_credits_per_month", estimate.sync_credits_per_month, "credits/month", format!("sync_credits_per_day x {DAYS_PER_MONTH}")),
        row("savings", "snowflake_saved_low_credits_per_month", saved.low, "credits/month", format!("avoided_compute_low - cloud_services_increase_bound - {} x sync, which is {} s / {} s: every copy paying a whole resume at the low end", solo_resume_factor(), copy_overhead_seconds(1), copy_overhead_seconds(COPIES_PER_CYCLE))),
        row("savings", "snowflake_saved_high_credits_per_month", saved.high, "credits/month", "avoided_compute_high + cloud_services_saved - sync"),
        row("savings", "infrastructure_usd_per_month", estimate.infrastructure_usd_per_month, "USD/month", "instance x 730 h + hot_set_gb x S3 price, us-east-1 on demand"),
        row("savings", "high_availability_usd_per_month", estimate.high_availability_usd_per_month, "USD/month", "(2 x instance + load balancer) x 730 h + hot_set_gb x S3 price, us-east-1 on demand; for comparison, not in net"),
        row("savings", "net_low_usd_per_month", net.low, "USD/month", "snowflake_saved_low x credit_price - infrastructure"),
        row("savings", "net_high_usd_per_month", net.high, "USD/month", "snowflake_saved_high x credit_price - infrastructure"),
    ]);
    if let Some(c) = &estimate.commitment {
        rows.extend([
            row(
                "commitment",
                "monthly_capacity_usd",
                c.monthly_capacity_usd,
                "USD/month",
                "annual commitment / 12",
            ),
            row(
                "commitment",
                "unused_now_usd_per_month",
                c.unused_now_usd_per_month,
                "USD/month",
                "max(0, capacity - total spend)",
            ),
            row(
                "commitment",
                "unused_after_usd_per_month",
                c.unused_after_usd_per_month,
                "USD/month",
                "max(0, capacity - (total spend - snowflake_saved_low x credit_price))",
            ),
            row(
                "commitment",
                "overage_now_usd_per_month",
                c.overage_now_usd_per_month,
                "USD/month",
                "max(0, total spend - capacity)",
            ),
            row(
                "commitment",
                "overage_after_usd_per_month",
                c.overage_after_usd_per_month,
                "USD/month",
                "max(0, spend after - capacity)",
            ),
            row(
                "commitment",
                "freed_capacity_until_end_usd",
                c.freed_capacity_until_end_usd,
                "USD",
                "(unused_after - unused_now) x months left",
            ),
            row(
                "commitment",
                "cash_until_end_usd",
                c.cash_until_end_usd,
                "USD",
                "(overage_now - overage_after - infrastructure) x months left",
            ),
            row(
                "commitment",
                "renewal_usd",
                c.renewal_usd,
                "USD/year",
                "spend after x 12",
            ),
            row(
                "commitment",
                "cash_per_year_at_renewal_usd",
                c.cash_per_year_at_renewal_usd,
                "USD/year",
                "max(commitment, total spend x 12) - renewal - infrastructure x 12",
            ),
        ]);
    }
    rows
}

/// The rows as CSV with a header.
pub fn csv(rows: &[Row]) -> String {
    let field = |value: &str| {
        if value.contains([',', '"', '\n']) {
            format!("\"{}\"", value.replace('"', "\"\""))
        } else {
            value.to_string()
        }
    };
    let mut out = String::from("section,item,value,unit,formula\n");
    for r in rows {
        let _ = writeln!(
            out,
            "{},{},{},{},{}",
            r.section,
            field(&r.item),
            r.value,
            r.unit,
            field(&r.formula)
        );
    }
    out
}

/// The rows as the JSON document --json prints: {"figures": [row, ...]}.
pub fn json(rows: &[Row]) -> String {
    let figures: Vec<_> = rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "section": r.section,
                "item": r.item,
                "value": r.value,
                "unit": r.unit,
                "formula": r.formula,
            })
        })
        .collect();
    serde_json::to_string_pretty(&serde_json::json!({ "figures": figures }))
        .expect("rows serialize")
}

/// Whole dollars with thousands separators; negative amounts keep their sign.
pub fn usd(value: f64) -> String {
    let rounded = value.round();
    let digits = (rounded.abs() as u64).to_string();
    let mut grouped = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(c);
    }
    format!("{}${grouped}", if rounded < 0.0 { "-" } else { "" })
}

pub(crate) fn usd_range(range: Range) -> String {
    format!("{} to {}", usd(range.low), usd(range.high))
}

/// VALUE to DECIMALS places, with halves rounded away from zero as the PDF report rounds them.
pub fn fixed(value: f64, decimals: u8) -> String {
    let scale = 10f64.powi(i32::from(decimals));
    format!(
        "{:.*}",
        usize::from(decimals),
        (value * scale).round() / scale + 0.0
    )
}

pub(crate) fn percent(part: f64, whole: f64) -> String {
    if whole > 0.0 {
        format!("{}%", fixed(100.0 * part / whole, 0))
    } else {
        "-".into()
    }
}

/// The report printed to the terminal.
pub fn text(inputs: &Inputs, plan: &Plan, estimate: &Estimate) -> String {
    let price = inputs.price.usd;
    let m = estimate.months_per_window;
    let month = |credits: f64| usd(credits * m * price);
    let month_range = |low: f64, high: f64| {
        usd_range(Range {
            low: low * m * price,
            high: high * m * price,
        })
    };
    let mut out = String::new();
    let _ = writeln!(out, "Superheavy savings estimate\n");
    let _ = writeln!(
        out,
        "Lookback: {} to {} UTC ({} days), scaled to a {}-day month. Region {}.",
        inputs.lookback.from,
        inputs.lookback.to,
        fixed(inputs.lookback.days, 1),
        fixed(DAYS_PER_MONTH, 2),
        inputs.region
    );
    let _ = writeln!(
        out,
        "The newest 8 hours are left out because the attribution views lag by up to 8 hours."
    );
    if inputs.lookback.days < SHORT_LOOKBACK_DAYS {
        let _ = writeln!(
            out,
            "Warning: only {} days of history, so every monthly figure is that history scaled {}x. Run again once the account has a week or more.",
            fixed(inputs.lookback.days, 1),
            fixed(m, 0)
        );
    }
    let _ = writeln!(
        out,
        "Credit price: ${price:.2}{}.",
        if inputs.price.assumed {
            " (assumed: on-demand Enterprise list price in us-east-1; pass --credit-price with yours)"
        } else {
            ""
        }
    );
    let _ = writeln!(out, "All dollar figures are per month unless marked.\n");

    let total = estimate.spend.total();
    let _ = writeln!(out, "1. Current Snowflake spend");
    for (_, label, credits, _) in spend_lines(estimate) {
        let _ = writeln!(
            out,
            "   {label:<50} {:>12}  {:>4}",
            month(credits),
            percent(credits, total)
        );
    }
    let _ = writeln!(out, "   {:<50} {:>12}", "Total", month(total));
    let _ = writeln!(
        out,
        "   {} successful SELECTs were answered by the result cache or metadata and use no warehouse compute.\n",
        inputs.workload.warehouse_free_reads
    );
    let _ = writeln!(
        out,
        "   Reads by role, user{}:",
        if inputs.workload.tools_visible {
            " and client tool"
        } else {
            ""
        }
    );
    let mut reads: Vec<_> = inputs.workload.groups.iter().filter(|g| g.read).collect();
    reads.sort_by(|a, b| b.compute.total_cmp(&a.compute));
    for g in reads.iter().take(TOP) {
        let tool = g
            .tool
            .as_deref()
            .map(|t| format!(" via {t}"))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "     {:<56} {:>10}  {:>8} queries",
            format!("{} / {}{tool}", g.role, g.user),
            month(g.compute),
            g.queries
        );
    }
    if !inputs.workload.tools_visible {
        let _ = writeln!(
            out,
            "     Client tools need the optional SNOWFLAKE.SECURITY_VIEWER database role."
        );
    }

    let _ = writeln!(out, "\n2. Spend by warehouse, role and day");
    let mut warehouses: Vec<_> = inputs.metering.warehouses.iter().collect();
    warehouses
        .sort_by(|a, b| (b.compute + b.cloud_services).total_cmp(&(a.compute + a.cloud_services)));
    let _ = writeln!(
        out,
        "   {:<32} {:>12} {:>12} {:>16}",
        "Warehouse", "compute", "idle", "cloud services"
    );
    for w in &warehouses {
        let _ = writeln!(
            out,
            "   {:<32} {:>12} {:>12} {:>16}",
            w.warehouse,
            month(w.compute),
            w.attributed_compute
                .map_or("n/a".into(), |attributed| month(w.compute - attributed)),
            month(w.cloud_services)
        );
    }
    let _ = writeln!(
        out,
        "   Cloud services here are before the daily allowance."
    );
    let _ = writeln!(
        out,
        "   Role / user, compute attributed to all their queries:"
    );
    for ((role, user), credits) in role_spend(inputs).iter().take(TOP) {
        let _ = writeln!(
            out,
            "     {:<56} {:>10}",
            format!("{role} / {user}"),
            month(*credits)
        );
    }
    let _ = writeln!(out, "   Billed by day (not scaled to a month):");
    let partial = partial_day(&inputs.lookback);
    for d in &inputs.metering.days {
        let billed = day_billed(d);
        let _ = writeln!(
            out,
            "     {}  {:>10.3} credits  {:>10}{}",
            d.day,
            billed,
            usd(billed * price),
            if partial == Some(d.day.as_str()) {
                "  (partly covered; allowance provisional)"
            } else {
                ""
            }
        );
    }

    let read_total: f64 = plan.shares.values().sum();
    let eligible: f64 = plan
        .shares
        .iter()
        .filter(|(s, _)| s.eligible())
        .map(|(_, c)| c)
        .sum();
    let _ = writeln!(out, "\n3. Eligible share (estimate)");
    let _ = writeln!(
        out,
        "   A read is eligible only if it is a successful SELECT that ran on a warehouse, reads base tables"
    );
    let _ = writeln!(
        out,
        "   only, touches no table or data under a row or column policy, and uses only constructs on a"
    );
    let _ = writeln!(
        out,
        "   conservative allowlist. Served reads are the eligible ones that save at least twice the sync"
    );
    let _ = writeln!(
        out,
        "   cost of their tables while the mirror stays within 500 GB. Reads answered by the result cache"
    );
    let _ = writeln!(out, "   use no warehouse compute and are not counted.");
    for (share, credits) in &plan.shares {
        let _ = writeln!(
            out,
            "   {:<60} {:>10}  {:>4}",
            share_label(*share),
            month(*credits),
            percent(*credits, read_total)
        );
    }
    let _ = writeln!(
        out,
        "   Eligible: {} of {} attributed read spend ({}).",
        month(eligible),
        month(read_total),
        percent(eligible, read_total)
    );
    let mut constructs: Vec<_> = plan.constructs.iter().collect();
    constructs.sort_by(|a, b| b.1.total_cmp(a.1));
    if !constructs.is_empty() {
        let names: Vec<String> = constructs
            .iter()
            .take(5)
            .map(|(c, credits)| format!("{c} ({})", month(**credits)))
            .collect();
        let _ = writeln!(
            out,
            "   Constructs keeping the most read spend on Snowflake: {}.",
            names.join(", ")
        );
    }

    let _ = writeln!(out, "\n4. Net savings (conservative range)");
    let served = plan.shares.get(&Share::Served).copied().unwrap_or(0.0);
    let range = estimate.avoided_compute_range;
    let sync = estimate.sync_credits_per_month * price;
    let tier = plan
        .tier
        .map_or("no deployment needed".to_string(), |t: Tier| {
            format!(
                "1 x {}, {:.1} GB mirror",
                t.instance,
                plan.hot_set_bytes as f64 / 1e9
            )
        });
    for (label, value) in [
        (
            "Served reads, attributed compute".to_string(),
            month(served),
        ),
        (
            format!(
                "Gross: warehouse time that stops ({:.1} to {:.1} X-Small hours)",
                estimate.per_month(range.low),
                estimate.per_month(range.high)
            ),
            month_range(range.low, range.high),
        ),
        (
            "Cloud services saved, net of polling and allowance".to_string(),
            usd_range(Range {
                low: -estimate.cloud_services_increase_bound * m * price,
                high: estimate.cloud_services_saved * m * price,
            }),
        ),
        (
            format!(
                "Minus sync ({:.1} credits of full copies, {:.1} times at the low end)",
                estimate.sync_credits_per_month + 0.0,
                solo_resume_factor()
            ),
            usd_range(Range {
                low: -solo_resume_factor() * sync,
                high: -sync,
            }),
        ),
        (
            format!("Minus infrastructure ({tier})"),
            usd(-estimate.infrastructure_usd_per_month),
        ),
        (
            "Net".to_string(),
            usd_range(estimate.net_usd_per_month(price)),
        ),
    ] {
        let _ = writeln!(out, "   {label:<66} {value:>18}");
    }
    if let Some(t) = plan.tier {
        let label = format!(
            "High availability (2 x {} + load balancer), not in net",
            t.instance
        );
        let value = format!("{}/month", usd(estimate.high_availability_usd_per_month));
        let _ = writeln!(out, "   {label:<66} {value:>18}");
    }
    let _ = writeln!(
        out,
        "   Mirroring {} tables. Infrastructure uses AWS us-east-1 on-demand prices and leaves out the",
        plan.tables.len()
    );
    let _ = writeln!(
        out,
        "   sync controller, NAT, CloudWatch and data transfer."
    );

    let _ = writeln!(out, "\n5. Warehouses");
    let _ = writeln!(
        out,
        "   {:<28} {:>10} {:>10} {:>18}  Outcome",
        "Warehouse", "billed", "idle", "saved"
    );
    let mut assessed: Vec<_> = estimate.warehouses.iter().collect();
    assessed.sort_by(|a, b| {
        b.metered_compute
            .total_cmp(&a.metered_compute)
            .then_with(|| a.name.cmp(&b.name))
    });
    for a in assessed {
        let assumed = if a.auto_suspend_assumed
            && !matches!(a.verdict, Verdict::NotModelled(_) | Verdict::Unchanged)
        {
            " (AUTO_SUSPEND unreadable, 600 s assumed)"
        } else {
            ""
        };
        let _ = writeln!(
            out,
            "   {:<28} {:>10} {:>10} {:>18}  {}{assumed}",
            a.name,
            month(a.metered_compute),
            a.idle_compute.map_or("n/a".into(), month),
            month_range(a.avoided_compute_low, a.avoided_compute_high),
            verdict_label(&a.verdict)
        );
        if let Some(tune) = a.tune {
            let _ = writeln!(
                out,
                "   {:<28} AUTO_SUSPEND 60 on its own would save {}",
                "",
                month(tune.saves_compute)
            );
        }
        for statement in statements(a) {
            let _ = writeln!(out, "   {:<28} {statement}", "");
        }
    }
    let _ = writeln!(
        out,
        "   Idle is billed time with no query running. Statements are for you to review and run; the"
    );
    let _ = writeln!(
        out,
        "   estimate changes nothing. Smaller sizes are not estimated: a size change alters runtimes the"
    );
    let _ = writeln!(out, "   logs cannot predict.");

    let _ = writeln!(
        out,
        "\n6. Warehouse right-sizing once the served reads move"
    );
    let recommended = recommendations(&estimate.warehouses);
    if recommended.is_empty() {
        let _ = writeln!(
            out,
            "   None: no warehouse suspends, shrinks or splits without the served reads."
        );
    } else {
        let _ = writeln!(
            out,
            "   {:<28} {:>18} {:>18}  Action",
            "Warehouse", "credits a month", "saved"
        );
        for r in &recommended {
            let _ = writeln!(
                out,
                "   {:<28} {:>18} {:>18}  {}",
                r.warehouse,
                format!(
                    "{:.2} to {:.2}",
                    estimate.per_month(r.saves_compute_low),
                    estimate.per_month(r.saves_compute_high)
                ),
                month_range(r.saves_compute_low, r.saves_compute_high),
                action_label(r.action)
            );
        }
        let _ = writeln!(
            out,
            "   Estimates: each range spans Snowflake's 0 to 30 s suspend delay, so its low end can be below"
        );
        let _ = writeln!(
            out,
            "   zero. See Warehouses for the full replay of every warehouse."
        );
    }

    if let Some(c) = &estimate.commitment {
        let commitment = inputs.commitment.as_ref().expect("commitment input");
        let _ = writeln!(
            out,
            "\n7. Capacity commitment ({} a year, ends {}, {:.1} months left), at the low end of the savings",
            usd(commitment.annual_usd),
            commitment.end,
            commitment.months_left
        );
        for (label, value) in [
            (
                "Unused capacity now / after cutover",
                format!(
                    "{} / {}",
                    usd(c.unused_now_usd_per_month),
                    usd(c.unused_after_usd_per_month)
                ),
            ),
            (
                "Spend above the commitment now / after",
                format!(
                    "{} / {}",
                    usd(c.overage_now_usd_per_month),
                    usd(c.overage_after_usd_per_month)
                ),
            ),
            (
                "Until the end date: capacity freed but still paid (total)",
                usd(c.freed_capacity_until_end_usd),
            ),
            (
                "Until the end date: change in cash (total)",
                usd(c.cash_until_end_usd),
            ),
            (
                "Renewal sized to spend after cutover (a year)",
                usd(c.renewal_usd),
            ),
            (
                "Cash a year from renewal, after infrastructure",
                usd(c.cash_per_year_at_renewal_usd),
            ),
        ] {
            let _ = writeln!(out, "   {label:<60} {value:>20}");
        }
        let _ = writeln!(
            out,
            "   Rollover of unused capacity and discount-tier changes depend on your contract and are not modelled."
        );
    }
    out
}
