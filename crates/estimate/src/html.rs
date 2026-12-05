//! The estimate as one HTML file that loads nothing else.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use superheavy_core::rightsizing::recommendations;

use crate::report::{action_label, percent, share_label, usd, usd_range};
use crate::{
    DAYS_PER_MONTH, Estimate, Inputs, Plan, Range, SHORT_LOOKBACK_DAYS, Share, Tier,
    solo_resume_factor,
};

const TOP: usize = 5;
const HOURS_PER_SCALED_MONTH: f64 = DAYS_PER_MONTH * 24.0;

const STYLE: &str = include_str!("html.css");

/// Text with every character that HTML treats as markup replaced by its character reference,
/// safe inside elements and quoted attribute values.
pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

fn scaled(range: Range, by: f64) -> Range {
    Range {
        low: range.low * by,
        high: range.high * by,
    }
}

fn amount(range: Range) -> String {
    if usd(range.low) == usd(range.high) {
        usd(range.low)
    } else {
        usd_range(range)
    }
}

fn count(value: f64) -> String {
    usd(value.max(0.0)).trim_start_matches('$').to_string()
}

/// The estimate as a single HTML document: styles inline, and no script, link, image, font or
/// frame to fetch, so it opens offline and can be mailed as is. CSV names the file that holds
/// every figure and its formula, when one was written.
pub fn html(inputs: &Inputs, plan: &Plan, estimate: &Estimate, csv: Option<&str>) -> String {
    let price = inputs.price.usd;
    let m = estimate.months_per_window;
    let month = |credits: f64| credits * m * price;
    let net = estimate.net_usd_per_month(price);
    let mut out = String::new();
    let _ = write!(
        out,
        "<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; style-src 'unsafe-inline'\">\n\
         <title>Superheavy savings estimate</title>\n<style>\n{STYLE}</style>\n</head>\n<body>\n<main>\n"
    );

    let _ = writeln!(out, "<header>\n<h1>Superheavy savings estimate</h1>");
    let _ = writeln!(
        out,
        "<p class=\"meta\">Lookback {} to {} UTC ({:.1} days), scaled to a {DAYS_PER_MONTH:.2}-day month. Region {}. Credit price ${price:.2}{}.</p>",
        escape(&inputs.lookback.from),
        escape(&inputs.lookback.to),
        inputs.lookback.days,
        escape(&inputs.region),
        if inputs.price.assumed {
            ", the on-demand Enterprise list price in us-east-1; pass --credit-price with yours"
        } else {
            ""
        }
    );
    if inputs.lookback.days < SHORT_LOOKBACK_DAYS {
        let _ = writeln!(
            out,
            "<p class=\"warning\">Only {:.1} days of history, so every monthly figure is that history scaled {m:.0}x. Run again once the account has a week or more.</p>",
            inputs.lookback.days
        );
    }
    let _ = writeln!(out, "</header>");

    let _ = writeln!(out, "<section id=\"net\">\n<h2>Net savings</h2>");
    let _ = writeln!(
        out,
        "<div class=\"headline\">\n<div><span>A month</span><strong>{}</strong></div>\n<div><span>A year</span><strong>{}</strong></div>\n</div>",
        usd_range(net),
        usd_range(scaled(net, 12.0))
    );
    let sync = estimate.sync_credits_per_month * price;
    let tier = plan
        .tier
        .map_or("no deployment needed".to_string(), |t: Tier| {
            format!(
                "2 x {}, {:.1} GB mirror, AWS us-east-1 on-demand prices",
                t.instance,
                plan.hot_set_bytes as f64 / 1e9
            )
        });
    let lines = [
        (
            "Warehouse time that stops".to_string(),
            scaled(estimate.avoided_compute_range, m * price),
        ),
        (
            "Cloud services: saved, or at the low end the lost daily allowance and sync polling"
                .to_string(),
            scaled(
                Range {
                    low: -estimate.cloud_services_increase_bound,
                    high: estimate.cloud_services_saved,
                },
                m * price,
            ),
        ),
        (
            format!(
                "Sync copies ({:.1} credits a month, {:.1} times at the low end)",
                estimate.sync_credits_per_month + 0.0,
                solo_resume_factor()
            ),
            Range {
                low: -solo_resume_factor() * sync,
                high: -sync,
            },
        ),
        (
            format!("Infrastructure in your cloud ({tier})"),
            Range {
                low: -estimate.infrastructure_usd_per_month,
                high: -estimate.infrastructure_usd_per_month,
            },
        ),
    ];
    let _ = writeln!(
        out,
        "<table>\n<thead><tr><th></th><th class=\"num\">A month</th><th class=\"num\">A year</th></tr></thead>\n<tbody>"
    );
    for (label, value) in lines {
        let _ = writeln!(
            out,
            "<tr><td>{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td></tr>",
            escape(&label),
            amount(value),
            amount(scaled(value, 12.0))
        );
    }
    let _ = writeln!(
        out,
        "</tbody>\n<tfoot><tr><td>Net</td><td class=\"num\">{}</td><td class=\"num\">{}</td></tr></tfoot>\n</table>",
        usd_range(net),
        usd_range(scaled(net, 12.0))
    );
    let _ = writeln!(
        out,
        "<p class=\"note\">The low end takes the least warehouse time that stops, every cloud-services increase and no cloud-services saving, and charges each sync copy a whole resume. Infrastructure leaves out the sync controller, NAT, monitoring and data transfer.</p>\n</section>"
    );

    let read_total: f64 = plan.shares.values().sum();
    let served = plan.shares.get(&Share::Served).copied().unwrap_or(0.0);
    let reads_total: u64 = plan.queries.values().sum();
    let served_reads = plan.queries.get(&Share::Served).copied().unwrap_or(0);
    let reads = |share: &Share| count(plan.queries.get(share).copied().unwrap_or(0) as f64 * m);
    let _ = writeln!(
        out,
        "<section id=\"reads\">\n<h2>Reads answered from the mirror and by Snowflake</h2>"
    );
    let _ = writeln!(
        out,
        "<p>Superheavy answers {} of read spend ({} of reads) from the mirror. The rest goes to Snowflake.</p>",
        percent(served, read_total),
        percent(served_reads as f64, reads_total as f64)
    );
    let width = if read_total > 0.0 {
        (100.0 * served / read_total).clamp(0.0, 100.0)
    } else {
        0.0
    };
    let _ = writeln!(
        out,
        "<div class=\"bar\" role=\"img\" aria-label=\"{} of read spend answered from the mirror\"><div class=\"served\" style=\"width: {width:.1}%\"></div></div>",
        percent(served, read_total)
    );
    let _ = writeln!(
        out,
        "<table>\n<thead><tr><th>Reads</th><th>Answered by</th><th class=\"num\">Reads a month</th><th class=\"num\">Spend a month</th><th class=\"num\">Share</th></tr></thead>\n<tbody>"
    );
    let mut shares: Vec<(&Share, &f64)> = plan.shares.iter().collect();
    shares.sort_by(|a, b| {
        (*b.0 == Share::Served)
            .cmp(&(*a.0 == Share::Served))
            .then(b.1.total_cmp(a.1))
            .then(a.0.cmp(b.0))
    });
    for (share, credits) in shares {
        let _ = writeln!(
            out,
            "<tr><td>{}</td><td>{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td></tr>",
            escape(share_label(*share)),
            if *share == Share::Served {
                "mirror"
            } else {
                "Snowflake"
            },
            reads(share),
            usd(month(*credits)),
            percent(*credits, read_total)
        );
    }
    let _ = writeln!(out, "</tbody>\n</table>");
    let _ = writeln!(
        out,
        "<p class=\"note\">{} successful SELECTs were answered by the result cache or metadata without a warehouse. They cost nothing and are not counted.</p>\n</section>",
        count(inputs.workload.warehouse_free_reads as f64)
    );

    let _ = writeln!(
        out,
        "<section id=\"fallbacks\">\n<h2>Top reasons reads stay on Snowflake</h2>"
    );
    let mut fallbacks: Vec<(&Share, &f64)> = plan
        .shares
        .iter()
        .filter(|(share, credits)| **share != Share::Served && **credits > 0.0)
        .collect();
    fallbacks.sort_by(|a, b| b.1.total_cmp(a.1).then(a.0.cmp(b.0)));
    if fallbacks.is_empty() {
        let _ = writeln!(
            out,
            "<p>None: every attributed read is answered from the mirror.</p>"
        );
    } else {
        let _ = writeln!(out, "<ol>");
        for (share, credits) in fallbacks.iter().take(TOP) {
            let _ = writeln!(
                out,
                "<li><span>{}</span><span class=\"num\">{} a month, {} reads</span></li>",
                escape(share_label(**share)),
                usd(month(**credits)),
                reads(share)
            );
        }
        let _ = writeln!(out, "</ol>");
    }
    let mut constructs: BTreeMap<String, f64> = BTreeMap::new();
    for (name, credits) in &plan.constructs {
        *constructs
            .entry(superheavy_telemetry::construct(name))
            .or_default() += credits;
    }
    let mut constructs: Vec<_> = constructs.into_iter().collect();
    constructs.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    if !constructs.is_empty() {
        let _ = writeln!(
            out,
            "<h3>Constructs outside the allowlist, by the read spend they keep on Snowflake</h3>\n<ol>"
        );
        for (name, credits) in constructs.iter().take(TOP) {
            let _ = writeln!(
                out,
                "<li><span>{}</span><span class=\"num\">{} a month</span></li>",
                escape(name),
                usd(month(*credits))
            );
        }
        let _ = writeln!(
            out,
            "</ol>\n<p class=\"note\">A function that is not a Snowflake built-in, such as a user-defined function, is listed as function other.</p>"
        );
    }
    let _ = writeln!(out, "</section>");

    let served_per_month = served_reads as f64 * m;
    let _ = writeln!(
        out,
        "<section id=\"headroom\">\n<h2>Embedded BI headroom</h2>"
    );
    let _ = writeln!(
        out,
        "<p>The mirror takes {} reads a month, {:.1} an hour on average over the lookback. None of them waits for a Snowflake warehouse to resume or for a cluster to free up.</p>",
        count(served_per_month),
        served_per_month / HOURS_PER_SCALED_MONTH
    );
    let recommended = recommendations(&estimate.warehouses);
    if recommended.is_empty() {
        let _ = writeln!(
            out,
            "<p>No warehouse suspends, shrinks or splits once the served reads move.</p>"
        );
    } else {
        let _ = writeln!(
            out,
            "<table>\n<thead><tr><th>Warehouse</th><th>Once the served reads move</th><th class=\"num\">Saved a month</th></tr></thead>\n<tbody>"
        );
        for r in &recommended {
            let _ = writeln!(
                out,
                "<tr><td>{}</td><td>{}</td><td class=\"num\">{}</td></tr>",
                escape(&r.warehouse),
                escape(&action_label(r.action)),
                usd_range(Range {
                    low: month(r.saves_compute_low),
                    high: month(r.saves_compute_high),
                })
            );
        }
        let _ = writeln!(out, "</tbody>\n</table>");
    }
    let _ = writeln!(
        out,
        "<p class=\"note\">Peak clusters come from a replay of each warehouse's uptime with and without the served reads. Latency is not estimated: the usage logs hold no timing for answers from the mirror.</p>\n</section>"
    );

    let _ = writeln!(out, "<footer>");
    if let Some(csv) = csv {
        let _ = writeln!(out, "<p>Every figure and its formula: {}.</p>", escape(csv));
    }
    let _ = writeln!(
        out,
        "<p>superheavy {}. The estimate runs only read-only queries on the account's usage views. This file holds no SQL text or literal.</p>\n</footer>\n</main>\n</body>\n</html>",
        env!("CARGO_PKG_VERSION")
    );
    out
}
