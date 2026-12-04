//! The estimate's telemetry event.

use std::collections::{BTreeMap, BTreeSet};

use superheavy_snowflake::account_usage::Exclusion;

use crate::{Estimate, Inputs, Plan, Share};

const CONSTRUCTS: usize = 20;

fn share_label(share: Share) -> &'static str {
    match share {
        Share::Policy => "policy",
        Share::NotBaseTable => "not_base_table",
        Share::Construct => "construct",
        Share::Unlisted => "unlisted",
        Share::TooLarge => "too_large",
        Share::BelowRatio => "below_ratio",
        Share::Served => "served",
    }
}

/// The figures of one finished estimate, as sent. AUTH and STAGE_MS come from the run.
pub fn event(
    inputs: &Inputs,
    plan: &Plan,
    estimate: &Estimate,
    auth: &'static str,
    stage_ms: BTreeMap<&'static str, u64>,
) -> superheavy_telemetry::Estimate {
    let price = inputs.price.usd;
    let spend = estimate.per_month(estimate.spend.total()) * price;
    let net = estimate.net_usd_per_month(price);
    let percent_of_spend = |usd: f64| {
        if spend > 0.0 {
            usd / spend * 100.0
        } else {
            0.0
        }
    };
    let read_total: f64 = plan.shares.values().sum();

    let mut families_using: BTreeMap<&str, u64> = BTreeMap::new();
    for read in &inputs.families {
        for exclusion in &read.exclusions {
            if let Exclusion::Construct(name) = exclusion {
                *families_using.entry(name).or_default() += 1;
            }
        }
    }
    let mut costliest: Vec<(&String, &f64)> = plan.constructs.iter().collect();
    costliest.sort_by(|a, b| b.1.total_cmp(a.1).then(a.0.cmp(b.0)));
    let mut constructs: BTreeMap<String, u64> = BTreeMap::new();
    for (name, _) in costliest.into_iter().take(CONSTRUCTS) {
        *constructs
            .entry(superheavy_telemetry::construct(name))
            .or_default() += families_using.get(name.as_str()).copied().unwrap_or(0);
    }

    let (snowflake_cloud, snowflake_region) = superheavy_telemetry::region(&inputs.region);
    superheavy_telemetry::Estimate {
        auth,
        stage_ms,
        queries: inputs.families.iter().map(|r| r.family.queries).sum(),
        read_families: inputs.families.len() as u64,
        tables: inputs
            .families
            .iter()
            .flat_map(|r| r.family.tables.iter())
            .collect::<BTreeSet<_>>()
            .len() as u64,
        warehouses: inputs
            .metering
            .warehouses
            .iter()
            .filter(|w| w.compute > 0.0)
            .count() as u64,
        share_pct: plan
            .shares
            .iter()
            .map(|(share, credits)| {
                let pct = if read_total > 0.0 {
                    credits / read_total * 100.0
                } else {
                    0.0
                };
                (share_label(*share), pct)
            })
            .collect(),
        constructs,
        hot_set_bytes: plan.hot_set_bytes,
        spend_usd_per_month: spend,
        net_low_usd_per_month: net.low,
        net_high_usd_per_month: net.high,
        savings_low_pct: percent_of_spend(net.low),
        savings_high_pct: percent_of_spend(net.high),
        credit_price_usd: price,
        credit_price_assumed: inputs.price.assumed,
        commitment: inputs.commitment.is_some(),
        snowflake_cloud,
        snowflake_region,
    }
}
