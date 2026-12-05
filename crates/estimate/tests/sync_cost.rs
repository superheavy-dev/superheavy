use superheavy_core::selection::CostModel;
use superheavy_estimate::{
    AUTO_SUSPEND_SECONDS, COPIES_PER_CYCLE, COPY_IDLE_SECONDS, CreditPrice, copy_overhead_seconds,
    cost_model, solo_resume_factor,
};

const GB: u64 = 1_000_000_000;

fn price() -> CreditPrice {
    CreditPrice {
        usd: 3.0,
        assumed: false,
    }
}

fn approx(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-9, "{a} != {b}");
}

/// A copy alone bills the whole auto-suspend tail and the daemon's own idle time.
#[test]
fn a_copy_alone_pays_the_whole_tail() {
    approx(AUTO_SUSPEND_SECONDS + COPY_IDLE_SECONDS, 70.4);
    approx(copy_overhead_seconds(0), 70.4);
    approx(copy_overhead_seconds(1), 70.4);

    let estimate = cost_model(price(), 1).sync_estimate(GB, 24.0);
    approx(estimate.copies_per_day, 24.0);
    approx(estimate.billed_seconds_per_copy, 70.4);
    approx(estimate.credits_per_day, 24.0 * 70.4 / 3600.0);
}

/// The tail is shared across the copies a resume carries, eight of them at most.
#[test]
fn copies_share_the_tail_up_to_the_copies_a_resume_carries() {
    approx(copy_overhead_seconds(2), 40.4);
    approx(copy_overhead_seconds(3), 30.4);
    approx(copy_overhead_seconds(COPIES_PER_CYCLE), 17.9);
    approx(copy_overhead_seconds(11), 17.9);
    approx(copy_overhead_seconds(500), 17.9);
    approx(copy_overhead_seconds(usize::MAX), 17.9);
}

/// The low end of the net range charges the sync cost as if every copy paid a resume of its own,
/// which is the most the sharing assumption can be wrong by, and it covers a table copied alone.
#[test]
fn the_low_end_charges_a_resume_for_every_copy() {
    assert!(2.0 * copy_overhead_seconds(COPIES_PER_CYCLE) < copy_overhead_seconds(1));
    for tables in 1..=COPIES_PER_CYCLE {
        assert!(
            solo_resume_factor() * copy_overhead_seconds(tables) >= copy_overhead_seconds(1),
            "{tables} tables"
        );
    }
}

/// A copy longer than its share of the cycle bills its own unload time.
#[test]
fn a_copy_longer_than_its_share_bills_its_unload() {
    let unload = 100.0 / 11.0 * 60.0;
    let estimate = cost_model(price(), 1).sync_estimate(100 * GB, 1.0);
    approx(estimate.billed_seconds_per_copy, unload);
    approx(estimate.copies_per_day, 1.0);
    approx(estimate.credits_per_day, unload / 3600.0);

    let shared = cost_model(price(), 11).sync_estimate(100 * GB, 1.0);
    approx(shared.billed_seconds_per_copy, unload);
}

/// Unload time follows the measured 11 GB a minute of table bytes.
#[test]
fn unload_time_follows_the_measured_rate() {
    let estimate = cost_model(price(), 11).sync_estimate(22 * GB, 1.0);
    approx(estimate.billed_seconds_per_copy, 120.0);
    approx(estimate.credits_per_day, 120.0 / 3600.0);
}

/// At most one copy starts per poll.
#[test]
fn copies_are_capped_by_the_poll_interval() {
    approx(
        cost_model(price(), 1)
            .sync_estimate(GB, 100_000.0)
            .copies_per_day,
        1_440.0,
    );
    approx(
        cost_model(price(), 1)
            .sync_estimate(22 * GB, 100_000.0)
            .copies_per_day,
        720.0,
    );
}

/// The model stays finite over the widest inputs its fields admit.
#[test]
fn the_model_is_finite_at_the_widest_inputs() {
    let wide = cost_model(price(), usize::MAX).sync_estimate(u64::MAX, f64::MAX);
    for value in [
        wide.copies_per_day,
        wide.billed_seconds_per_copy,
        wide.credits_per_copy,
        wide.credits_per_day,
    ] {
        assert!(value.is_finite() && value > 0.0, "{wide:?}");
    }
    approx(wide.credits_per_day, 24.0);
    approx(
        cost_model(price(), 1).sync_estimate(0, 0.0).credits_per_day,
        0.0,
    );
}

/// 11 tables wrote 197 times over 4.55 hours while the sync warehouse metered 3560.5 seconds of
/// uptime. Pricing those copies per resume has to land near the metered total; pricing each copy
/// as its own resume does not.
#[test]
fn the_metered_churn_run_is_priced_within_five_percent() {
    const COPIES: [f64; 11] = [
        15.0, 20.0, 21.0, 21.0, 20.0, 19.0, 18.0, 15.0, 14.0, 18.0, 16.0,
    ];
    const HOURS: f64 = 4.55;
    const METERED_SECONDS: f64 = 3_560.5;

    let metered = METERED_SECONDS / HOURS * 24.0 / 3600.0;
    let model = cost_model(price(), COPIES.len());
    let priced: f64 = COPIES
        .iter()
        .map(|copies| {
            model
                .sync_estimate(100_000_000, copies * 24.0 / HOURS)
                .credits_per_day
        })
        .sum();
    assert!(
        (priced - metered).abs() / metered < 0.05,
        "{priced} vs {metered}"
    );

    let per_copy = CostModel {
        resume_minimum_seconds: AUTO_SUSPEND_SECONDS,
        ..model
    };
    let shipped: f64 = COPIES
        .iter()
        .map(|copies| {
            per_copy
                .sync_estimate(100_000_000, copies * 24.0 / HOURS)
                .credits_per_day
        })
        .sum();
    assert!(shipped > 3.0 * metered, "{shipped} vs {metered}");
}
