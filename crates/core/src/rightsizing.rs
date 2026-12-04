use std::collections::BTreeMap;

/// Snowflake bills at least this much for each warehouse resume.
pub const RESUME_MINIMUM_SECONDS: f64 = 60.0;

/// Snowflake checks for idle warehouses about every 30 seconds, so a warehouse suspends between
/// 0 and 30 seconds after its AUTO_SUSPEND has elapsed.
pub const SUSPEND_CHECK_INTERVAL_SECONDS: f64 = 30.0;

/// The expected delay: half a check interval.
pub const SUSPEND_CHECK_DELAY_SECONDS: f64 = SUSPEND_CHECK_INTERVAL_SECONDS / 2.0;

/// The AUTO_SUSPEND Snowflake gives a warehouse created without one, assumed for a warehouse
/// whose setting cannot be read.
pub const DEFAULT_AUTO_SUSPEND_SECONDS: u64 = 600;

/// The AUTO_SUSPEND a tuning recommendation proposes.
pub const TUNED_AUTO_SUSPEND_SECONDS: u64 = 60;

/// Saving less than this share of a warehouse's metered compute counts as no change.
pub const NEGLIGIBLE_SHARE: f64 = 0.01;

/// One stretch during which a warehouse cluster ran queries of one class back to back.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Stretch {
    pub cluster: u32,
    /// The queries would move off the warehouse.
    pub served: bool,
    pub start_ms: i64,
    pub end_ms: i64,
    /// Credits per hour of the size that ran the stretch. Only ratios of simulated credits are
    /// used, so any consistent scale works.
    pub credits_per_hour: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutoSuspend {
    Seconds(u64),
    Never,
    /// The setting could not be read; [DEFAULT_AUTO_SUSPEND_SECONDS] is assumed.
    Unknown,
}

/// How the warehouse bills.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Billing {
    /// Per second of uptime with a minimum per resume.
    Uptime,
    /// Any other billing, such as interactive or adaptive warehouses, which the replay does not
    /// model.
    Other(String),
}

/// What is known about one warehouse over a window.
#[derive(Clone, Debug, PartialEq)]
pub struct Warehouse {
    pub name: String,
    /// Compute credits the warehouse was billed.
    pub metered_compute: f64,
    /// Compute credits attributed to its queries, which leave out idle time.
    pub attributed_compute: f64,
    pub auto_suspend: AutoSuspend,
    pub billing: Billing,
    pub stretches: Vec<Stretch>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Every query on the warehouse moves off it, so it stops resuming.
    Suspends,
    /// The queries left need fewer clusters at their peak.
    FewerClusters { from: u32, to: u32 },
    /// The served reads split off, and the warehouse runs only for the rest.
    RunsLess,
    /// The other work keeps the warehouse running through the served reads.
    StaysUp,
    /// AUTO_SUSPEND is off, so the warehouse bills whatever runs on it.
    NeverSuspends,
    /// No served reads run on the warehouse.
    Unchanged,
    /// The warehouse bills in a way the replay does not model; nothing is counted as saved.
    NotModelled(String),
}

/// Lowering AUTO_SUSPEND, which needs nothing but the setting. Only proposed when the current
/// setting is known.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tune {
    pub auto_suspend_seconds: u64,
    /// Compute credits the warehouse would not have billed over the window with the setting.
    pub saves_compute: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Assessment {
    pub name: String,
    pub metered_compute: f64,
    /// Billed compute with no query running: metered minus attributed.
    pub idle_compute: f64,
    /// The replay's credits with every query, and with the served reads removed.
    pub replay_all: f64,
    pub replay_rest: f64,
    /// Metered compute scaled by the share of replayed credits the served reads remove, with
    /// the expected suspend delay.
    pub avoided_compute: f64,
    /// The least and most avoided compute over suspend delays from none to a full check
    /// interval.
    pub avoided_compute_low: f64,
    pub avoided_compute_high: f64,
    pub verdict: Verdict,
    /// AUTO_SUSPEND was not readable and the default was assumed.
    pub auto_suspend_assumed: bool,
    pub tune: Option<Tune>,
}

/// Credits a warehouse bills for STRETCHES when it suspends SUSPEND_AFTER seconds after its
/// last query ends. Each cluster bills separately; a gap shorter than SUSPEND_AFTER keeps the
/// cluster running, and every resume bills at least [RESUME_MINIMUM_SECONDS].
pub fn replay<'a>(stretches: impl IntoIterator<Item = &'a Stretch>, suspend_after: f64) -> f64 {
    let mut clusters: BTreeMap<u32, Vec<&Stretch>> = BTreeMap::new();
    for stretch in stretches {
        clusters.entry(stretch.cluster).or_default().push(stretch);
    }
    let mut credits = 0.0;
    for stretches in clusters.values_mut() {
        stretches.sort_by_key(|s| (s.start_ms, s.end_ms));
        let mut running: Option<(i64, i64, f64)> = None;
        for stretch in stretches.iter() {
            running = match running {
                Some((start, end, rate))
                    if (stretch.start_ms - end) as f64 <= suspend_after * 1000.0 =>
                {
                    Some((
                        start,
                        end.max(stretch.end_ms),
                        rate.max(stretch.credits_per_hour),
                    ))
                }
                previous => {
                    if let Some(segment) = previous {
                        credits += billed(segment, suspend_after);
                    }
                    Some((stretch.start_ms, stretch.end_ms, stretch.credits_per_hour))
                }
            };
        }
        if let Some(segment) = running {
            credits += billed(segment, suspend_after);
        }
    }
    credits
}

fn billed((start, end, rate): (i64, i64, f64), suspend_after: f64) -> f64 {
    let seconds = ((end - start) as f64 / 1000.0 + suspend_after).max(RESUME_MINIMUM_SECONDS);
    seconds * rate / 3600.0
}

/// What moving the served reads off WAREHOUSE does to its bill, and whether a lower
/// AUTO_SUSPEND would save compute on its own.
///
/// The replay simulates uptime with and without the served reads, and the metered compute is
/// scaled by the share the served reads remove, so idle time the replay cannot see is neither
/// counted as saved nor lost.
pub fn assess(warehouse: &Warehouse) -> Assessment {
    let idle_compute = (warehouse.metered_compute - warehouse.attributed_compute).max(0.0);
    let mut assessment = Assessment {
        name: warehouse.name.clone(),
        metered_compute: warehouse.metered_compute,
        idle_compute,
        replay_all: 0.0,
        replay_rest: 0.0,
        avoided_compute: 0.0,
        avoided_compute_low: 0.0,
        avoided_compute_high: 0.0,
        verdict: Verdict::Unchanged,
        auto_suspend_assumed: warehouse.auto_suspend == AutoSuspend::Unknown,
        tune: None,
    };
    if let Billing::Other(kind) = &warehouse.billing {
        assessment.verdict = Verdict::NotModelled(kind.clone());
        return assessment;
    }
    let seconds = match warehouse.auto_suspend {
        AutoSuspend::Seconds(seconds) => seconds,
        AutoSuspend::Unknown => DEFAULT_AUTO_SUSPEND_SECONDS,
        AutoSuspend::Never => {
            assessment.verdict = Verdict::NeverSuspends;
            return assessment;
        }
    };
    let suspend_after = seconds as f64 + SUSPEND_CHECK_DELAY_SECONDS;
    let rest: Vec<&Stretch> = warehouse.stretches.iter().filter(|s| !s.served).collect();
    assessment.replay_all = replay(&warehouse.stretches, suspend_after);
    assessment.replay_rest = replay(rest.iter().copied(), suspend_after);
    let share_of_replay = |credits: f64| {
        if assessment.replay_all > 0.0 {
            (credits / assessment.replay_all).clamp(0.0, 1.0)
        } else {
            1.0
        }
    };
    if !assessment.auto_suspend_assumed && seconds > TUNED_AUTO_SUSPEND_SECONDS {
        let tuned = replay(
            &warehouse.stretches,
            TUNED_AUTO_SUSPEND_SECONDS as f64 + SUSPEND_CHECK_DELAY_SECONDS,
        );
        let saves_compute = warehouse.metered_compute * (1.0 - share_of_replay(tuned));
        if saves_compute > warehouse.metered_compute * NEGLIGIBLE_SHARE {
            assessment.tune = Some(Tune {
                auto_suspend_seconds: TUNED_AUTO_SUSPEND_SECONDS,
                saves_compute,
            });
        }
    }
    if !warehouse.stretches.iter().any(|s| s.served) {
        return assessment;
    }
    assessment.avoided_compute =
        warehouse.metered_compute * (1.0 - share_of_replay(assessment.replay_rest));
    let avoided_at = |delay: f64| {
        let all = replay(&warehouse.stretches, seconds as f64 + delay);
        let rest = replay(rest.iter().copied(), seconds as f64 + delay);
        if all > 0.0 {
            warehouse.metered_compute * (1.0 - (rest / all).clamp(0.0, 1.0))
        } else {
            0.0
        }
    };
    let bounds = [
        assessment.avoided_compute,
        avoided_at(0.0),
        avoided_at(SUSPEND_CHECK_INTERVAL_SECONDS),
    ];
    assessment.avoided_compute_low = bounds.iter().copied().fold(f64::INFINITY, f64::min);
    assessment.avoided_compute_high = bounds.iter().copied().fold(0.0, f64::max);
    let peak = |stretches: &mut dyn Iterator<Item = &Stretch>| {
        stretches.map(|s| s.cluster).max().unwrap_or(0)
    };
    let clusters_all = peak(&mut warehouse.stretches.iter());
    let clusters_rest = peak(&mut rest.iter().copied());
    assessment.verdict = if rest.is_empty() {
        Verdict::Suspends
    } else if clusters_rest < clusters_all {
        Verdict::FewerClusters {
            from: clusters_all,
            to: clusters_rest,
        }
    } else if assessment.avoided_compute > warehouse.metered_compute * NEGLIGIBLE_SHARE {
        Verdict::RunsLess
    } else {
        Verdict::StaysUp
    };
    assessment
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1000;

    fn stretch(cluster: u32, served: bool, start: i64, end: i64) -> Stretch {
        Stretch {
            cluster,
            served,
            start_ms: start * S,
            end_ms: end * S,
            credits_per_hour: 1.0,
        }
    }

    fn warehouse(auto_suspend: AutoSuspend, stretches: Vec<Stretch>) -> Warehouse {
        Warehouse {
            name: "BI_WH".into(),
            metered_compute: 10.0,
            attributed_compute: 4.0,
            auto_suspend,
            billing: Billing::Uptime,
            stretches,
        }
    }

    fn approx(a: f64, b: f64) {
        assert!((a - b).abs() < 1e-9, "{a} != {b}");
    }

    #[test]
    fn one_short_query_bills_its_run_plus_the_suspend_delay_or_the_minimum() {
        approx(replay(&[stretch(1, false, 0, 10)], 75.0), 85.0 / 3600.0);
        approx(replay(&[stretch(1, false, 0, 10)], 15.0), 60.0 / 3600.0);
    }

    #[test]
    fn a_gap_shorter_than_the_suspend_delay_keeps_the_cluster_running() {
        let stretches = [stretch(1, false, 0, 10), stretch(1, false, 40, 50)];
        approx(replay(&stretches, 75.0), (50.0 + 75.0) / 3600.0);
        let apart = [stretch(1, false, 0, 10), stretch(1, false, 200, 210)];
        approx(replay(&apart, 75.0), 2.0 * 85.0 / 3600.0);
    }

    #[test]
    fn clusters_bill_separately_and_a_larger_size_bills_more() {
        let mut large = stretch(2, false, 0, 10);
        large.credits_per_hour = 8.0;
        approx(
            replay(&[stretch(1, false, 0, 10), large], 75.0),
            85.0 / 3600.0 + 8.0 * 85.0 / 3600.0,
        );
    }

    #[test]
    fn reads_inside_other_work_save_nothing_on_a_shared_warehouse() {
        let shared = warehouse(
            AutoSuspend::Seconds(60),
            vec![
                stretch(1, false, 0, 3600),
                stretch(1, true, 100, 200),
                stretch(1, true, 1000, 1100),
            ],
        );
        let a = assess(&shared);
        approx(a.avoided_compute, 0.0);
        assert_eq!(a.verdict, Verdict::StaysUp);
        approx(a.idle_compute, 6.0);
    }

    #[test]
    fn a_warehouse_that_only_runs_served_reads_stops_resuming() {
        let a = assess(&warehouse(
            AutoSuspend::Seconds(60),
            vec![stretch(1, true, 0, 10), stretch(1, true, 1000, 1010)],
        ));
        assert_eq!(a.verdict, Verdict::Suspends);
        approx(a.avoided_compute, 10.0);
        approx(a.replay_rest, 0.0);
    }

    #[test]
    fn removing_reads_between_batches_removes_their_resumes_only() {
        let a = assess(&warehouse(
            AutoSuspend::Seconds(60),
            vec![
                stretch(1, false, 0, 100),
                stretch(1, true, 1000, 1010),
                stretch(1, false, 2000, 2100),
            ],
        ));
        let all = (175.0 + 85.0 + 175.0) / 3600.0;
        let rest = (175.0 + 175.0) / 3600.0;
        approx(a.replay_all, all);
        approx(a.replay_rest, rest);
        approx(a.avoided_compute, 10.0 * (1.0 - rest / all));
        approx(a.avoided_compute_low, 10.0 * (1.0 - 320.0 / 390.0));
        approx(a.avoided_compute_high, 10.0 * (1.0 - 380.0 / 480.0));
        assert_eq!(a.verdict, Verdict::RunsLess);
    }

    #[test]
    fn served_reads_on_extra_clusters_lower_the_peak() {
        let a = assess(&warehouse(
            AutoSuspend::Seconds(60),
            vec![stretch(1, false, 0, 600), stretch(2, true, 0, 600)],
        ));
        assert_eq!(a.verdict, Verdict::FewerClusters { from: 2, to: 1 });
        approx(a.avoided_compute, 5.0);
    }

    #[test]
    fn an_unreadable_auto_suspend_assumes_the_default_and_says_so() {
        let a = assess(&warehouse(
            AutoSuspend::Unknown,
            vec![stretch(1, false, 0, 10), stretch(1, true, 300, 310)],
        ));
        assert!(a.auto_suspend_assumed);
        assert_eq!(a.tune, None);
        approx(a.replay_all, (310.0 + 615.0) / 3600.0);
        approx(a.replay_rest, 625.0 / 3600.0);
    }

    #[test]
    fn a_lower_auto_suspend_is_recommended_when_it_cuts_idle_tails() {
        let a = assess(&warehouse(
            AutoSuspend::Seconds(600),
            vec![stretch(1, false, 0, 10), stretch(1, false, 3600, 3610)],
        ));
        let tune = a.tune.expect("tune");
        assert_eq!(tune.auto_suspend_seconds, 60);
        approx(tune.saves_compute, 10.0 * (1.0 - 85.0 / 625.0));
        assert_eq!(a.verdict, Verdict::Unchanged);
        assert!(
            assess(&warehouse(
                AutoSuspend::Seconds(60),
                vec![stretch(1, false, 0, 10)]
            ))
            .tune
            .is_none()
        );
    }

    #[test]
    fn warehouses_the_replay_cannot_model_save_nothing() {
        let never = assess(&warehouse(
            AutoSuspend::Never,
            vec![stretch(1, true, 0, 10)],
        ));
        assert_eq!(never.verdict, Verdict::NeverSuspends);
        approx(never.avoided_compute, 0.0);
        let interactive = assess(&Warehouse {
            billing: Billing::Other("INTERACTIVE".into()),
            ..warehouse(AutoSuspend::Seconds(3600), vec![stretch(1, true, 0, 10)])
        });
        assert_eq!(
            interactive.verdict,
            Verdict::NotModelled("INTERACTIVE".into())
        );
        approx(interactive.avoided_compute, 0.0);
    }
}
