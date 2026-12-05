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
    /// Credits per hour of the size that ran the stretch.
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
    /// Per second of uptime, but the warehouse ran at more than one size during the window.
    Resized,
}

/// What is known about one warehouse over a window.
#[derive(Clone, Debug, PartialEq)]
pub struct Warehouse {
    pub name: String,
    /// Compute credits the warehouse was billed.
    pub metered_compute: f64,
    /// Compute credits attributed to its queries, which leave out idle time. None where
    /// Snowflake reports no attribution for the warehouse, such as adaptive warehouses.
    pub attributed_compute: Option<f64>,
    pub auto_suspend: AutoSuspend,
    pub billing: Billing,
    pub stretches: Vec<Stretch>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Every query on the warehouse moves off it, so it stops resuming.
    Suspends,
    /// The queries left keep fewer clusters running at once at their peak. Informational: the
    /// replay keeps every query on the cluster it ran on, so no cluster count change is proposed.
    FewerClusters { from: u32, to: u32 },
    /// The served reads split off, and the warehouse runs only for the rest.
    RunsLess,
    /// The other work keeps the warehouse running through the served reads.
    StaysUp,
    /// Without the served reads the other work runs in more, shorter resumes, each billed at
    /// least the resume minimum, so the warehouse bills more.
    CostsMore,
    /// AUTO_SUSPEND is off, so the warehouse bills whatever runs on it.
    NeverSuspends,
    /// No served reads run on the warehouse.
    Unchanged,
    /// The replay does not model the warehouse, for the reason given: it bills some other way,
    /// or it was resized during the window. Nothing is counted as saved.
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
    /// Billed compute with no query running: metered minus attributed, when Snowflake reports
    /// the attribution.
    pub idle_compute: Option<f64>,
    /// The replay's credits with every query, and with the served reads removed, at the
    /// expected suspend delay.
    pub replay_all: f64,
    pub replay_rest: f64,
    /// Replayed uptime the served reads alone keep running, at the expected suspend delay;
    /// negative when the warehouse would bill more without them. Metering the replay does not
    /// explain, such as manual resumes, is held constant.
    pub avoided_compute: f64,
    /// The infimum and supremum of the avoided compute over suspend delays from none to a full
    /// check interval.
    pub avoided_compute_low: f64,
    pub avoided_compute_high: f64,
    /// At least the compute the served reads' removal takes off at any suspend delay, before
    /// any compute it adds elsewhere: the warehouse's whole metered compute, since resumes that
    /// overlap in time still bill their minimums separately.
    pub removed_compute_bound: f64,
    pub verdict: Verdict,
    /// AUTO_SUSPEND was not readable and the default was assumed.
    pub auto_suspend_assumed: bool,
    pub tune: Option<Tune>,
}

/// What a warehouse can do once its served reads move off it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// No other work runs on it, so it stops resuming.
    Suspend,
    /// The work left keeps fewer clusters running at once at its peak.
    Shrink { from: u32, to: u32 },
    /// The served reads split off, and it runs only for the work left.
    Split,
}

/// A warehouse that bills less once its served reads move off it.
#[derive(Clone, Debug, PartialEq)]
pub struct Recommendation {
    pub warehouse: String,
    pub action: Action,
    /// Compute credits saved over the window at the expected suspend delay, and the least and
    /// most over suspend delays from none to a full check interval.
    pub saves_compute: f64,
    pub saves_compute_low: f64,
    pub saves_compute_high: f64,
}

impl Assessment {
    /// The warehouse's right-sizing: whether it suspends, shrinks or splits once its served
    /// reads move off it, and the compute that saves. None when it does none of these or saves
    /// nothing, such as a warehouse whose other work keeps it running.
    pub fn recommendation(&self) -> Option<Recommendation> {
        let action = match self.verdict {
            Verdict::Suspends => Action::Suspend,
            Verdict::FewerClusters { from, to } => Action::Shrink { from, to },
            Verdict::RunsLess => Action::Split,
            _ => return None,
        };
        (self.avoided_compute > 0.0).then(|| Recommendation {
            warehouse: self.name.clone(),
            action,
            saves_compute: self.avoided_compute,
            saves_compute_low: self.avoided_compute_low,
            saves_compute_high: self.avoided_compute_high,
        })
    }
}

/// Every warehouse that suspends, shrinks or splits once its served reads move off it, most
/// saved first.
pub fn recommendations<'a>(
    assessments: impl IntoIterator<Item = &'a Assessment>,
) -> Vec<Recommendation> {
    let mut out: Vec<_> = assessments
        .into_iter()
        .filter_map(Assessment::recommendation)
        .collect();
    out.sort_by(|a, b| {
        b.saves_compute
            .total_cmp(&a.saves_compute)
            .then_with(|| a.warehouse.cmp(&b.warehouse))
    });
    out
}

/// The running segments of each cluster: (cluster, first query start, last query end, rate).
/// A gap of at most SUSPEND_AFTER seconds keeps the cluster running.
fn segments<'a>(
    stretches: impl IntoIterator<Item = &'a Stretch>,
    suspend_after: f64,
) -> Vec<(u32, i64, i64, f64)> {
    let mut clusters: BTreeMap<u32, Vec<&Stretch>> = BTreeMap::new();
    for stretch in stretches {
        clusters.entry(stretch.cluster).or_default().push(stretch);
    }
    let mut out = Vec::new();
    for (cluster, stretches) in clusters.iter_mut() {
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
                    if let Some((start, end, rate)) = previous {
                        out.push((*cluster, start, end, rate));
                    }
                    Some((stretch.start_ms, stretch.end_ms, stretch.credits_per_hour))
                }
            };
        }
        if let Some((start, end, rate)) = running {
            out.push((*cluster, start, end, rate));
        }
    }
    out
}

/// Credits a warehouse bills for STRETCHES when it suspends SUSPEND_AFTER seconds after its
/// last query ends. Each cluster bills separately; a gap of at most SUSPEND_AFTER keeps the
/// cluster running, and every resume bills at least [RESUME_MINIMUM_SECONDS].
pub fn replay<'a>(stretches: impl IntoIterator<Item = &'a Stretch>, suspend_after: f64) -> f64 {
    segments(stretches, suspend_after)
        .iter()
        .map(|&(_, start, end, rate)| billed(start, end, rate, suspend_after))
        .sum()
}

fn billed(start: i64, end: i64, rate: f64, suspend_after: f64) -> f64 {
    let seconds = ((end - start) as f64 / 1000.0 + suspend_after).max(RESUME_MINIMUM_SECONDS);
    seconds * rate / 3600.0
}

/// The most clusters running at once, each staying up SUSPEND_AFTER seconds after its last query.
fn peak_clusters<'a>(stretches: impl IntoIterator<Item = &'a Stretch>, suspend_after: f64) -> u32 {
    let tail = (suspend_after * 1000.0) as i64;
    let mut events: Vec<(i64, i32)> = segments(stretches, suspend_after)
        .iter()
        .flat_map(|&(_, start, end, _)| [(start, 1), (end + tail, -1)])
        .collect();
    events.sort();
    let (mut running, mut peak) = (0i32, 0i32);
    for (_, change) in events {
        running += change;
        peak = peak.max(running);
    }
    peak as u32
}

/// Suspend-after values in [LOW, HIGH] where the replay of ALL or REST can change slope or jump:
/// the ends, each gap between queries (where two runs merge), and each point where a run
/// reaches the resume minimum. Between them both replays are linear, so the extremes of their
/// difference lie at these points or just beside them.
fn breakpoints(all: &[&Stretch], rest: &[&Stretch], low: f64, high: f64) -> Vec<f64> {
    let mut points = vec![low, high];
    for trace in [all, rest] {
        let mut clusters: BTreeMap<u32, Vec<&Stretch>> = BTreeMap::new();
        for stretch in trace {
            clusters.entry(stretch.cluster).or_default().push(stretch);
        }
        for stretches in clusters.values_mut() {
            stretches.sort_by_key(|s| (s.start_ms, s.end_ms));
            let mut end = i64::MIN;
            for stretch in stretches.iter() {
                if end != i64::MIN {
                    let gap = (stretch.start_ms - end) as f64 / 1000.0;
                    if (low..=high).contains(&gap) {
                        points.push(gap);
                    }
                }
                end = end.max(stretch.end_ms);
            }
        }
    }
    points.sort_by(f64::total_cmp);
    points.dedup();
    let mut kinks = Vec::new();
    for pair in points.windows(2) {
        let middle = (pair[0] + pair[1]) / 2.0;
        for trace in [all, rest] {
            for (_, start, end, _) in segments(trace.iter().copied(), middle) {
                let kink = RESUME_MINIMUM_SECONDS - (end - start) as f64 / 1000.0;
                if kink > pair[0] && kink < pair[1] {
                    kinks.push(kink);
                }
            }
        }
    }
    points.extend(kinks);
    let mut candidates: Vec<f64> = points
        .iter()
        .flat_map(|&p| [p - 1e-6, p, p + 1e-6])
        .map(|p| p.clamp(low, high))
        .collect();
    candidates.sort_by(f64::total_cmp);
    candidates.dedup();
    candidates
}

/// What moving the served reads off WAREHOUSE does to its bill, and whether a lower
/// AUTO_SUSPEND would save compute on its own.
///
/// The replay simulates uptime with and without the served reads. Only the replayed uptime the
/// served reads alone keep running counts as avoided, and never more than was metered; metering
/// the replay does not explain stays on the bill.
pub fn assess(warehouse: &Warehouse) -> Assessment {
    let mut assessment = Assessment {
        name: warehouse.name.clone(),
        metered_compute: warehouse.metered_compute,
        idle_compute: warehouse
            .attributed_compute
            .map(|attributed| (warehouse.metered_compute - attributed).max(0.0)),
        replay_all: 0.0,
        replay_rest: 0.0,
        avoided_compute: 0.0,
        avoided_compute_low: 0.0,
        avoided_compute_high: 0.0,
        removed_compute_bound: if warehouse.stretches.iter().any(|s| s.served) {
            warehouse.metered_compute
        } else {
            0.0
        },
        verdict: Verdict::Unchanged,
        auto_suspend_assumed: warehouse.auto_suspend == AutoSuspend::Unknown,
        tune: None,
    };
    if let Billing::Other(kind) = &warehouse.billing {
        assessment.verdict = Verdict::NotModelled(format!("{} warehouse", kind.to_lowercase()));
        return assessment;
    }
    let mut rates = warehouse.stretches.iter().map(|s| s.credits_per_hour);
    let first = rates.next();
    if warehouse.billing == Billing::Resized || rates.any(|rate| Some(rate) != first) {
        assessment.verdict = Verdict::NotModelled("resized during the window".into());
        return assessment;
    }
    let seconds = match warehouse.auto_suspend {
        AutoSuspend::Seconds(seconds) => seconds as f64,
        AutoSuspend::Unknown => DEFAULT_AUTO_SUSPEND_SECONDS as f64,
        AutoSuspend::Never => {
            assessment.verdict = Verdict::NeverSuspends;
            return assessment;
        }
    };
    let all: Vec<&Stretch> = warehouse.stretches.iter().collect();
    let rest: Vec<&Stretch> = warehouse.stretches.iter().filter(|s| !s.served).collect();
    let expected = seconds + SUSPEND_CHECK_DELAY_SECONDS;
    assessment.replay_all = replay(all.iter().copied(), expected);
    assessment.replay_rest = replay(rest.iter().copied(), expected);
    if !assessment.auto_suspend_assumed && seconds > TUNED_AUTO_SUSPEND_SECONDS as f64 {
        let tuned = replay(
            all.iter().copied(),
            TUNED_AUTO_SUSPEND_SECONDS as f64 + SUSPEND_CHECK_DELAY_SECONDS,
        );
        let saves_compute = (assessment.replay_all - tuned).clamp(0.0, warehouse.metered_compute);
        if saves_compute > warehouse.metered_compute * NEGLIGIBLE_SHARE {
            assessment.tune = Some(Tune {
                auto_suspend_seconds: TUNED_AUTO_SUSPEND_SECONDS,
                saves_compute,
            });
        }
    }
    if rest.len() == all.len() {
        return assessment;
    }
    let avoided_at = |suspend_after: f64| {
        (replay(all.iter().copied(), suspend_after) - replay(rest.iter().copied(), suspend_after))
            .min(warehouse.metered_compute)
    };
    assessment.avoided_compute = avoided_at(expected);
    let (mut low, mut high) = (f64::INFINITY, f64::NEG_INFINITY);
    for suspend_after in breakpoints(
        &all,
        &rest,
        seconds,
        seconds + SUSPEND_CHECK_INTERVAL_SECONDS,
    ) {
        let avoided = avoided_at(suspend_after);
        low = low.min(avoided);
        high = high.max(avoided);
    }
    assessment.avoided_compute_low = low;
    assessment.avoided_compute_high = high;
    let peak_all = peak_clusters(all.iter().copied(), expected);
    let peak_rest = peak_clusters(rest.iter().copied(), expected);
    let negligible = warehouse.metered_compute * NEGLIGIBLE_SHARE;
    let saves = assessment.avoided_compute > negligible;
    assessment.verdict = if rest.is_empty() {
        Verdict::Suspends
    } else if assessment.avoided_compute < -negligible {
        Verdict::CostsMore
    } else if saves && peak_rest < peak_all {
        Verdict::FewerClusters {
            from: peak_all,
            to: peak_rest,
        }
    } else if saves {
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
            attributed_compute: Some(4.0),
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
        assert_eq!(a.idle_compute, Some(6.0));
    }

    #[test]
    fn a_warehouse_that_only_runs_served_reads_stops_resuming() {
        let a = assess(&warehouse(
            AutoSuspend::Seconds(60),
            vec![stretch(1, true, 0, 10), stretch(1, true, 1000, 1010)],
        ));
        assert_eq!(a.verdict, Verdict::Suspends);
        approx(a.avoided_compute, 2.0 * 85.0 / 3600.0);
        approx(a.replay_rest, 0.0);
    }

    #[test]
    fn removing_reads_between_batches_removes_their_resumes_only() {
        let a = assess(&Warehouse {
            metered_compute: 0.2,
            ..warehouse(
                AutoSuspend::Seconds(60),
                vec![
                    stretch(1, false, 0, 100),
                    stretch(1, true, 1000, 1010),
                    stretch(1, false, 2000, 2100),
                ],
            )
        });
        let all = (175.0 + 85.0 + 175.0) / 3600.0;
        let rest = (175.0 + 175.0) / 3600.0;
        approx(a.replay_all, all);
        approx(a.replay_rest, rest);
        approx(a.avoided_compute, all - rest);
        approx(a.avoided_compute_low, 70.0 / 3600.0);
        approx(a.avoided_compute_high, 100.0 / 3600.0);
        assert_eq!(a.verdict, Verdict::RunsLess);
    }

    #[test]
    fn served_reads_on_extra_clusters_lower_the_peak() {
        let a = assess(&warehouse(
            AutoSuspend::Seconds(60),
            vec![stretch(1, false, 0, 600), stretch(2, true, 0, 600)],
        ));
        assert_eq!(a.verdict, Verdict::FewerClusters { from: 2, to: 1 });
        approx(a.avoided_compute, 675.0 / 3600.0);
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
        approx(tune.saves_compute, 2.0 * (625.0 - 85.0) / 3600.0);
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
            Verdict::NotModelled("interactive warehouse".into())
        );
        approx(interactive.avoided_compute, 0.0);
    }

    #[test]
    fn metering_the_replay_cannot_explain_is_never_counted_as_saved() {
        let a = assess(&Warehouse {
            metered_compute: 100.0,
            ..warehouse(AutoSuspend::Seconds(60), vec![stretch(1, true, 0, 10)])
        });
        approx(a.avoided_compute_low, 70.0 / 3600.0);
        approx(a.avoided_compute_high, 100.0 / 3600.0);
        assert!(a.avoided_compute <= 100.0 / 3600.0);
    }

    #[test]
    fn the_range_holds_every_suspend_delay_including_where_runs_merge() {
        let stretches = vec![
            stretch(1, false, 0, 12),
            stretch(1, true, 20, 70),
            stretch(1, false, 78, 100),
            stretch(1, false, 115, 147),
            stretch(1, true, 242, 251),
        ];
        let a = assess(&warehouse(AutoSuspend::Seconds(60), stretches.clone()));
        let rest: Vec<&Stretch> = stretches.iter().filter(|s| !s.served).collect();
        let (mut low, mut high) = (f64::INFINITY, 0.0f64);
        for step in 0..=3000 {
            let suspend_after = 60.0 + step as f64 / 100.0;
            let avoided =
                replay(&stretches, suspend_after) - replay(rest.iter().copied(), suspend_after);
            low = low.min(avoided);
            high = high.max(avoided);
        }
        approx(low, 75.0 / 3600.0);
        assert!(
            a.avoided_compute_low <= low + 1e-12,
            "{} > {low}",
            a.avoided_compute_low
        );
        assert!(a.avoided_compute_low >= low - 1e-6);
        assert!(a.avoided_compute_high >= high - 1e-12);
        assert!(a.avoided_compute_high <= high + 1e-6);
    }

    #[test]
    fn clusters_that_never_run_together_are_not_a_shrink() {
        let a = assess(&Warehouse {
            metered_compute: 0.05,
            ..warehouse(
                AutoSuspend::Seconds(60),
                vec![stretch(1, false, 0, 10), stretch(2, true, 300, 310)],
            )
        });
        assert_eq!(a.verdict, Verdict::RunsLess);
    }

    #[test]
    fn a_warehouse_without_attribution_has_no_idle_figure() {
        let a = assess(&Warehouse {
            attributed_compute: None,
            ..warehouse(AutoSuspend::Seconds(60), vec![stretch(1, false, 0, 10)])
        });
        assert_eq!(a.idle_compute, None);
    }

    #[test]
    fn removing_reads_that_bridge_other_work_can_cost_more() {
        let mut stretches = Vec::new();
        for cycle in 0..60 {
            let t = cycle * 52;
            stretches.push(stretch(1, false, t, t + 5));
            stretches.push(stretch(1, true, t + 25, t + 27));
        }
        let rest: Vec<Stretch> = stretches.iter().copied().filter(|s| !s.served).collect();
        let at =
            |suspend_after: f64| replay(&stretches, suspend_after) - replay(&rest, suspend_after);
        let a = assess(&warehouse(AutoSuspend::Seconds(30), stretches.clone()));
        assert!(at(30.0) < 0.0);
        assert!(
            a.avoided_compute_low <= at(30.0) + 1e-12,
            "{}",
            a.avoided_compute_low
        );
        approx(a.avoided_compute, at(45.0));
        assert!(a.avoided_compute < 0.0);
        assert_eq!(a.verdict, Verdict::CostsMore);
    }

    #[test]
    fn the_high_end_is_negative_when_every_delay_costs_more() {
        let stretches = vec![
            stretch(1, false, 0, 1),
            stretch(1, true, 2, 38),
            stretch(1, false, 39, 40),
        ];
        let a = assess(&warehouse(AutoSuspend::Seconds(1), stretches.clone()));
        let rest: Vec<&Stretch> = stretches.iter().filter(|s| !s.served).collect();
        let at = |delay: f64| {
            replay(&stretches, 1.0 + delay) - replay(rest.iter().copied(), 1.0 + delay)
        };
        approx(at(0.0), -60.0 / 3600.0);
        approx(at(30.0), (71.0 - 120.0) / 3600.0);
        approx(a.avoided_compute_low, -60.0 / 3600.0);
        approx(a.avoided_compute_high, (71.0 - 120.0) / 3600.0);
        assert!(a.avoided_compute_high < 0.0);
    }

    #[test]
    fn a_warehouse_resized_during_the_window_is_not_estimated() {
        let mut after_resize = stretch(1, true, 3500, 3520);
        after_resize.credits_per_hour = 2.0;
        let a = assess(&warehouse(
            AutoSuspend::Seconds(60),
            vec![stretch(1, false, 0, 3600), after_resize],
        ));
        assert_eq!(
            a.verdict,
            Verdict::NotModelled("resized during the window".into())
        );
        approx(a.avoided_compute_low, 0.0);
        approx(a.avoided_compute_high, 0.0);
    }

    #[test]
    fn the_range_matches_a_brute_force_sweep_on_random_warehouses() {
        let mut seed: u64 = 0x05ee_d424;
        let mut random = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        for _ in 0..200 {
            let auto_suspend = [1u64, 10, 30, 45, 60, 120][random(6) as usize];
            let rate = [1.0, 2.0, 4.0][random(3) as usize];
            let mut stretches = Vec::new();
            let mut t = 0i64;
            for _ in 0..(2 + random(10)) {
                t += random(120_000) as i64;
                let length = 1 + random(90_000) as i64;
                stretches.push(Stretch {
                    cluster: 1 + random(2) as u32,
                    served: random(2) == 0,
                    start_ms: t,
                    end_ms: t + length,
                    credits_per_hour: rate,
                });
            }
            if !stretches.iter().any(|s| s.served) {
                continue;
            }
            let rest: Vec<&Stretch> = stretches.iter().filter(|s| !s.served).collect();
            let (mut low, mut high) = (f64::INFINITY, f64::NEG_INFINITY);
            for step in 0..=3_000 {
                let suspend_after = auto_suspend as f64 + step as f64 / 100.0;
                let avoided =
                    replay(&stretches, suspend_after) - replay(rest.iter().copied(), suspend_after);
                low = low.min(avoided);
                high = high.max(avoided);
            }
            let a = assess(&Warehouse {
                metered_compute: 1e9,
                ..warehouse(AutoSuspend::Seconds(auto_suspend), stretches)
            });
            assert!(
                a.avoided_compute_low <= low + 1e-9,
                "{} > {low}",
                a.avoided_compute_low
            );
            assert!(
                a.avoided_compute_high >= high - 1e-9,
                "{} < {high}",
                a.avoided_compute_high
            );
            assert!(a.avoided_compute_low >= low - 1e-3 * rate);
            assert!(a.avoided_compute_high <= high + 1e-3 * rate);
        }
    }

    #[test]
    fn the_high_end_is_the_true_maximum_of_an_all_negative_interval() {
        let mut stretches = Vec::new();
        for cycle in 0..60 {
            let t = cycle * 52;
            stretches.push(stretch(1, false, t, t + 5));
            stretches.push(stretch(1, true, t + 10, t + 42));
        }
        let rest: Vec<&Stretch> = stretches.iter().filter(|s| !s.served).collect();
        let mut high = f64::NEG_INFINITY;
        for step in 0..=3_000 {
            let suspend_after = 10.0 + step as f64 / 100.0;
            high = high.max(
                replay(&stretches, suspend_after) - replay(rest.iter().copied(), suspend_after),
            );
        }
        assert!(high < 0.0);
        let a = assess(&Warehouse {
            metered_compute: 100.0,
            ..warehouse(AutoSuspend::Seconds(10), stretches)
        });
        assert!(
            (a.avoided_compute_high - high).abs() < 1e-6,
            "{} vs {high}",
            a.avoided_compute_high
        );
    }

    #[test]
    fn warehouses_the_replay_cannot_model_bound_their_removed_compute_by_what_they_metered() {
        let base = warehouse(
            AutoSuspend::Seconds(60),
            vec![stretch(1, false, 0, 100), stretch(1, true, 500, 510)],
        );
        for billing in [Billing::Resized, Billing::Other("INTERACTIVE".into())] {
            let a = assess(&Warehouse {
                billing: billing.clone(),
                ..base.clone()
            });
            assert!(matches!(a.verdict, Verdict::NotModelled(_)));
            approx(a.avoided_compute_high, 0.0);
            approx(a.removed_compute_bound, 10.0);
            let unserved = assess(&Warehouse {
                billing,
                stretches: vec![stretch(1, false, 0, 100)],
                ..base.clone()
            });
            approx(unserved.removed_compute_bound, 0.0);
        }
        let never = assess(&Warehouse {
            auto_suspend: AutoSuspend::Never,
            ..base
        });
        assert_eq!(never.verdict, Verdict::NeverSuspends);
        approx(never.removed_compute_bound, 10.0);
    }

    #[test]
    fn a_warehouse_marked_resized_is_not_estimated_even_with_one_rate() {
        let a = assess(&Warehouse {
            billing: Billing::Resized,
            ..warehouse(AutoSuspend::Seconds(60), vec![stretch(1, true, 0, 10)])
        });
        assert_eq!(
            a.verdict,
            Verdict::NotModelled("resized during the window".into())
        );
    }

    #[test]
    fn the_removed_compute_bound_covers_overlapping_resume_minimums() {
        let mut stretches = Vec::new();
        for pair in 0..100 {
            let t = pair * 1000;
            stretches.push(stretch(1, true, t, t + 1));
            stretches.push(stretch(1, true, t + 45, t + 46));
        }
        let a = assess(&Warehouse {
            metered_compute: 3.5,
            ..warehouse(AutoSuspend::Seconds(10), stretches.clone())
        });
        approx(a.avoided_compute_low, 200.0 * 60.0 / 3600.0);
        approx(a.avoided_compute_high, 200.0 * 60.0 / 3600.0);
        assert!(a.removed_compute_bound >= a.avoided_compute_high);
        approx(a.removed_compute_bound, 3.5);
    }

    fn named(name: &str, metered_compute: f64, stretches: Vec<Stretch>) -> Assessment {
        assess(&Warehouse {
            name: name.into(),
            metered_compute,
            ..warehouse(AutoSuspend::Seconds(60), stretches)
        })
    }

    #[test]
    fn a_warehouse_running_only_served_reads_is_recommended_to_suspend() {
        let r = named(
            "BI_WH",
            10.0,
            vec![stretch(1, true, 0, 10), stretch(1, true, 1000, 1010)],
        )
        .recommendation()
        .expect("recommendation");
        assert_eq!(r.warehouse, "BI_WH");
        assert_eq!(r.action, Action::Suspend);
        approx(r.saves_compute, 170.0 / 3600.0);
        approx(r.saves_compute_low, 140.0 / 3600.0);
        approx(r.saves_compute_high, 200.0 / 3600.0);
    }

    #[test]
    fn served_reads_between_other_batches_are_a_split() {
        let r = named(
            "BI_WH",
            0.2,
            vec![
                stretch(1, false, 0, 100),
                stretch(1, true, 1000, 1010),
                stretch(1, false, 2000, 2100),
            ],
        )
        .recommendation()
        .expect("recommendation");
        assert_eq!(r.action, Action::Split);
        approx(r.saves_compute, 85.0 / 3600.0);
        approx(r.saves_compute_low, 70.0 / 3600.0);
        approx(r.saves_compute_high, 100.0 / 3600.0);
    }

    #[test]
    fn served_reads_on_their_own_cluster_are_a_shrink() {
        let r = named(
            "BI_WH",
            10.0,
            vec![stretch(1, false, 0, 600), stretch(2, true, 0, 600)],
        )
        .recommendation()
        .expect("recommendation");
        assert_eq!(r.action, Action::Shrink { from: 2, to: 1 });
        approx(r.saves_compute, 675.0 / 3600.0);
    }

    #[test]
    fn a_warehouse_with_writes_is_never_recommended_to_suspend() {
        let busy = named(
            "ETL_WH",
            10.0,
            vec![
                stretch(1, false, 0, 3600),
                stretch(1, true, 100, 200),
                stretch(1, true, 1000, 1100),
            ],
        );
        assert_eq!(busy.verdict, Verdict::StaysUp);
        assert_eq!(busy.recommendation(), None);
        let one_write = named(
            "ETL_WH",
            0.2,
            vec![stretch(1, true, 0, 10), stretch(1, false, 5000, 5001)],
        )
        .recommendation()
        .expect("recommendation");
        assert_eq!(one_write.action, Action::Split);
    }

    #[test]
    fn warehouses_that_save_nothing_get_no_recommendation() {
        let mut costs_more = Vec::new();
        for cycle in 0..60 {
            let t = cycle * 52;
            costs_more.push(stretch(1, false, t, t + 5));
            costs_more.push(stretch(1, true, t + 25, t + 27));
        }
        let assessments = [
            named("UNCHANGED_WH", 10.0, vec![stretch(1, false, 0, 10)]),
            assess(&warehouse(
                AutoSuspend::Never,
                vec![stretch(1, true, 0, 10)],
            )),
            assess(&Warehouse {
                billing: Billing::Other("ADAPTIVE".into()),
                ..warehouse(AutoSuspend::Seconds(60), vec![stretch(1, true, 0, 10)])
            }),
            assess(&warehouse(AutoSuspend::Seconds(30), costs_more)),
            named("UNMETERED_WH", 0.0, vec![stretch(1, true, 0, 10)]),
        ];
        assert_eq!(assessments[3].verdict, Verdict::CostsMore);
        assert_eq!(assessments[4].verdict, Verdict::Suspends);
        for a in &assessments {
            assert_eq!(a.recommendation(), None, "{}", a.name);
        }
        assert!(recommendations(&assessments).is_empty());
    }

    #[test]
    fn recommendations_cover_every_warehouse_that_saves_most_first() {
        let assessments = [
            named(
                "SPLIT_WH",
                0.2,
                vec![
                    stretch(1, false, 0, 100),
                    stretch(1, true, 1000, 1010),
                    stretch(1, false, 2000, 2100),
                ],
            ),
            named("ETL_WH", 10.0, vec![stretch(1, false, 0, 10)]),
            named("B_SUSPEND_WH", 10.0, vec![stretch(1, true, 0, 100)]),
            named("A_SUSPEND_WH", 10.0, vec![stretch(1, true, 0, 100)]),
            named(
                "SHRINK_WH",
                10.0,
                vec![stretch(1, false, 0, 600), stretch(2, true, 0, 600)],
            ),
        ];
        let got: Vec<_> = recommendations(&assessments)
            .into_iter()
            .map(|r| (r.warehouse, r.action))
            .collect();
        assert_eq!(
            got,
            vec![
                ("SHRINK_WH".into(), Action::Shrink { from: 2, to: 1 }),
                ("A_SUSPEND_WH".into(), Action::Suspend),
                ("B_SUSPEND_WH".into(), Action::Suspend),
                ("SPLIT_WH".into(), Action::Split),
            ]
        );
    }
}
