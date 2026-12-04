use superheavy_core::rightsizing::{AutoSuspend, Billing, Stretch, Warehouse, assess, replay};

fn s(served: bool, start: i64, end: i64) -> Stretch {
    Stretch {
        cluster: 1,
        served,
        start_ms: start * 1000,
        end_ms: end * 1000,
        credits_per_hour: 1.0,
    }
}

#[test]
fn removed_compute_bound_covers_the_removal_at_every_suspend_delay() {
    for stretches in [
        vec![s(true, 0, 1), s(true, 20, 21), s(false, 5000, 5010)],
        vec![
            s(false, 0, 1),
            s(true, 40, 41),
            s(true, 59, 60),
            s(false, 5000, 5010),
        ],
    ] {
        let rest: Vec<Stretch> = stretches.iter().copied().filter(|x| !x.served).collect();
        for step in 0..=60 {
            let delay = 15.0 + step as f64 / 2.0;
            let metered = replay(&stretches, delay);
            let removed = replay(&stretches, delay) - replay(&rest, delay);
            let a = assess(&Warehouse {
                name: "W".into(),
                metered_compute: metered,
                attributed_compute: Some(0.0),
                auto_suspend: AutoSuspend::Seconds(15),
                billing: Billing::Uptime,
                stretches: stretches.clone(),
            });
            assert!(
                a.removed_compute_bound >= removed - 1e-12,
                "delay {delay}: bound {} < removal {removed}",
                a.removed_compute_bound
            );
        }
    }
}
