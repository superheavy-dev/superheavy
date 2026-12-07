use std::time::Duration;

use superheavy_telemetry::{Beat, SyncHeartbeat};

pub(crate) async fn with_heartbeats<T>(
    tables: u64,
    every: Duration,
    heartbeat: impl Fn(SyncHeartbeat),
    mirror: impl Future<Output = T>,
) -> T {
    let started = tokio::time::Instant::now();
    let beat = |reason| {
        heartbeat(SyncHeartbeat {
            reason,
            uptime_s: started.elapsed().as_secs(),
            tables,
        })
    };
    beat(Beat::Start);
    let daily = async {
        let mut ticks = tokio::time::interval_at(started + every, every);
        loop {
            ticks.tick().await;
            beat(Beat::Daily);
        }
    };
    let outcome = tokio::select! {
        outcome = mirror => outcome,
        _ = daily => unreachable!("heartbeats never end"),
    };
    beat(Beat::Stop);
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn beats_of<T>(mirror: impl Future<Output = T>) -> (T, Vec<(Beat, u64, u64)>) {
        let beats = std::cell::RefCell::new(Vec::new());
        let outcome = with_heartbeats(
            3,
            Duration::from_secs(24 * 60 * 60),
            |beat| {
                let event = superheavy_telemetry::Event::SyncHeartbeat(beat.clone());
                assert!(superheavy_telemetry::matches_schema(&event), "{event:?}");
                beats
                    .borrow_mut()
                    .push((beat.reason, beat.uptime_s, beat.tables));
            },
            mirror,
        )
        .await;
        (outcome, beats.into_inner())
    }

    #[tokio::test(start_paused = true)]
    async fn a_running_daemon_beats_when_it_starts_once_a_day_and_when_it_stops() {
        let mirror = async {
            tokio::time::sleep(Duration::from_secs(2 * 86_400 + 3_600)).await;
            7
        };
        let (outcome, beats) = beats_of(mirror).await;
        assert_eq!(outcome, 7);
        assert_eq!(
            beats,
            [
                (Beat::Start, 0, 3),
                (Beat::Daily, 86_400, 3),
                (Beat::Daily, 172_800, 3),
                (Beat::Stop, 176_400, 3),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_daemon_that_fails_at_once_still_beats_its_stop() {
        let mirror = async { Err::<(), _>("store unreachable") };
        let (outcome, beats) = beats_of(mirror).await;
        assert_eq!(outcome, Err("store unreachable"));
        assert_eq!(beats, [(Beat::Start, 0, 3), (Beat::Stop, 0, 3)]);
    }
}
