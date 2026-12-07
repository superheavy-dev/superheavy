use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Whether Snowflake queries go live to Snowflake instead of to the copy. Clones share one
/// switch, so a change is seen by every server holding a clone from their next statement.
#[derive(Clone, Debug, Default)]
pub struct Bypass(Arc<AtomicBool>);

impl Bypass {
    pub fn new(on: bool) -> Self {
        Self(Arc::new(AtomicBool::new(on)))
    }

    pub fn is_on(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    /// Sets the switch and returns whether it was on before.
    pub fn set(&self, on: bool) -> bool {
        self.0.swap(on, Ordering::SeqCst)
    }
}
