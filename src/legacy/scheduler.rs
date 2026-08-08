use crate::legacy::graph::GraphStore;
use std::time::Duration;
use url::Url;

#[derive(Debug, Default, Clone, Copy)]
pub struct Scheduler;

impl Scheduler {
    pub fn select_batch(graph: &GraphStore, now: u64, max_parallel: usize) -> Vec<Url> {
        graph.select_batch(now, max_parallel)
    }

    pub fn sleep_duration(graph: &GraphStore, now: u64) -> Duration {
        match graph.next_wakeup_unix(now) {
            Some(next) if next > now => Duration::from_secs(next - now),
            _ => Duration::from_secs(1),
        }
    }
}
