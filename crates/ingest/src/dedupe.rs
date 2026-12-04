//! Bounded per-shard event-id deduplication.
//!
//! Each shard has its own mutex and a bounded FIFO of recently seen ids. The
//! mutex is held across the sink append, which serializes concurrent requests
//! for the same shard: two identical ids racing cannot both be appended. The
//! window is deliberately lossy (a recent window, not a permanent set), so an
//! id older than the window may be appended again; events without ids are
//! always at-least-once.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use aggbalancer_core::ShardId;
use tokio::sync::{Mutex, OwnedMutexGuard};

pub(crate) struct ShardDeduper {
    shards: Mutex<HashMap<ShardId, Arc<Mutex<DedupeWindow>>>>,
    capacity: usize,
}

impl ShardDeduper {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            shards: Mutex::new(HashMap::new()),
            capacity,
        }
    }

    /// Lock the dedupe window for one shard, creating it if necessary.
    pub(crate) async fn lock(&self, shard: ShardId) -> OwnedMutexGuard<DedupeWindow> {
        let window = {
            let mut shards = self.shards.lock().await;
            Arc::clone(
                shards
                    .entry(shard)
                    .or_insert_with(|| Arc::new(Mutex::new(DedupeWindow::new(self.capacity)))),
            )
        };
        window.lock_owned().await
    }

    #[allow(dead_code)]
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }
}

pub(crate) struct DedupeWindow {
    capacity: usize,
    order: VecDeque<String>,
    seen: HashSet<String>,
}

impl DedupeWindow {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::new(),
            seen: HashSet::new(),
        }
    }

    pub(crate) fn is_seen(&self, id: &str) -> bool {
        self.seen.contains(id)
    }

    /// Remember an id after its event was appended successfully.
    pub(crate) fn remember(&mut self, id: &str) {
        if self.capacity == 0 {
            return;
        }
        if !self.seen.insert(id.to_owned()) {
            return;
        }
        self.order.push_back(id.to_owned());
        while self.order.len() > self.capacity {
            if let Some(evicted) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        self.seen.len()
    }
}
