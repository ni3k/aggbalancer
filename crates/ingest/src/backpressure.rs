//! Bounded in-flight request accounting.
//!
//! Admission uses two counters, requests and bytes. Exhausting either returns a
//! retryable [`crate::IngestError::Backpressure`] *before* parsing or touching
//! the sink, so an overloaded node never drops an accepted event.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A snapshot of the admission counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GateStats {
    pub in_flight_requests: usize,
    pub in_flight_bytes: usize,
    pub max_requests: usize,
    pub max_bytes: usize,
}

pub(crate) struct Gate {
    max_requests: usize,
    max_bytes: usize,
    requests: AtomicUsize,
    bytes: AtomicUsize,
}

impl Gate {
    pub(crate) fn new(max_requests: usize, max_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            max_requests,
            max_bytes,
            requests: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
        })
    }

    pub(crate) fn try_acquire(self: &Arc<Self>, bytes: usize) -> Option<GatePermit> {
        if !reserve(&self.bytes, bytes, self.max_bytes) {
            return None;
        }
        if !reserve(&self.requests, 1, self.max_requests) {
            self.bytes.fetch_sub(bytes, Ordering::AcqRel);
            return None;
        }
        Some(GatePermit {
            gate: Arc::clone(self),
            bytes,
        })
    }

    pub(crate) fn stats(&self) -> GateStats {
        GateStats {
            in_flight_requests: self.requests.load(Ordering::Acquire),
            in_flight_bytes: self.bytes.load(Ordering::Acquire),
            max_requests: self.max_requests,
            max_bytes: self.max_bytes,
        }
    }
}

/// RAII permit released when the request future is dropped or completes.
pub(crate) struct GatePermit {
    gate: Arc<Gate>,
    bytes: usize,
}

impl Drop for GatePermit {
    fn drop(&mut self) {
        self.gate.bytes.fetch_sub(self.bytes, Ordering::AcqRel);
        self.gate.requests.fetch_sub(1, Ordering::AcqRel);
    }
}

fn reserve(counter: &AtomicUsize, amount: usize, maximum: usize) -> bool {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let next = match current.checked_add(amount) {
            Some(next) if next <= maximum => next,
            _ => return false,
        };
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => current = actual,
        }
    }
}
