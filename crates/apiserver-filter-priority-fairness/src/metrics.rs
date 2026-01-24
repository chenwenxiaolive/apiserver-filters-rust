//! Metrics for Priority and Fairness.
//!
//! This module provides simple metrics for tracking APF (API Priority and Fairness)
//! behavior including request execution, waiting, dropping, and work estimation.
//! Uses atomic counters instead of Prometheus for simplicity.

use crate::watermark::{RequestPhase, RequestWatermark};
use once_cell::sync::Lazy;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

// ============================================================================
// Simple Atomic Counter Metrics
// ============================================================================

/// Simple counter metric.
pub struct Counter {
    value: AtomicU64,
}

impl Counter {
    /// Creates a new counter.
    pub const fn new() -> Self {
        Self {
            value: AtomicU64::new(0),
        }
    }

    /// Increments the counter.
    pub fn inc(&self) {
        self.value.fetch_add(1, Ordering::Relaxed);
    }

    /// Gets the current value.
    #[allow(dead_code)]
    pub fn get(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }
}

/// Simple gauge metric.
pub struct Gauge {
    value: AtomicU64,
}

impl Gauge {
    /// Creates a new gauge.
    pub const fn new() -> Self {
        Self {
            value: AtomicU64::new(0),
        }
    }

    /// Increments the gauge.
    pub fn inc(&self) {
        self.value.fetch_add(1, Ordering::Relaxed);
    }

    /// Decrements the gauge.
    pub fn dec(&self) {
        self.value.fetch_sub(1, Ordering::Relaxed);
    }

    /// Gets the current value.
    #[allow(dead_code)]
    pub fn get(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }
}

// ============================================================================
// Global Counters
// ============================================================================

/// Counter for dropped requests.
static DROPPED_REQUESTS: Counter = Counter::new();

/// Counter for request terminations.
static REQUEST_TERMINATIONS: Counter = Counter::new();

/// Counter for rejected requests.
static REJECTED_REQUESTS: Counter = Counter::new();

/// Gauge for current executing requests.
static CURRENT_EXECUTING: Gauge = Gauge::new();

/// Gauge for current waiting requests.
static CURRENT_WAITING: Gauge = Gauge::new();

// ============================================================================
// Global Watermarks
// ============================================================================

/// Global watermark for executing requests.
pub static EXECUTING_WATERMARK: Lazy<Arc<RequestWatermark>> =
    Lazy::new(|| Arc::new(RequestWatermark::new(RequestPhase::Executing)));

/// Global watermark for waiting requests.
pub static WAITING_WATERMARK: Lazy<Arc<RequestWatermark>> =
    Lazy::new(|| Arc::new(RequestWatermark::new(RequestPhase::Waiting)));

// ============================================================================
// Metric Recording Functions
// ============================================================================

/// Observe work estimated seats for a request.
pub fn observe_work_estimated_seats(priority_level: &str, flow_schema: &str, seats: u64) {
    log::debug!(
        "work estimated seats: priority_level={}, flow_schema={}, seats={}",
        priority_level, flow_schema, seats
    );
}

/// Record a dropped request.
pub fn record_dropped_request(method: &str, uri: &str, component: &str, is_mutating: bool) {
    DROPPED_REQUESTS.inc();

    log::warn!(
        "request dropped due to flow control: method={}, uri={}, component={}, is_mutating={}",
        method, uri, component, is_mutating
    );
}

/// Record request termination.
pub fn record_request_termination(method: &str, uri: &str, component: &str, status_code: u16) {
    REQUEST_TERMINATIONS.inc();

    log::info!(
        "request terminated: method={}, uri={}, component={}, status_code={}",
        method, uri, component, status_code
    );
}

/// Record queue wait duration for a request.
pub fn observe_queue_wait_duration(
    _priority_level: &str,
    _flow_schema: &str,
    _duration: Duration,
) {
    // No-op: histogram not implemented without prometheus
}

/// Record execution duration for a request.
pub fn observe_execution_duration(
    _priority_level: &str,
    _flow_schema: &str,
    _duration: Duration,
) {
    // No-op: histogram not implemented without prometheus
}

/// Record end-to-end latency for a request (waiting + execution).
pub fn observe_e2e_latency(
    _priority_level: &str,
    _flow_schema: &str,
    _duration: Duration,
) {
    // No-op: histogram not implemented without prometheus
}

/// Record dispatch latency for a request.
pub fn observe_dispatch_latency(
    _priority_level: &str,
    _flow_schema: &str,
    _duration: Duration,
) {
    // No-op: histogram not implemented without prometheus
}

/// Record a rejected request.
pub fn record_rejected_request(
    priority_level: &str,
    flow_schema: &str,
    reason: &str,
) {
    REJECTED_REQUESTS.inc();

    log::warn!(
        "request rejected by flow control: priority_level={}, flow_schema={}, reason={}",
        priority_level, flow_schema, reason
    );
}

/// Record queue length when a request arrives.
pub fn observe_queue_length_on_arrival(
    _priority_level: &str,
    _flow_schema: &str,
    _queue_length: usize,
) {
    // No-op: histogram not implemented without prometheus
}

/// Update the current executing request count.
pub fn update_executing_count(_priority_level: &str, _flow_schema: &str, delta: i64) {
    if delta > 0 {
        CURRENT_EXECUTING.inc();
    } else if delta < 0 {
        CURRENT_EXECUTING.dec();
    }
}

/// Update the current waiting request count.
pub fn update_waiting_count(_priority_level: &str, _flow_schema: &str, delta: i64) {
    if delta > 0 {
        CURRENT_WAITING.inc();
    } else if delta < 0 {
        CURRENT_WAITING.dec();
    }
}

// ============================================================================
// Watermark Maintenance
// ============================================================================

/// Start watermark maintenance background task.
pub fn start_watermark_maintenance(
    watermark: Arc<RequestWatermark>,
    mut stop: broadcast::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let interval = Duration::from_secs(1);

        loop {
            tokio::select! {
                _ = tokio::time::sleep(interval) => {
                    // Reset watermarks periodically to track new high watermarks
                    watermark.reset();
                }
                _ = stop.recv() => {
                    break;
                }
            }
        }
    })
}

/// Start all watermark maintenance tasks.
/// This function starts background tasks to periodically reset watermarks.
/// Call this when initializing the APF system.
#[allow(dead_code)]
pub fn start_all_watermark_maintenance(
    stop: broadcast::Sender<()>,
) -> Vec<tokio::task::JoinHandle<()>> {
    vec![
        start_watermark_maintenance(Arc::clone(&EXECUTING_WATERMARK), stop.subscribe()),
        start_watermark_maintenance(Arc::clone(&WAITING_WATERMARK), stop.subscribe()),
    ]
}

// ============================================================================
// Metrics Getters (for testing/debugging)
// ============================================================================

/// Returns the total number of dropped requests.
#[allow(dead_code)]
pub fn get_dropped_requests_count() -> u64 {
    DROPPED_REQUESTS.get()
}

/// Returns the total number of request terminations.
#[allow(dead_code)]
pub fn get_request_terminations_count() -> u64 {
    REQUEST_TERMINATIONS.get()
}

/// Returns the total number of rejected requests.
#[allow(dead_code)]
pub fn get_rejected_requests_count() -> u64 {
    REJECTED_REQUESTS.get()
}

/// Returns the current number of executing requests.
#[allow(dead_code)]
pub fn get_current_executing_count() -> u64 {
    CURRENT_EXECUTING.get()
}

/// Returns the current number of waiting requests.
#[allow(dead_code)]
pub fn get_current_waiting_count() -> u64 {
    CURRENT_WAITING.get()
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_watermark_maintenance() {
        let watermark = Arc::new(RequestWatermark::new(RequestPhase::Executing));
        watermark.record_read_only(10);

        let (stop_tx, _) = broadcast::channel(1);
        let handle = start_watermark_maintenance(Arc::clone(&watermark), stop_tx.subscribe());

        // Wait a bit for the maintenance to run
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Stop the maintenance
        let _ = stop_tx.send(());

        // Wait for task to complete
        let _ = tokio::time::timeout(Duration::from_secs(1), handle).await;
    }

    #[test]
    fn test_observe_work_estimated_seats() {
        // Just verify the function doesn't panic
        observe_work_estimated_seats("workload-high", "service-accounts", 10);
    }

    #[test]
    fn test_record_dropped_request() {
        // Just verify the function doesn't panic
        record_dropped_request("GET", "/api/v1/pods", "apiserver", false);
        record_dropped_request("POST", "/api/v1/pods", "apiserver", true);
    }

    #[test]
    fn test_record_request_termination() {
        // Just verify the function doesn't panic
        record_request_termination("GET", "/api/v1/pods", "apiserver", 200);
        record_request_termination("GET", "/api/v1/pods", "apiserver", 429);
    }

    #[test]
    fn test_observe_durations() {
        // Just verify the functions don't panic
        observe_queue_wait_duration("workload-high", "service-accounts", Duration::from_millis(100));
        observe_execution_duration("workload-high", "service-accounts", Duration::from_secs(1));
    }

    #[test]
    fn test_update_counts() {
        // Just verify the functions don't panic
        update_executing_count("workload-high", "service-accounts", 1);
        update_executing_count("workload-high", "service-accounts", -1);
        update_waiting_count("workload-high", "service-accounts", 1);
        update_waiting_count("workload-high", "service-accounts", -1);
    }

    #[test]
    fn test_observe_e2e_latency() {
        // Just verify the function doesn't panic
        observe_e2e_latency("workload-high", "service-accounts", Duration::from_millis(500));
        observe_e2e_latency("workload-low", "catch-all", Duration::from_secs(5));
    }

    #[test]
    fn test_observe_dispatch_latency() {
        // Just verify the function doesn't panic
        observe_dispatch_latency("workload-high", "service-accounts", Duration::from_micros(100));
        observe_dispatch_latency("workload-low", "catch-all", Duration::from_millis(10));
    }

    #[test]
    fn test_record_rejected_request() {
        // Just verify the function doesn't panic
        record_rejected_request("workload-high", "service-accounts", "queue_full");
        record_rejected_request("workload-low", "catch-all", "timeout");
        record_rejected_request("workload-low", "catch-all", "concurrency_limit");
    }

    #[test]
    fn test_observe_queue_length_on_arrival() {
        // Just verify the function doesn't panic
        observe_queue_length_on_arrival("workload-high", "service-accounts", 0);
        observe_queue_length_on_arrival("workload-low", "catch-all", 50);
        observe_queue_length_on_arrival("workload-low", "catch-all", 100);
    }
}
