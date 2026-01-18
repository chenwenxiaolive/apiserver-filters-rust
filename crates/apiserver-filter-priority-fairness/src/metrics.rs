//! Metrics for Priority and Fairness.
//!
//! This module provides Prometheus metrics for tracking APF (API Priority and Fairness)
//! behavior including request execution, waiting, dropping, and work estimation.

use crate::watermark::{RequestPhase, RequestWatermark};
use once_cell::sync::Lazy;
use prometheus::{
    register_histogram_vec, register_int_counter_vec, register_int_gauge_vec, HistogramOpts,
    HistogramVec, IntCounterVec, IntGaugeVec, Opts,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

// ============================================================================
// Prometheus Metrics Definitions
// ============================================================================

/// Counter for dropped requests.
static DROPPED_REQUESTS: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        Opts::new(
            "apiserver_flowcontrol_dropped_requests_total",
            "Number of requests dropped due to flow control"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol"),
        &["method", "request_kind", "reason"]
    )
    .expect("Failed to create dropped_requests counter")
});

/// Counter for request terminations.
static REQUEST_TERMINATIONS: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        Opts::new(
            "apiserver_flowcontrol_request_terminations_total",
            "Number of requests that terminated with a particular status code"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol"),
        &["method", "status_code"]
    )
    .expect("Failed to create request_terminations counter")
});

/// Gauge for current executing requests by priority level.
static CURRENT_EXECUTING: Lazy<IntGaugeVec> = Lazy::new(|| {
    register_int_gauge_vec!(
        Opts::new(
            "apiserver_flowcontrol_current_executing_requests",
            "Current number of requests executing by priority level"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol"),
        &["priority_level", "flow_schema"]
    )
    .expect("Failed to create current_executing gauge")
});

/// Gauge for current waiting requests by priority level.
static CURRENT_WAITING: Lazy<IntGaugeVec> = Lazy::new(|| {
    register_int_gauge_vec!(
        Opts::new(
            "apiserver_flowcontrol_current_waiting_requests",
            "Current number of requests waiting in queue by priority level"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol"),
        &["priority_level", "flow_schema"]
    )
    .expect("Failed to create current_waiting gauge")
});

/// Histogram for work estimated seats.
static WORK_ESTIMATED_SEATS: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        HistogramOpts::new(
            "apiserver_flowcontrol_work_estimated_seats",
            "Histogram of estimated seats for requests"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol")
        .buckets(vec![1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0]),
        &["priority_level", "flow_schema"]
    )
    .expect("Failed to create work_estimated_seats histogram")
});

/// Histogram for request queue wait duration.
static QUEUE_WAIT_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        HistogramOpts::new(
            "apiserver_flowcontrol_request_queue_wait_duration_seconds",
            "Histogram of time requests spent waiting in queue"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol")
        .buckets(vec![0.001, 0.01, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0]),
        &["priority_level", "flow_schema"]
    )
    .expect("Failed to create queue_wait_duration histogram")
});

/// Histogram for request execution duration.
static REQUEST_EXECUTION_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        HistogramOpts::new(
            "apiserver_flowcontrol_request_execution_duration_seconds",
            "Histogram of time requests spent executing"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol")
        .buckets(vec![0.001, 0.01, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0]),
        &["priority_level", "flow_schema"]
    )
    .expect("Failed to create request_execution_duration histogram")
});

/// Histogram for end-to-end request latency (waiting + execution).
static REQUEST_E2E_LATENCY: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        HistogramOpts::new(
            "apiserver_flowcontrol_request_e2e_duration_seconds",
            "Histogram of total end-to-end latency for requests (wait + execution)"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol")
        .buckets(vec![0.001, 0.01, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0]),
        &["priority_level", "flow_schema"]
    )
    .expect("Failed to create request_e2e_latency histogram")
});

/// Histogram for dispatch latency (time from request ready to actual dispatch).
static DISPATCH_LATENCY: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        HistogramOpts::new(
            "apiserver_flowcontrol_dispatch_latency_seconds",
            "Histogram of time from request becoming ready to dispatch"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol")
        .buckets(vec![0.0001, 0.001, 0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0]),
        &["priority_level", "flow_schema"]
    )
    .expect("Failed to create dispatch_latency histogram")
});

/// Counter for rejected requests by reason.
static REJECTED_REQUESTS: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        Opts::new(
            "apiserver_flowcontrol_rejected_requests_total",
            "Number of requests rejected by flow control"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol"),
        &["priority_level", "flow_schema", "reason"]
    )
    .expect("Failed to create rejected_requests counter")
});

/// Histogram for queue length when requests arrive.
static QUEUE_LENGTH_ON_ARRIVAL: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        HistogramOpts::new(
            "apiserver_flowcontrol_queue_length_on_arrival",
            "Histogram of queue length when a request arrives"
        )
        .namespace("apiserver")
        .subsystem("flowcontrol")
        .buckets(vec![0.0, 1.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0]),
        &["priority_level", "flow_schema"]
    )
    .expect("Failed to create queue_length_on_arrival histogram")
});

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
    WORK_ESTIMATED_SEATS
        .with_label_values(&[priority_level, flow_schema])
        .observe(seats as f64);

    tracing::debug!(
        priority_level = %priority_level,
        flow_schema = %flow_schema,
        seats = %seats,
        "work estimated seats"
    );
}

/// Record a dropped request.
pub fn record_dropped_request(method: &str, uri: &str, component: &str, is_mutating: bool) {
    let request_kind = if is_mutating { "mutating" } else { "readonly" };
    DROPPED_REQUESTS
        .with_label_values(&[method, request_kind, "queue_full"])
        .inc();

    tracing::warn!(
        method = %method,
        uri = %uri,
        component = %component,
        is_mutating = %is_mutating,
        "request dropped due to flow control"
    );
}

/// Record request termination.
pub fn record_request_termination(method: &str, uri: &str, component: &str, status_code: u16) {
    REQUEST_TERMINATIONS
        .with_label_values(&[method, &status_code.to_string()])
        .inc();

    tracing::info!(
        method = %method,
        uri = %uri,
        component = %component,
        status_code = %status_code,
        "request terminated"
    );
}

/// Record queue wait duration for a request.
pub fn observe_queue_wait_duration(
    priority_level: &str,
    flow_schema: &str,
    duration: Duration,
) {
    QUEUE_WAIT_DURATION
        .with_label_values(&[priority_level, flow_schema])
        .observe(duration.as_secs_f64());
}

/// Record execution duration for a request.
pub fn observe_execution_duration(
    priority_level: &str,
    flow_schema: &str,
    duration: Duration,
) {
    REQUEST_EXECUTION_DURATION
        .with_label_values(&[priority_level, flow_schema])
        .observe(duration.as_secs_f64());
}

/// Record end-to-end latency for a request (waiting + execution).
pub fn observe_e2e_latency(
    priority_level: &str,
    flow_schema: &str,
    duration: Duration,
) {
    REQUEST_E2E_LATENCY
        .with_label_values(&[priority_level, flow_schema])
        .observe(duration.as_secs_f64());
}

/// Record dispatch latency for a request.
pub fn observe_dispatch_latency(
    priority_level: &str,
    flow_schema: &str,
    duration: Duration,
) {
    DISPATCH_LATENCY
        .with_label_values(&[priority_level, flow_schema])
        .observe(duration.as_secs_f64());
}

/// Record a rejected request.
pub fn record_rejected_request(
    priority_level: &str,
    flow_schema: &str,
    reason: &str,
) {
    REJECTED_REQUESTS
        .with_label_values(&[priority_level, flow_schema, reason])
        .inc();

    tracing::warn!(
        priority_level = %priority_level,
        flow_schema = %flow_schema,
        reason = %reason,
        "request rejected by flow control"
    );
}

/// Record queue length when a request arrives.
pub fn observe_queue_length_on_arrival(
    priority_level: &str,
    flow_schema: &str,
    queue_length: usize,
) {
    QUEUE_LENGTH_ON_ARRIVAL
        .with_label_values(&[priority_level, flow_schema])
        .observe(queue_length as f64);
}

/// Update the current executing request count.
pub fn update_executing_count(priority_level: &str, flow_schema: &str, delta: i64) {
    if delta > 0 {
        CURRENT_EXECUTING
            .with_label_values(&[priority_level, flow_schema])
            .inc();
    } else if delta < 0 {
        CURRENT_EXECUTING
            .with_label_values(&[priority_level, flow_schema])
            .dec();
    }
}

/// Update the current waiting request count.
pub fn update_waiting_count(priority_level: &str, flow_schema: &str, delta: i64) {
    if delta > 0 {
        CURRENT_WAITING
            .with_label_values(&[priority_level, flow_schema])
            .inc();
    } else if delta < 0 {
        CURRENT_WAITING
            .with_label_values(&[priority_level, flow_schema])
            .dec();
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
