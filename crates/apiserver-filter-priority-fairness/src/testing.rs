//! Testing utilities and mock implementations for Priority and Fairness.

use crate::flowcontrol::{
    FlowControlInterface, FlowSchema, ForgetWatchFunc,
    NoteFn, PriorityLevelConfiguration, QueueNoteFn,
    RequestDigest, WorkEstimatorFn,
};
use crate::work_estimate::WorkEstimate;

use apiserver_filters_core::RequestInfo;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicI32, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// Mock decision types for testing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MockDecision {
    /// Execute immediately without queuing.
    NoQueuingExecute,
    /// Queue then execute.
    QueuingExecute,
    /// Queue then cancel (reject).
    CancelWait,
    /// Reject immediately.
    Reject,
    /// Skip the filter entirely (for long-running requests).
    SkipFilter,
}

/// Default FlowSchema for testing.
pub fn default_flow_schema() -> FlowSchema {
    FlowSchema::new("global-default", "global-default-uid")
}

/// Default PriorityLevelConfiguration for testing.
pub fn default_priority_level() -> PriorityLevelConfiguration {
    PriorityLevelConfiguration::new("global-default", "global-default-uid")
}

/// A fake APF filter for testing.
pub struct FakeApfFilter {
    /// The decision to make for requests.
    pub decision: MockDecision,

    /// Called after a request is enqueued.
    pub post_enqueue: Option<Arc<dyn Fn() + Send + Sync>>,

    /// Called after a request is dequeued.
    pub post_dequeue: Option<Arc<dyn Fn() + Send + Sync>>,

    /// Counter for executed requests.
    pub executed_count: AtomicU32,

    /// Counter for rejected requests.
    pub rejected_count: AtomicU32,
}

impl FakeApfFilter {
    /// Creates a new FakeApfFilter with the given decision.
    pub fn new(decision: MockDecision) -> Self {
        Self {
            decision,
            post_enqueue: None,
            post_dequeue: None,
            executed_count: AtomicU32::new(0),
            rejected_count: AtomicU32::new(0),
        }
    }

    /// Sets the post-enqueue callback.
    pub fn with_post_enqueue<F: Fn() + Send + Sync + 'static>(mut self, f: F) -> Self {
        self.post_enqueue = Some(Arc::new(f));
        self
    }

    /// Sets the post-dequeue callback.
    pub fn with_post_dequeue<F: Fn() + Send + Sync + 'static>(mut self, f: F) -> Self {
        self.post_dequeue = Some(Arc::new(f));
        self
    }

    /// Gets the number of executed requests.
    pub fn get_executed_count(&self) -> u32 {
        self.executed_count.load(Ordering::Relaxed)
    }

    /// Gets the number of rejected requests.
    pub fn get_rejected_count(&self) -> u32 {
        self.rejected_count.load(Ordering::Relaxed)
    }
}

impl FlowControlInterface for FakeApfFilter {
    fn handle(
        &self,
        digest: RequestDigest,
        _deadline: Option<Instant>,
        note_fn: NoteFn,
        _work_estimator: WorkEstimatorFn,
        queue_note_fn: QueueNoteFn,
        execute: Box<dyn FnOnce() + Send>,
    ) -> bool {
        if self.decision == MockDecision::SkipFilter {
            panic!("Handle should not be invoked for SkipFilter decision");
        }

        // Notify classification
        let fs = default_flow_schema();
        let pl = default_priority_level();
        note_fn(&fs, &pl, &digest.user.username);

        match self.decision {
            MockDecision::NoQueuingExecute => {
                self.executed_count.fetch_add(1, Ordering::Relaxed);
                execute();
                true
            }
            MockDecision::QueuingExecute => {
                // Simulate queuing
                queue_note_fn(true);
                if let Some(ref cb) = self.post_enqueue {
                    cb();
                }

                // Simulate dequeuing
                queue_note_fn(false);
                if let Some(ref cb) = self.post_dequeue {
                    cb();
                }

                self.executed_count.fetch_add(1, Ordering::Relaxed);
                execute();
                true
            }
            MockDecision::CancelWait => {
                // Simulate queuing
                queue_note_fn(true);
                if let Some(ref cb) = self.post_enqueue {
                    cb();
                }

                // Simulate dequeuing without executing
                queue_note_fn(false);
                if let Some(ref cb) = self.post_dequeue {
                    cb();
                }

                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                false
            }
            MockDecision::Reject => {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                false
            }
            MockDecision::SkipFilter => {
                unreachable!()
            }
        }
    }

    fn register_watch(&self, _request_info: &RequestInfo) -> Option<ForgetWatchFunc> {
        Some(Box::new(|| {}))
    }
}

/// A fake watch APF filter with capacity control.
pub struct FakeWatchApfFilter {
    /// Current number of in-flight requests.
    inflight: AtomicI32,

    /// Maximum capacity.
    capacity: i32,

    /// Whether to panic before execute.
    pub pre_execute_panic: bool,

    /// Whether to panic after execute.
    pub post_execute_panic: bool,
}

impl FakeWatchApfFilter {
    /// Creates a new FakeWatchApfFilter with the given capacity.
    pub fn new(capacity: i32) -> Self {
        Self {
            inflight: AtomicI32::new(0),
            capacity,
            pre_execute_panic: false,
            post_execute_panic: false,
        }
    }

    /// Gets the current number of in-flight requests.
    pub fn get_inflight(&self) -> i32 {
        self.inflight.load(Ordering::Relaxed)
    }

    /// Waits until all in-flight requests complete.
    pub async fn wait_for_idle(&self) {
        loop {
            if self.inflight.load(Ordering::Relaxed) == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
}

impl FlowControlInterface for FakeWatchApfFilter {
    fn handle(
        &self,
        digest: RequestDigest,
        _deadline: Option<Instant>,
        note_fn: NoteFn,
        _work_estimator: WorkEstimatorFn,
        _queue_note_fn: QueueNoteFn,
        execute: Box<dyn FnOnce() + Send>,
    ) -> bool {
        let fs = default_flow_schema();
        let pl = default_priority_level();
        note_fn(&fs, &pl, &digest.user.username);

        // Try to acquire capacity
        let can_execute = {
            let current = self.inflight.load(Ordering::Relaxed);
            if current < self.capacity {
                self.inflight.fetch_add(1, Ordering::Relaxed);
                true
            } else {
                false
            }
        };

        if !can_execute {
            return false;
        }

        if self.pre_execute_panic {
            panic!("pre-exec-panic");
        }

        execute();

        if self.post_execute_panic {
            panic!("post-exec-panic");
        }

        self.inflight.fetch_sub(1, Ordering::Relaxed);
        true
    }

    fn register_watch(&self, _request_info: &RequestInfo) -> Option<ForgetWatchFunc> {
        Some(Box::new(|| {}))
    }
}

/// A filter that captures request digest for inspection.
pub struct RequestDigestCapturingFilter {
    /// Captured request digest.
    pub captured_digest: Mutex<Option<RequestDigest>>,

    /// Captured work estimate.
    pub captured_work_estimate: Mutex<Option<WorkEstimate>>,
}

impl RequestDigestCapturingFilter {
    /// Creates a new RequestDigestCapturingFilter.
    pub fn new() -> Self {
        Self {
            captured_digest: Mutex::new(None),
            captured_work_estimate: Mutex::new(None),
        }
    }

    /// Gets the captured request digest.
    pub fn get_digest(&self) -> Option<RequestDigest> {
        self.captured_digest.lock().clone()
    }

    /// Gets the captured work estimate.
    pub fn get_work_estimate(&self) -> Option<WorkEstimate> {
        *self.captured_work_estimate.lock()
    }
}

impl Default for RequestDigestCapturingFilter {
    fn default() -> Self {
        Self::new()
    }
}

impl FlowControlInterface for RequestDigestCapturingFilter {
    fn handle(
        &self,
        digest: RequestDigest,
        _deadline: Option<Instant>,
        note_fn: NoteFn,
        work_estimator: WorkEstimatorFn,
        _queue_note_fn: QueueNoteFn,
        _execute: Box<dyn FnOnce() + Send>,
    ) -> bool {
        // Capture the digest
        *self.captured_digest.lock() = Some(digest.clone());

        // Notify classification (required before work estimation)
        let fs = FlowSchema::new("catch-all", "catch-all-uid");
        let pl = PriorityLevelConfiguration::new("catch-all", "catch-all-uid");
        note_fn(&fs, &pl, "");

        // Capture work estimate
        let estimate = work_estimator();
        *self.captured_work_estimate.lock() = Some(estimate);

        // Don't execute - just capture
        false
    }

    fn register_watch(&self, _request_info: &RequestInfo) -> Option<ForgetWatchFunc> {
        None
    }
}

/// Default work estimator for testing.
#[allow(clippy::type_complexity)]
pub fn default_work_estimator<Req>() -> Arc<dyn Fn(&Req, &str, &str) -> WorkEstimate + Send + Sync> {
    Arc::new(|_, _, _| WorkEstimate::new(1))
}

/// Creates a work estimator with specified values.
#[allow(clippy::type_complexity)]
pub fn custom_work_estimator<Req>(
    initial_seats: u64,
    final_seats: u64,
    additional_latency: std::time::Duration,
) -> Arc<dyn Fn(&Req, &str, &str) -> WorkEstimate + Send + Sync> {
    Arc::new(move |_, _, _| WorkEstimate::with_all(initial_seats, final_seats, additional_latency))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fake_apf_filter_no_queuing_execute() {
        let filter = FakeApfFilter::new(MockDecision::NoQueuingExecute);
        let digest = RequestDigest::new(
            RequestInfo::default(),
            apiserver_filters_core::UserInfo::new("test-user"),
        );

        let executed = Arc::new(Mutex::new(false));
        let executed_clone = Arc::clone(&executed);

        let result = filter.handle(
            digest,
            None,
            Box::new(|_, _, _| {}),
            Arc::new(|| WorkEstimate::new(1)),
            Box::new(|_| {}),
            Box::new(move || {
                *executed_clone.lock() = true;
            }),
        );

        assert!(result);
        assert!(*executed.lock());
        assert_eq!(filter.get_executed_count(), 1);
        assert_eq!(filter.get_rejected_count(), 0);
    }

    #[test]
    fn test_fake_apf_filter_reject() {
        let filter = FakeApfFilter::new(MockDecision::Reject);
        let digest = RequestDigest::new(
            RequestInfo::default(),
            apiserver_filters_core::UserInfo::new("test-user"),
        );

        let executed = Arc::new(Mutex::new(false));
        let executed_clone = Arc::clone(&executed);

        let result = filter.handle(
            digest,
            None,
            Box::new(|_, _, _| {}),
            Arc::new(|| WorkEstimate::new(1)),
            Box::new(|_| {}),
            Box::new(move || {
                *executed_clone.lock() = true;
            }),
        );

        assert!(!result);
        assert!(!*executed.lock());
        assert_eq!(filter.get_executed_count(), 0);
        assert_eq!(filter.get_rejected_count(), 1);
    }

    #[test]
    fn test_fake_apf_filter_queuing_execute() {
        let enqueued = Arc::new(Mutex::new(false));
        let dequeued = Arc::new(Mutex::new(false));
        let enqueued_clone = Arc::clone(&enqueued);
        let dequeued_clone = Arc::clone(&dequeued);

        let filter = FakeApfFilter::new(MockDecision::QueuingExecute)
            .with_post_enqueue(move || {
                *enqueued_clone.lock() = true;
            })
            .with_post_dequeue(move || {
                *dequeued_clone.lock() = true;
            });

        let digest = RequestDigest::new(
            RequestInfo::default(),
            apiserver_filters_core::UserInfo::new("test-user"),
        );

        let executed = Arc::new(Mutex::new(false));
        let executed_clone = Arc::clone(&executed);

        let result = filter.handle(
            digest,
            None,
            Box::new(|_, _, _| {}),
            Arc::new(|| WorkEstimate::new(1)),
            Box::new(|_| {}),
            Box::new(move || {
                *executed_clone.lock() = true;
            }),
        );

        assert!(result);
        assert!(*executed.lock());
        assert!(*enqueued.lock());
        assert!(*dequeued.lock());
    }

    #[test]
    fn test_fake_watch_filter_capacity() {
        let filter = FakeWatchApfFilter::new(2);

        // First request should succeed
        let digest1 = RequestDigest::new(
            RequestInfo::default(),
            apiserver_filters_core::UserInfo::new("user1"),
        );
        let result1 = filter.handle(
            digest1,
            None,
            Box::new(|_, _, _| {}),
            Arc::new(|| WorkEstimate::new(1)),
            Box::new(|_| {}),
            Box::new(|| {}),
        );
        assert!(result1);

        // After execution completes, inflight should be 0
        assert_eq!(filter.get_inflight(), 0);
    }

    #[test]
    fn test_request_digest_capturing_filter() {
        let filter = RequestDigestCapturingFilter::new();

        let request_info = RequestInfo {
            verb: apiserver_filters_core::Verb::Get,
            ..Default::default()
        };
        let user = apiserver_filters_core::UserInfo::new("captured-user");
        let digest = RequestDigest::new(request_info, user);

        filter.handle(
            digest,
            None,
            Box::new(|_, _, _| {}),
            Arc::new(|| WorkEstimate::with_all(5, 7, std::time::Duration::from_secs(3))),
            Box::new(|_| {}),
            Box::new(|| {}),
        );

        let captured = filter.get_digest().expect("should have captured digest");
        assert_eq!(captured.user.username, "captured-user");

        let work = filter.get_work_estimate().expect("should have captured work estimate");
        assert_eq!(work.initial_seats, 5);
        assert_eq!(work.final_seats, 7);
    }
}
