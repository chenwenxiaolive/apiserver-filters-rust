//! Flow control types and traits.

use crate::work_estimate::WorkEstimate;
use apiserver_filters_core::{RequestInfo, UserInfo, UID};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// FlowSchema defines the schema for flow control.
#[derive(Debug, Clone)]
pub struct FlowSchema {
    /// Name of the flow schema.
    pub name: String,

    /// UID of the flow schema.
    pub uid: UID,
}

impl FlowSchema {
    /// Creates a new FlowSchema.
    pub fn new(name: impl Into<String>, uid: impl Into<UID>) -> Self {
        Self {
            name: name.into(),
            uid: uid.into(),
        }
    }
}

/// PriorityLevelConfiguration defines the priority level configuration.
#[derive(Debug, Clone)]
pub struct PriorityLevelConfiguration {
    /// Name of the priority level.
    pub name: String,

    /// UID of the priority level.
    pub uid: UID,
}

impl PriorityLevelConfiguration {
    /// Creates a new PriorityLevelConfiguration.
    pub fn new(name: impl Into<String>, uid: impl Into<UID>) -> Self {
        Self {
            name: name.into(),
            uid: uid.into(),
        }
    }
}

/// RequestDigest contains information needed to match a request against flow schemas.
#[derive(Debug, Clone)]
pub struct RequestDigest {
    /// Request information.
    pub request_info: RequestInfo,

    /// User information.
    pub user: UserInfo,
}

impl RequestDigest {
    /// Creates a new RequestDigest.
    pub fn new(request_info: RequestInfo, user: UserInfo) -> Self {
        Self { request_info, user }
    }
}

/// Function type for noting flow control classification.
pub type NoteFn = Box<
    dyn Fn(&FlowSchema, &PriorityLevelConfiguration, &str) + Send + Sync,
>;

/// Function type for estimating work.
pub type WorkEstimatorFn =
    Arc<dyn Fn() -> WorkEstimate + Send + Sync>;

/// Function type for queue notifications.
pub type QueueNoteFn = Box<dyn Fn(bool) + Send + Sync>;

/// Function type for forgetting a watch.
pub type ForgetWatchFunc = Box<dyn FnOnce() + Send>;

/// Type alias for the async execute function result.
/// Reserved for future async implementation.
#[allow(dead_code)]
pub type ExecuteFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// InitializationSignal is used to coordinate watch request initialization.
pub struct InitializationSignal {
    signaled: Arc<Mutex<bool>>,
    notify: Arc<tokio::sync::Notify>,
}

impl InitializationSignal {
    /// Creates a new initialization signal.
    pub fn new() -> Self {
        Self {
            signaled: Arc::new(Mutex::new(false)),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Signals that initialization is complete.
    pub fn signal(&self) {
        let mut signaled = self.signaled.lock();
        if !*signaled {
            *signaled = true;
            self.notify.notify_waiters();
        }
    }

    /// Waits for the signal.
    pub async fn wait(&self) {
        // Check if already signaled
        {
            let signaled = self.signaled.lock();
            if *signaled {
                return;
            }
        }
        self.notify.notified().await;
    }

    /// Returns whether the signal has been sent.
    pub fn is_signaled(&self) -> bool {
        *self.signaled.lock()
    }
}

impl Default for InitializationSignal {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for InitializationSignal {
    fn clone(&self) -> Self {
        Self {
            signaled: Arc::clone(&self.signaled),
            notify: Arc::clone(&self.notify),
        }
    }
}

/// Interface for flow control.
/// Similar to k8s.io/apiserver/pkg/util/flowcontrol.Interface
pub trait FlowControlInterface: Send + Sync {
    /// Handle processes a request through flow control.
    ///
    /// # Arguments
    /// * `digest` - Request information
    /// * `deadline` - Optional deadline for waiting in queue
    /// * `note_fn` - Called when request is classified
    /// * `work_estimator` - Called to estimate work
    /// * `queue_note_fn` - Called when queue state changes
    /// * `execute` - Called when request should be executed
    ///
    /// # Returns
    /// Returns true if the request was executed, false if rejected.
    fn handle(
        &self,
        digest: RequestDigest,
        deadline: Option<Instant>,
        note_fn: NoteFn,
        work_estimator: WorkEstimatorFn,
        queue_note_fn: QueueNoteFn,
        execute: Box<dyn FnOnce() + Send>,
    ) -> bool;

    /// Register a watch request.
    fn register_watch(
        &self,
        request_info: &RequestInfo,
    ) -> Option<ForgetWatchFunc>;
}

/// Async result type for handle_async.
pub type HandleAsyncResult = Pin<Box<dyn Future<Output = bool> + Send>>;

/// Async interface for flow control.
/// This is the preferred interface for async contexts as it doesn't block threads.
pub trait AsyncFlowControlInterface: FlowControlInterface {
    /// Handle processes a request through flow control asynchronously.
    ///
    /// This is the async version of `handle()` that should be used in async contexts.
    /// Unlike `handle()` which uses blocking_recv(), this properly awaits the dispatch signal.
    ///
    /// # Arguments
    /// * `digest` - Request information
    /// * `deadline` - Optional deadline for waiting in queue
    /// * `note_fn` - Called when request is classified
    /// * `work_estimator` - Called to estimate work
    /// * `queue_note_fn` - Called when queue state changes
    /// * `execute` - Called when request should be executed
    ///
    /// # Returns
    /// Returns a future that resolves to true if the request was executed, false if rejected.
    fn handle_async(
        &self,
        digest: RequestDigest,
        deadline: Option<Instant>,
        note_fn: NoteFn,
        work_estimator: WorkEstimatorFn,
        queue_note_fn: QueueNoteFn,
        execute: Box<dyn FnOnce() + Send>,
    ) -> HandleAsyncResult;
}

/// MaxSeatsTracker is used to track max seats allocatable per priority level from the work estimator.
/// Similar to k8s.io/apiserver/pkg/util/flowcontrol.MaxSeatsTracker
pub trait MaxSeatsTracker: Send + Sync {
    /// GetMaxSeats returns the maximum seats a request should occupy for a given priority level.
    fn get_max_seats(&self, priority_level_name: &str) -> u64;

    /// SetMaxSeats configures max seats for a priority level.
    fn set_max_seats(&self, priority_level_name: &str, max_seats: u64);

    /// ForgetPriorityLevel removes max seats tracking for a priority level.
    fn forget_priority_level(&self, priority_level_name: &str);
}

/// Default implementation of MaxSeatsTracker.
pub struct DefaultMaxSeatsTracker {
    max_seats: parking_lot::RwLock<HashMap<String, u64>>,
}

impl DefaultMaxSeatsTracker {
    /// Creates a new DefaultMaxSeatsTracker.
    pub fn new() -> Self {
        Self {
            max_seats: parking_lot::RwLock::new(HashMap::new()),
        }
    }
}

impl Default for DefaultMaxSeatsTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl MaxSeatsTracker for DefaultMaxSeatsTracker {
    fn get_max_seats(&self, priority_level_name: &str) -> u64 {
        let max_seats = self.max_seats.read();
        max_seats.get(priority_level_name).copied().unwrap_or(0)
    }

    fn set_max_seats(&self, priority_level_name: &str, max_seats: u64) {
        let mut map = self.max_seats.write();
        map.insert(priority_level_name.to_string(), max_seats);
    }

    fn forget_priority_level(&self, priority_level_name: &str) {
        let mut map = self.max_seats.write();
        map.remove(priority_level_name);
    }
}

/// Tracks dropped requests for computing Retry-After headers.
pub struct DroppedRequestsTracker {
    /// Map from priority level name to drop history.
    history: Mutex<HashMap<String, DropHistory>>,

    /// Configuration for retry-after calculation.
    config: RetryAfterConfig,
}

/// Configuration for Retry-After calculation.
#[derive(Debug, Clone)]
pub struct RetryAfterConfig {
    /// Minimum retry-after duration in seconds.
    pub min_retry_after: u32,

    /// Maximum retry-after duration in seconds.
    pub max_retry_after: u32,

    /// Time window for counting drops (in seconds).
    pub window_seconds: u64,

    /// Base multiplier for calculating retry-after.
    pub base_multiplier: f64,

    /// Exponential backoff factor per 10 drops.
    pub backoff_factor: f64,
}

impl Default for RetryAfterConfig {
    fn default() -> Self {
        Self {
            min_retry_after: 1,
            max_retry_after: 60,
            window_seconds: 60,
            base_multiplier: 0.1,
            backoff_factor: 1.5,
        }
    }
}

impl RetryAfterConfig {
    /// Creates a new configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the minimum retry-after.
    pub fn with_min(mut self, min: u32) -> Self {
        self.min_retry_after = min;
        self
    }

    /// Sets the maximum retry-after.
    pub fn with_max(mut self, max: u32) -> Self {
        self.max_retry_after = max;
        self
    }

    /// Validates the configuration and returns errors if invalid.
    ///
    /// Validation rules:
    /// - `min_retry_after` must be <= `max_retry_after`
    /// - `window_seconds` must be > 0
    /// - `base_multiplier` must be > 0
    /// - `backoff_factor` must be >= 1.0
    pub fn validate(&self) -> crate::validation::ValidationResult<()> {
        use crate::validation::{ValidationCollector, ValidationError};

        let mut v = ValidationCollector::new();

        v.require_min("window_seconds", self.window_seconds, 1);

        v.require_relation(
            "min_retry_after",
            "max_retry_after",
            || self.min_retry_after <= self.max_retry_after,
            "min_retry_after must be <= max_retry_after",
        );

        if self.base_multiplier <= 0.0 {
            v.add(ValidationError::OutOfRange {
                field: "base_multiplier",
                value: 0,
                min: Some(1),
                max: None,
            });
        }

        if self.backoff_factor < 1.0 {
            v.add(ValidationError::OutOfRange {
                field: "backoff_factor",
                value: 0,
                min: Some(1),
                max: None,
            });
        }

        v.finish()
    }

    /// Returns whether the configuration is valid.
    pub fn is_valid(&self) -> bool {
        self.validate().is_ok()
    }
}

struct DropHistory {
    /// Recent drop timestamps.
    drops: Vec<Instant>,

    /// Last recorded estimated queue wait time.
    last_queue_wait: Duration,
}

impl DropHistory {
    fn new() -> Self {
        Self {
            drops: Vec::new(),
            last_queue_wait: Duration::ZERO,
        }
    }
}

impl DroppedRequestsTracker {
    /// Creates a new DroppedRequestsTracker.
    pub fn new() -> Self {
        Self {
            history: Mutex::new(HashMap::new()),
            config: RetryAfterConfig::default(),
        }
    }

    /// Creates a new DroppedRequestsTracker with custom configuration.
    pub fn with_config(config: RetryAfterConfig) -> Self {
        Self {
            history: Mutex::new(HashMap::new()),
            config,
        }
    }

    /// Creates a new DroppedRequestsTracker with a custom default retry-after.
    pub fn with_default_retry_after(default_retry_after: u32) -> Self {
        Self {
            history: Mutex::new(HashMap::new()),
            config: RetryAfterConfig {
                min_retry_after: default_retry_after,
                ..Default::default()
            },
        }
    }

    /// Records a dropped request for the given priority level.
    pub fn record_dropped_request(&self, priority_level_name: &str) {
        let mut history = self.history.lock();
        let entry = history
            .entry(priority_level_name.to_string())
            .or_insert_with(DropHistory::new);

        let now = Instant::now();
        entry.drops.push(now);

        // Clean up old entries
        let cutoff = now - Duration::from_secs(self.config.window_seconds);
        entry.drops.retain(|&t| t > cutoff);
    }

    /// Records a dropped request with the estimated queue wait time.
    /// This provides better Retry-After estimates based on actual queue conditions.
    pub fn record_dropped_request_with_wait(
        &self,
        priority_level_name: &str,
        estimated_queue_wait: Duration,
    ) {
        let mut history = self.history.lock();
        let entry = history
            .entry(priority_level_name.to_string())
            .or_insert_with(DropHistory::new);

        let now = Instant::now();
        entry.drops.push(now);
        entry.last_queue_wait = estimated_queue_wait;

        // Clean up old entries
        let cutoff = now - Duration::from_secs(self.config.window_seconds);
        entry.drops.retain(|&t| t > cutoff);
    }

    /// Gets the recommended Retry-After value in seconds.
    ///
    /// The algorithm considers:
    /// 1. Number of recent drops (exponential backoff)
    /// 2. Drop rate trend (acceleration factor)
    /// 3. Last known queue wait time
    pub fn get_retry_after(&self, priority_level_name: &str) -> u32 {
        let history = self.history.lock();

        if let Some(entry) = history.get(priority_level_name) {
            let now = Instant::now();
            let cutoff = now - Duration::from_secs(self.config.window_seconds);
            let recent_drops: Vec<_> = entry.drops.iter().filter(|&&t| t > cutoff).collect();
            let drop_count = recent_drops.len();

            if drop_count == 0 {
                return self.config.min_retry_after;
            }

            // Calculate base retry-after from drop count using exponential backoff
            // Every 10 drops increases retry by backoff_factor
            let exp = (drop_count as f64 / 10.0).min(10.0);
            let backoff = self.config.backoff_factor.powf(exp);
            let mut retry_after = (self.config.base_multiplier * backoff * drop_count as f64) as u32;

            // Consider trend: if drops are accelerating, increase retry-after
            if drop_count >= 2 {
                let half_window = Duration::from_secs(self.config.window_seconds / 2);
                let half_cutoff = now - half_window;
                let recent_half_drops = recent_drops.iter().filter(|&&t| *t > half_cutoff).count();

                // If more than 60% of drops are in the recent half, we're accelerating
                if recent_half_drops > drop_count * 6 / 10 {
                    retry_after = (retry_after as f64 * 1.5) as u32;
                }
            }

            // Consider queue wait time if available
            if !entry.last_queue_wait.is_zero() {
                let queue_wait_secs = entry.last_queue_wait.as_secs() as u32;
                // Use the maximum of calculated and queue-based estimate
                retry_after = retry_after.max(queue_wait_secs);
            }

            // Clamp to configured range
            retry_after = retry_after.max(self.config.min_retry_after);
            retry_after = retry_after.min(self.config.max_retry_after);

            retry_after
        } else {
            self.config.min_retry_after
        }
    }

    /// Gets the recommended Retry-After with jitter.
    /// Adds randomness to prevent thundering herd on retry.
    pub fn get_retry_after_with_jitter(&self, priority_level_name: &str) -> u32 {
        let base = self.get_retry_after(priority_level_name);

        // Add up to 25% jitter
        let jitter_range = base / 4;
        if jitter_range > 0 {
            // Use a simple hash of the current time for pseudo-randomness
            let now_nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .subsec_nanos();
            let jitter = now_nanos % jitter_range;
            base + jitter
        } else {
            base
        }
    }

    /// Clears the drop history for a priority level.
    pub fn clear(&self, priority_level_name: &str) {
        let mut history = self.history.lock();
        history.remove(priority_level_name);
    }

    /// Gets the drop count for a priority level within the window.
    pub fn get_drop_count(&self, priority_level_name: &str) -> usize {
        let history = self.history.lock();

        if let Some(entry) = history.get(priority_level_name) {
            let now = Instant::now();
            let cutoff = now - Duration::from_secs(self.config.window_seconds);
            entry.drops.iter().filter(|&&t| t > cutoff).count()
        } else {
            0
        }
    }
}

impl Default for DroppedRequestsTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_initialization_signal() {
        let signal = InitializationSignal::new();
        assert!(!signal.is_signaled());

        signal.signal();
        assert!(signal.is_signaled());

        // Multiple signals should be safe
        signal.signal();
        assert!(signal.is_signaled());
    }

    #[test]
    fn test_dropped_requests_tracker() {
        let tracker = DroppedRequestsTracker::new();

        // Initial retry-after should be default
        assert_eq!(tracker.get_retry_after("test"), 1);

        // Record some drops
        for _ in 0..15 {
            tracker.record_dropped_request("test");
        }

        // Should increase retry-after
        assert!(tracker.get_retry_after("test") >= 2);
    }

    #[test]
    fn test_retry_after_config_validation() {
        // Valid config
        let config = RetryAfterConfig::default();
        assert!(config.validate().is_ok());

        // Valid: custom config
        let config = RetryAfterConfig::new()
            .with_min(5)
            .with_max(120);
        assert!(config.validate().is_ok());

        // Invalid: min_retry_after > max_retry_after
        let config = RetryAfterConfig {
            min_retry_after: 60,
            max_retry_after: 30,
            ..RetryAfterConfig::default()
        };
        assert!(config.validate().is_err());

        // Invalid: window_seconds = 0
        let config = RetryAfterConfig {
            window_seconds: 0,
            ..RetryAfterConfig::default()
        };
        assert!(config.validate().is_err());

        // Invalid: base_multiplier <= 0
        let config = RetryAfterConfig {
            base_multiplier: 0.0,
            ..RetryAfterConfig::default()
        };
        assert!(config.validate().is_err());

        // Invalid: backoff_factor < 1.0
        let config = RetryAfterConfig {
            backoff_factor: 0.5,
            ..RetryAfterConfig::default()
        };
        assert!(config.validate().is_err());

        // Valid: backoff_factor = 1.0 (no backoff)
        let config = RetryAfterConfig {
            backoff_factor: 1.0,
            ..RetryAfterConfig::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_max_seats_tracker() {
        let tracker = DefaultMaxSeatsTracker::new();

        // Initially should return 0
        assert_eq!(tracker.get_max_seats("pl1"), 0);
        assert_eq!(tracker.get_max_seats("pl2"), 0);

        // Set max seats
        tracker.set_max_seats("pl1", 10);
        tracker.set_max_seats("pl2", 20);

        assert_eq!(tracker.get_max_seats("pl1"), 10);
        assert_eq!(tracker.get_max_seats("pl2"), 20);

        // Update max seats
        tracker.set_max_seats("pl1", 15);
        assert_eq!(tracker.get_max_seats("pl1"), 15);

        // Forget priority level
        tracker.forget_priority_level("pl1");
        assert_eq!(tracker.get_max_seats("pl1"), 0);
        assert_eq!(tracker.get_max_seats("pl2"), 20);

        // Forget non-existent level should not panic
        tracker.forget_priority_level("pl3");
    }

    #[test]
    fn test_max_seats_tracker_concurrent() {
        use std::sync::Arc;
        use std::thread;

        let tracker = Arc::new(DefaultMaxSeatsTracker::new());
        let mut handles = vec![];

        // Spawn writer threads
        for i in 0..4 {
            let tracker = Arc::clone(&tracker);
            handles.push(thread::spawn(move || {
                for j in 0..100 {
                    tracker.set_max_seats(&format!("pl{}", i), j as u64);
                }
            }));
        }

        // Spawn reader threads
        for i in 0..4 {
            let tracker = Arc::clone(&tracker);
            handles.push(thread::spawn(move || {
                for _ in 0..100 {
                    let _ = tracker.get_max_seats(&format!("pl{}", i));
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }
    }
}
