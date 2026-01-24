//! Watermark tracking for concurrent requests.

use parking_lot::Mutex;
use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};
use std::sync::Arc;

/// Phase of request processing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestPhase {
    /// Request is executing.
    Executing,
    /// Request is waiting in queue.
    Waiting,
}

/// Observer for concurrency metrics.
pub trait ConcurrencyObserver: Send + Sync {
    /// Record the current concurrency level.
    fn observe(&self, value: f64);
}

/// Simple atomic gauge-based observer.
#[allow(dead_code)]
pub struct SimpleGaugeObserver {
    gauge: AtomicI64,
}

impl SimpleGaugeObserver {
    /// Creates a new simple gauge observer.
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self {
            gauge: AtomicI64::new(0),
        }
    }

    /// Gets the current gauge value.
    #[allow(dead_code)]
    pub fn get(&self) -> i64 {
        self.gauge.load(Ordering::Relaxed)
    }
}

impl Default for SimpleGaugeObserver {
    fn default() -> Self {
        Self::new()
    }
}

impl ConcurrencyObserver for SimpleGaugeObserver {
    fn observe(&self, value: f64) {
        self.gauge.store(value as i64, Ordering::Relaxed);
    }
}

/// No-op observer for when metrics are disabled.
/// Reserved for future use.
#[allow(dead_code)]
pub struct NoopObserver;

impl ConcurrencyObserver for NoopObserver {
    fn observe(&self, _value: f64) {}
}

/// RequestWatermark tracks the high watermark of concurrent requests.
pub struct RequestWatermark {
    /// Phase being tracked.
    pub phase: RequestPhase,

    /// Observer for read-only requests.
    read_only_observer: Mutex<Option<Arc<dyn ConcurrencyObserver>>>,

    /// Observer for mutating requests.
    mutating_observer: Mutex<Option<Arc<dyn ConcurrencyObserver>>>,

    /// Current high watermark for read-only requests.
    read_only_watermark: AtomicI32,

    /// Current high watermark for mutating requests.
    mutating_watermark: AtomicI32,
}

impl RequestWatermark {
    /// Creates a new RequestWatermark.
    pub fn new(phase: RequestPhase) -> Self {
        Self {
            phase,
            read_only_observer: Mutex::new(None),
            mutating_observer: Mutex::new(None),
            read_only_watermark: AtomicI32::new(0),
            mutating_watermark: AtomicI32::new(0),
        }
    }

    /// Sets the observer for read-only requests.
    pub fn set_read_only_observer(&self, observer: Arc<dyn ConcurrencyObserver>) {
        *self.read_only_observer.lock() = Some(observer);
    }

    /// Sets the observer for mutating requests.
    pub fn set_mutating_observer(&self, observer: Arc<dyn ConcurrencyObserver>) {
        *self.mutating_observer.lock() = Some(observer);
    }

    /// Records a read-only request count and updates watermark.
    pub fn record_read_only(&self, count: i32) {
        let old = self.read_only_watermark.fetch_max(count, Ordering::Relaxed);
        if count > old {
            if let Some(observer) = self.read_only_observer.lock().as_ref() {
                observer.observe(count as f64);
            }
        }
    }

    /// Records a mutating request count and updates watermark.
    pub fn record_mutating(&self, count: i32) {
        let old = self.mutating_watermark.fetch_max(count, Ordering::Relaxed);
        if count > old {
            if let Some(observer) = self.mutating_observer.lock().as_ref() {
                observer.observe(count as f64);
            }
        }
    }

    /// Gets the current read-only watermark.
    pub fn get_read_only_watermark(&self) -> i32 {
        self.read_only_watermark.load(Ordering::Relaxed)
    }

    /// Gets the current mutating watermark.
    pub fn get_mutating_watermark(&self) -> i32 {
        self.mutating_watermark.load(Ordering::Relaxed)
    }

    /// Resets the watermarks to 0.
    pub fn reset(&self) {
        self.read_only_watermark.store(0, Ordering::Relaxed);
        self.mutating_watermark.store(0, Ordering::Relaxed);
    }
}

/// Global atomic counters for executing requests.
pub static MUTATING_EXECUTING: AtomicI32 = AtomicI32::new(0);
pub static READ_ONLY_EXECUTING: AtomicI32 = AtomicI32::new(0);

/// Global atomic counters for waiting requests.
pub static MUTATING_WAITING: AtomicI32 = AtomicI32::new(0);
pub static READ_ONLY_WAITING: AtomicI32 = AtomicI32::new(0);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_watermark_tracking() {
        let watermark = RequestWatermark::new(RequestPhase::Executing);

        watermark.record_read_only(5);
        assert_eq!(watermark.get_read_only_watermark(), 5);

        watermark.record_read_only(3);
        assert_eq!(watermark.get_read_only_watermark(), 5); // Should not decrease

        watermark.record_read_only(10);
        assert_eq!(watermark.get_read_only_watermark(), 10);
    }

    #[test]
    fn test_watermark_reset() {
        let watermark = RequestWatermark::new(RequestPhase::Executing);

        watermark.record_read_only(5);
        watermark.record_mutating(3);

        watermark.reset();

        assert_eq!(watermark.get_read_only_watermark(), 0);
        assert_eq!(watermark.get_mutating_watermark(), 0);
    }
}
