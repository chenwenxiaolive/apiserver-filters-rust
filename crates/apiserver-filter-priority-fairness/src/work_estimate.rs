//! Work estimation types.

use std::time::Duration;

/// Default seats per request.
pub const DEFAULT_SEATS: u64 = 1;

/// Maximum seats allowed per request.
pub const MAX_SEATS: u64 = 10;

/// Default additional latency for list requests.
pub const DEFAULT_LIST_ADDITIONAL_LATENCY: Duration = Duration::from_millis(50);

/// Bytes per seat for request body size estimation.
/// A 100KB request body would consume approximately 1 additional seat.
pub const BYTES_PER_SEAT: u64 = 100 * 1024;

/// WorkEstimate represents the estimated work for a request.
#[derive(Debug, Clone, Copy)]
pub struct WorkEstimate {
    /// Number of seats occupied at the start of execution.
    pub initial_seats: u64,

    /// Number of seats occupied at the end of execution (during additional latency).
    pub final_seats: u64,

    /// Additional latency after main execution completes.
    pub additional_latency: Duration,
}

impl WorkEstimate {
    /// Creates a new WorkEstimate with the given initial seats.
    pub fn new(initial_seats: u64) -> Self {
        Self {
            initial_seats,
            final_seats: 0,
            additional_latency: Duration::ZERO,
        }
    }

    /// Creates a WorkEstimate with all fields specified.
    pub fn with_all(
        initial_seats: u64,
        final_seats: u64,
        additional_latency: Duration,
    ) -> Self {
        Self {
            initial_seats,
            final_seats,
            additional_latency,
        }
    }

    /// Returns the maximum number of seats this request will occupy.
    pub fn max_seats(&self) -> u64 {
        self.initial_seats.max(self.final_seats)
    }
}

impl Default for WorkEstimate {
    fn default() -> Self {
        Self::new(1)
    }
}

/// Configuration for work estimation.
#[derive(Debug, Clone)]
pub struct WorkEstimatorConfig {
    /// Base seats for a standard request.
    pub base_seats: u64,

    /// Bytes per additional seat for request body.
    pub bytes_per_seat: u64,

    /// Maximum allowed seats.
    pub max_seats: u64,

    /// Additional latency for list requests.
    pub list_additional_latency: Duration,

    /// Multiplier for mutating requests.
    pub mutating_multiplier: f64,
}

impl Default for WorkEstimatorConfig {
    fn default() -> Self {
        Self {
            base_seats: DEFAULT_SEATS,
            bytes_per_seat: BYTES_PER_SEAT,
            max_seats: MAX_SEATS,
            list_additional_latency: DEFAULT_LIST_ADDITIONAL_LATENCY,
            mutating_multiplier: 1.5,
        }
    }
}

impl WorkEstimatorConfig {
    /// Creates a new work estimator configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the base seats.
    pub fn with_base_seats(mut self, seats: u64) -> Self {
        self.base_seats = seats;
        self
    }

    /// Sets the bytes per seat.
    pub fn with_bytes_per_seat(mut self, bytes: u64) -> Self {
        self.bytes_per_seat = bytes;
        self
    }

    /// Sets the maximum seats.
    pub fn with_max_seats(mut self, seats: u64) -> Self {
        self.max_seats = seats;
        self
    }

    /// Estimates work based on request properties.
    ///
    /// # Arguments
    /// * `content_length` - Size of the request body in bytes
    /// * `is_mutating` - Whether this is a mutating request
    /// * `is_list` - Whether this is a list request
    /// * `expected_object_count` - Expected number of objects for list requests
    pub fn estimate(
        &self,
        content_length: u64,
        is_mutating: bool,
        is_list: bool,
        expected_object_count: Option<u64>,
    ) -> WorkEstimate {
        // Calculate seats based on content length
        let size_seats = if self.bytes_per_seat > 0 && content_length > 0 {
            content_length / self.bytes_per_seat
        } else {
            0
        };

        // Start with base seats plus size-based seats
        let mut initial_seats = self.base_seats + size_seats;

        // Apply mutating multiplier
        if is_mutating {
            initial_seats = ((initial_seats as f64) * self.mutating_multiplier).ceil() as u64;
        }

        // Cap at maximum
        initial_seats = initial_seats.min(self.max_seats);

        // Ensure at least 1 seat
        initial_seats = initial_seats.max(1);

        // Calculate additional latency for list requests
        let (final_seats, additional_latency) = if is_list {
            let object_count = expected_object_count.unwrap_or(100);
            // Scale final seats based on expected object count
            let list_seats = (object_count / 100).max(1).min(self.max_seats);
            (list_seats, self.list_additional_latency)
        } else {
            (0, Duration::ZERO)
        };

        WorkEstimate {
            initial_seats,
            final_seats,
            additional_latency,
        }
    }

    /// Quick estimate for a simple request.
    pub fn estimate_simple(&self, content_length: u64, is_mutating: bool) -> WorkEstimate {
        self.estimate(content_length, is_mutating, false, None)
    }

    /// Validates the configuration and returns errors if invalid.
    ///
    /// Validation rules:
    /// - `base_seats` must be > 0
    /// - `max_seats` must be >= `base_seats`
    /// - `bytes_per_seat` must be > 0
    /// - `mutating_multiplier` must be > 0
    pub fn validate(&self) -> crate::validation::ValidationResult<()> {
        use crate::validation::ValidationCollector;

        let mut v = ValidationCollector::new();

        v.require_min("base_seats", self.base_seats, 1);
        v.require_min("max_seats", self.max_seats, 1);
        v.require_min("bytes_per_seat", self.bytes_per_seat, 1);

        v.require_relation(
            "max_seats",
            "base_seats",
            || self.max_seats >= self.base_seats,
            "max_seats must be >= base_seats",
        );

        if self.mutating_multiplier <= 0.0 {
            v.add(crate::validation::ValidationError::OutOfRange {
                field: "mutating_multiplier",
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

/// Function type for work estimation.
/// Reserved for future typed work estimator.
#[allow(dead_code)]
pub type WorkEstimatorFunc<Req> =
    Box<dyn Fn(&Req, &str, &str) -> WorkEstimate + Send + Sync>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_work_estimate_basic() {
        let estimate = WorkEstimate::new(5);
        assert_eq!(estimate.initial_seats, 5);
        assert_eq!(estimate.final_seats, 0);
        assert_eq!(estimate.additional_latency, Duration::ZERO);
        assert_eq!(estimate.max_seats(), 5);
    }

    #[test]
    fn test_work_estimate_with_all() {
        let estimate = WorkEstimate::with_all(3, 5, Duration::from_secs(1));
        assert_eq!(estimate.initial_seats, 3);
        assert_eq!(estimate.final_seats, 5);
        assert_eq!(estimate.max_seats(), 5);
    }

    #[test]
    fn test_work_estimator_config_default() {
        let config = WorkEstimatorConfig::default();
        assert_eq!(config.base_seats, 1);
        assert_eq!(config.max_seats, 10);
    }

    #[test]
    fn test_estimate_simple_request() {
        let config = WorkEstimatorConfig::default();

        // Simple request with no body
        let estimate = config.estimate_simple(0, false);
        assert_eq!(estimate.initial_seats, 1);

        // Mutating request
        let estimate = config.estimate_simple(0, true);
        assert_eq!(estimate.initial_seats, 2); // 1 * 1.5 = 1.5, ceil = 2
    }

    #[test]
    fn test_estimate_with_content_length() {
        let config = WorkEstimatorConfig::default();

        // 200KB request body = 2 additional seats
        let estimate = config.estimate_simple(200 * 1024, false);
        assert_eq!(estimate.initial_seats, 3); // 1 base + 2 size

        // Large request capped at max
        let estimate = config.estimate_simple(2 * 1024 * 1024, false);
        assert_eq!(estimate.initial_seats, 10); // capped at max
    }

    #[test]
    fn test_estimate_list_request() {
        let config = WorkEstimatorConfig::default();

        // List request
        let estimate = config.estimate(0, false, true, Some(500));
        assert_eq!(estimate.initial_seats, 1);
        assert_eq!(estimate.final_seats, 5); // 500/100
        assert_eq!(estimate.additional_latency, DEFAULT_LIST_ADDITIONAL_LATENCY);
    }

    #[test]
    fn test_work_estimator_config_validation() {
        // Valid config
        let config = WorkEstimatorConfig::default();
        assert!(config.validate().is_ok());

        // Invalid: base_seats = 0
        let config = WorkEstimatorConfig::default().with_base_seats(0);
        assert!(config.validate().is_err());

        // Invalid: max_seats = 0
        let config = WorkEstimatorConfig::default().with_max_seats(0);
        assert!(config.validate().is_err());

        // Invalid: max_seats < base_seats
        let config = WorkEstimatorConfig {
            base_seats: 5,
            bytes_per_seat: 100 * 1024,
            max_seats: 3,
            list_additional_latency: Duration::from_millis(50),
            mutating_multiplier: 1.5,
        };
        assert!(config.validate().is_err());

        // Invalid: bytes_per_seat = 0
        let config = WorkEstimatorConfig::default().with_bytes_per_seat(0);
        assert!(config.validate().is_err());

        // Invalid: mutating_multiplier <= 0
        let config = WorkEstimatorConfig {
            mutating_multiplier: 0.0,
            ..WorkEstimatorConfig::default()
        };
        assert!(config.validate().is_err());

        // Valid: custom config
        let config = WorkEstimatorConfig::default()
            .with_base_seats(2)
            .with_max_seats(20);
        assert!(config.validate().is_ok());
    }
}
