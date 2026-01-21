//! Priority level configuration and statistics.
//!
//! This module provides types for configuring priority levels in the APF system.

use crate::validation::{ValidationCollector, ValidationResult};
use std::collections::HashMap;

/// Configuration for a priority level.
#[derive(Debug, Clone)]
pub struct PriorityLevelConfig {
    /// Name of the priority level.
    pub name: String,

    /// UID of the priority level.
    pub uid: String,

    /// Maximum concurrent requests for this priority level.
    pub concurrency_limit: u32,

    /// Assured concurrency shares for this priority level.
    /// This guarantees a minimum fraction of total concurrency based on
    /// the share ratio across all priority levels.
    /// A value of 0 means no guaranteed minimum.
    pub assured_concurrency_shares: u32,

    /// Number of queues for this priority level.
    pub num_queues: u32,

    /// Maximum queue length per queue.
    pub queue_length_limit: u32,

    /// Hand size for shuffle sharding.
    pub hand_size: u32,

    /// Whether this priority level is exempt from queuing.
    pub exempt: bool,
}

impl PriorityLevelConfig {
    /// Creates a new priority level configuration.
    pub fn new(name: impl Into<String>, uid: impl Into<String>, concurrency_limit: u32) -> Self {
        Self {
            name: name.into(),
            uid: uid.into(),
            concurrency_limit,
            assured_concurrency_shares: 0,
            num_queues: 64,
            queue_length_limit: 50,
            hand_size: 8,
            exempt: false,
        }
    }

    /// Creates an exempt priority level (no queuing).
    pub fn exempt(name: impl Into<String>, uid: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            uid: uid.into(),
            concurrency_limit: u32::MAX,
            assured_concurrency_shares: 0,
            num_queues: 0,
            queue_length_limit: 0,
            hand_size: 0,
            exempt: true,
        }
    }

    /// Sets the number of queues.
    pub fn with_num_queues(mut self, num_queues: u32) -> Self {
        self.num_queues = num_queues;
        self
    }

    /// Sets the queue length limit.
    pub fn with_queue_length_limit(mut self, limit: u32) -> Self {
        self.queue_length_limit = limit;
        self
    }

    /// Sets the hand size.
    pub fn with_hand_size(mut self, hand_size: u32) -> Self {
        self.hand_size = hand_size;
        self
    }

    /// Sets the assured concurrency shares.
    /// This determines the guaranteed minimum concurrency based on the share ratio.
    pub fn with_assured_concurrency_shares(mut self, shares: u32) -> Self {
        self.assured_concurrency_shares = shares;
        self
    }

    /// Validates the configuration and returns errors if invalid.
    ///
    /// Validation rules:
    /// - `name` must not be empty
    /// - `uid` must not be empty
    /// - For non-exempt levels: `concurrency_limit` must be > 0
    /// - For non-exempt levels: `num_queues` must be > 0
    /// - For non-exempt levels: `queue_length_limit` must be > 0
    /// - `hand_size` must be <= `num_queues`
    pub fn validate(&self) -> ValidationResult<()> {
        let mut v = ValidationCollector::new();

        v.require_non_empty("name", &self.name);
        v.require_non_empty("uid", &self.uid);

        if !self.exempt {
            v.require_min("concurrency_limit", self.concurrency_limit as u64, 1);
            v.require_min("num_queues", self.num_queues as u64, 1);
            v.require_min("queue_length_limit", self.queue_length_limit as u64, 1);

            if self.num_queues > 0 {
                v.require_relation(
                    "hand_size",
                    "num_queues",
                    || self.hand_size <= self.num_queues,
                    "hand_size must be <= num_queues",
                );
            }
        }

        v.finish()
    }

    /// Returns whether the configuration is valid.
    pub fn is_valid(&self) -> bool {
        self.validate().is_ok()
    }
}

/// Statistics about the APF configuration.
#[derive(Debug, Clone)]
pub struct ConfigStats {
    /// Number of configured priority levels.
    pub priority_level_count: usize,

    /// Number of configured flow schemas.
    pub flow_schema_count: usize,

    /// Per-priority-level queue statistics.
    pub queue_stats: HashMap<String, QueueLevelStats>,
}

/// Statistics for a single priority level's queues.
#[derive(Debug, Clone)]
pub struct QueueLevelStats {
    /// Configured concurrency limit.
    pub concurrency_limit: u32,

    /// Assured concurrency shares.
    pub assured_concurrency_shares: u32,

    /// Computed assured concurrency limit (based on total shares).
    pub assured_concurrency_limit: u32,

    /// Number of queues.
    pub num_queues: u32,

    /// Current number of queued requests.
    pub queued_requests: usize,

    /// Current number of executing requests.
    pub executing_requests: usize,

    /// Available capacity (seats).
    pub available_capacity: u64,

    /// Whether this is an exempt priority level.
    pub exempt: bool,

    /// Number of active (non-empty) queues.
    pub active_queues: usize,

    /// Whether the level is idle (no executing or waiting requests).
    pub is_idle: bool,

    /// Total dispatched requests.
    pub dispatched_requests: u64,

    /// Total rejected requests.
    pub rejected_requests: u64,

    /// Total timed out requests.
    pub timedout_requests: u64,

    /// Total cancelled requests.
    pub cancelled_requests: u64,

    /// Current seats in use.
    pub current_seats: u32,

    /// Current virtual time.
    pub virtual_time: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_priority_level_config() {
        let config = PriorityLevelConfig::new("test", "uid-1", 100);
        assert_eq!(config.name, "test");
        assert_eq!(config.concurrency_limit, 100);
        assert!(!config.exempt);
        assert!(config.is_valid());
    }

    #[test]
    fn test_exempt_priority_level() {
        let config = PriorityLevelConfig::exempt("system", "uid-2");
        assert!(config.exempt);
        assert_eq!(config.concurrency_limit, u32::MAX);
        assert!(config.is_valid());
    }

    #[test]
    fn test_priority_level_config_validation() {
        // Empty name should fail
        let config = PriorityLevelConfig::new("", "uid", 100);
        assert!(!config.is_valid());

        // Zero concurrency should fail for non-exempt
        let config = PriorityLevelConfig::new("test", "uid", 0);
        assert!(!config.is_valid());

        // Hand size > num_queues should fail
        let config = PriorityLevelConfig::new("test", "uid", 100)
            .with_num_queues(4)
            .with_hand_size(8);
        assert!(!config.is_valid());
    }

    #[test]
    fn test_priority_level_builder() {
        let config = PriorityLevelConfig::new("workload", "uid-1", 50)
            .with_num_queues(32)
            .with_queue_length_limit(100)
            .with_hand_size(6)
            .with_assured_concurrency_shares(20);

        assert_eq!(config.num_queues, 32);
        assert_eq!(config.queue_length_limit, 100);
        assert_eq!(config.hand_size, 6);
        assert_eq!(config.assured_concurrency_shares, 20);
        assert!(config.is_valid());
    }
}
