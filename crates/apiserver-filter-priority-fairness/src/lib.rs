//! Priority and Fairness filter for Kubernetes API server.
//!
//! This module implements the API Priority and Fairness (APF) system that provides
//! fine-grained flow control for API server requests.

mod classification;
mod controller;
pub mod debug;
mod flowcontrol;
pub mod handler;
mod metrics;
mod queue;
pub mod testing;
mod validation;
mod watermark;
mod work_estimate;

pub use classification::PriorityAndFairnessClassification;
pub use controller::{
    ApfController, ConcurrencyBroker, ConcurrencyBrokerStats, ConcurrencyLevelStats, ConfigStats,
    FlowDistinguisher, FlowSchemaConfig, MatchPredicate, PriorityLevelConfig, QueueLevelStats,
    ResourceRule, ServiceAccountSubject, SubjectRule, WatchInfo, WatchStats, WatchTracker,
};
pub use flowcontrol::{
    AsyncFlowControlInterface, DefaultMaxSeatsTracker, DroppedRequestsTracker, FlowControlInterface,
    FlowSchema, ForgetWatchFunc, HandleAsyncResult, InitializationSignal, MaxSeatsTracker,
    PriorityLevelConfiguration, RequestDigest, RetryAfterConfig,
};
pub use handler::{PriorityAndFairnessConfig, PriorityAndFairnessHandler, PriorityAndFairnessLayer};
pub use metrics::start_watermark_maintenance;
pub use queue::{compute_flow_hash, EnqueueError, QueuedRequest, QueueSet, QueueSetConfig, QueueSetStats};
pub use validation::{Validate, ValidationCollector, ValidationError, ValidationResult};
pub use work_estimate::{WorkEstimate, WorkEstimatorConfig, DEFAULT_SEATS, MAX_SEATS, BYTES_PER_SEAT};

/// Maximum length for log fields.
pub const MAX_FIELD_LOG_LENGTH: usize = 64;

/// Truncates a string to the maximum log field length.
pub fn truncate_log_field(s: &str) -> &str {
    if s.len() > MAX_FIELD_LOG_LENGTH {
        &s[..MAX_FIELD_LOG_LENGTH]
    } else {
        s
    }
}

/// HTTP header for matched priority level configuration UID.
pub const HEADER_MATCHED_PRIORITY_LEVEL_UID: &str =
    "X-Kubernetes-PF-PriorityLevel-UID";

/// HTTP header for matched flow schema UID.
pub const HEADER_MATCHED_FLOW_SCHEMA_UID: &str =
    "X-Kubernetes-PF-FlowSchema-UID";
