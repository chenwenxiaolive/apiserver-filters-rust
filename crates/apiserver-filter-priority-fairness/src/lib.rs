//! Priority and Fairness filter for Kubernetes API server.
//!
//! This module implements the API Priority and Fairness (APF) system that provides
//! fine-grained flow control for API server requests.

mod classification;
mod concurrency_broker;
mod controller;
pub mod debug;
mod flow_schema;
mod flowcontrol;
pub mod handler;
mod metrics;
mod priority_level;
mod queue;
pub mod testing;
mod validation;
mod watch_tracker;
mod watermark;
mod work_estimate;

pub use classification::PriorityAndFairnessClassification;
pub use concurrency_broker::{ConcurrencyBroker, ConcurrencyBrokerStats, ConcurrencyLevelStats};
pub use controller::ApfController;
pub use flow_schema::{
    FlowDistinguisher, FlowSchemaConfig, MatchPredicate, ResourceRule, ServiceAccountSubject,
    SubjectRule,
};
pub use flowcontrol::{
    AsyncFlowControlInterface, DefaultMaxSeatsTracker, DroppedRequestsTracker, FlowControlInterface,
    FlowSchema, ForgetWatchFunc, HandleAsyncResult, InitializationSignal, MaxSeatsTracker,
    PriorityLevelConfiguration, RequestDigest, RetryAfterConfig,
};
pub use handler::{PriorityAndFairnessConfig, PriorityAndFairnessHandler, PriorityAndFairnessLayer, Service, Layer};
pub use metrics::start_watermark_maintenance;
pub use priority_level::{ConfigStats, PriorityLevelConfig, QueueLevelStats};
pub use queue::{compute_flow_hash, EnqueueError, QueuedRequest, QueueSet, QueueSetConfig, QueueSetStats};
pub use validation::{Validate, ValidationCollector, ValidationError, ValidationResult};
pub use watch_tracker::{WatchInfo, WatchStats, WatchTracker};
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
