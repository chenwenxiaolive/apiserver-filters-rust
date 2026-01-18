//! Classification types for Priority and Fairness.

use apiserver_filters_core::UID;
use serde::{Deserialize, Serialize};

/// PriorityAndFairnessClassification identifies the results of classification
/// for API Priority and Fairness.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriorityAndFairnessClassification {
    /// Name of the FlowSchema that matched this request.
    pub flow_schema_name: String,

    /// UID of the FlowSchema that matched this request.
    pub flow_schema_uid: UID,

    /// Name of the PriorityLevelConfiguration for this request.
    pub priority_level_name: String,

    /// UID of the PriorityLevelConfiguration for this request.
    pub priority_level_uid: UID,
}

impl PriorityAndFairnessClassification {
    /// Creates a new classification result.
    pub fn new(
        flow_schema_name: impl Into<String>,
        flow_schema_uid: impl Into<UID>,
        priority_level_name: impl Into<String>,
        priority_level_uid: impl Into<UID>,
    ) -> Self {
        Self {
            flow_schema_name: flow_schema_name.into(),
            flow_schema_uid: flow_schema_uid.into(),
            priority_level_name: priority_level_name.into(),
            priority_level_uid: priority_level_uid.into(),
        }
    }
}
