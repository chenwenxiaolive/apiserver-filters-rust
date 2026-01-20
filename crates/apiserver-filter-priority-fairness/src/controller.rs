//! APF Controller implementation.
//!
//! This module provides the actual FlowControlInterface implementation
//! that uses queue sets for fair queuing.

use crate::flowcontrol::{
    AsyncFlowControlInterface, FlowControlInterface, FlowSchema, ForgetWatchFunc,
    HandleAsyncResult, NoteFn, PriorityLevelConfiguration, QueueNoteFn, RequestDigest,
    WorkEstimatorFn,
};
use crate::metrics;
use crate::queue::{compute_flow_hash, EnqueueError, QueueSet, QueueSetConfig};

use apiserver_filters_core::RequestInfo;
use parking_lot::{Mutex, RwLock};
use regex::Regex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

/// Information about an active watch request.
#[derive(Debug, Clone)]
pub struct WatchInfo {
    /// Unique identifier for this watch.
    pub id: u64,

    /// API group being watched.
    pub api_group: String,

    /// Resource being watched.
    pub resource: String,

    /// Namespace being watched (empty for cluster-scoped).
    pub namespace: String,

    /// Name of specific resource being watched (empty for all).
    pub name: String,

    /// Username of the watcher.
    pub username: String,

    /// When the watch was registered.
    pub registered_at: Instant,
}

/// Identifier for grouping similar watches.
/// Watches are considered similar if they have the same apiGroup, resource, namespace and name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WatchIdentifier {
    api_group: String,
    resource: String,
    namespace: String,
    name: String,
}

/// Read-only verbs that don't affect watches.
const READ_ONLY_VERBS: &[&str] = &["get", "list", "watch", "proxy"];

/// Tracker for active watch requests.
pub struct WatchTracker {
    /// Active watches by ID.
    watches: RwLock<HashMap<u64, WatchInfo>>,

    /// Watch count by identifier for efficient interested watch counting.
    watch_count: RwLock<HashMap<WatchIdentifier, usize>>,

    /// Next watch ID.
    next_id: AtomicU64,

    /// Maximum number of concurrent watches (0 = unlimited).
    max_watches: u64,
}

impl WatchTracker {
    /// Creates a new watch tracker.
    pub fn new() -> Self {
        Self {
            watches: RwLock::new(HashMap::new()),
            watch_count: RwLock::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            max_watches: 0, // unlimited by default
        }
    }

    /// Creates a watch tracker with a maximum watch limit.
    pub fn with_max_watches(max_watches: u64) -> Self {
        Self {
            watches: RwLock::new(HashMap::new()),
            watch_count: RwLock::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            max_watches,
        }
    }

    /// Registers a new watch, returns the watch ID if successful.
    pub fn register(&self, request_info: &RequestInfo, username: &str) -> Option<u64> {
        let watches = self.watches.read();

        // Check capacity if limited
        if self.max_watches > 0 && watches.len() as u64 >= self.max_watches {
            warn!(
                current = watches.len(),
                max = self.max_watches,
                "watch capacity exceeded"
            );
            return None;
        }
        drop(watches);

        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let info = WatchInfo {
            id,
            api_group: request_info.api_group.clone(),
            resource: request_info.resource.clone(),
            namespace: request_info.namespace.clone(),
            name: request_info.name.clone(),
            username: username.to_string(),
            registered_at: Instant::now(),
        };

        let identifier = WatchIdentifier {
            api_group: request_info.api_group.clone(),
            resource: request_info.resource.clone(),
            namespace: request_info.namespace.clone(),
            name: request_info.name.clone(),
        };

        let mut watches = self.watches.write();
        watches.insert(id, info);

        // Update watch count
        let mut watch_count = self.watch_count.write();
        *watch_count.entry(identifier).or_insert(0) += 1;

        debug!(
            watch_id = id,
            resource = %request_info.resource,
            namespace = %request_info.namespace,
            username = %username,
            total_watches = watches.len(),
            "watch registered"
        );

        Some(id)
    }

    /// Unregisters a watch by ID.
    pub fn unregister(&self, id: u64) {
        let mut watches = self.watches.write();
        if let Some(info) = watches.remove(&id) {
            let duration = info.registered_at.elapsed();

            // Update watch count
            let identifier = WatchIdentifier {
                api_group: info.api_group.clone(),
                resource: info.resource.clone(),
                namespace: info.namespace.clone(),
                name: info.name.clone(),
            };

            let mut watch_count = self.watch_count.write();
            if let Some(count) = watch_count.get_mut(&identifier) {
                *count -= 1;
                if *count == 0 {
                    watch_count.remove(&identifier);
                }
            }

            debug!(
                watch_id = id,
                resource = %info.resource,
                duration_ms = duration.as_millis(),
                remaining_watches = watches.len(),
                "watch unregistered"
            );
        }
    }

    /// Returns the number of watches that are potentially interested in a request.
    /// This is used for estimating the cost of mutating requests.
    ///
    /// The interested watches include:
    /// - watches for all objects of a resource type (no namespace and name specified)
    /// - watches for all objects of a resource type in the same namespace (no name specified)
    /// - watches interested in this particular object
    pub fn get_interested_watch_count(&self, request_info: &RequestInfo) -> usize {
        // Read-only requests don't affect watches
        let verb = request_info.verb.to_string().to_lowercase();
        if READ_ONLY_VERBS.contains(&verb.as_str()) {
            return 0;
        }

        let watch_count = self.watch_count.read();
        let mut result = 0;

        // Watch for all objects of this resource type (cluster-wide)
        let cluster_wide = WatchIdentifier {
            api_group: request_info.api_group.clone(),
            resource: request_info.resource.clone(),
            namespace: String::new(),
            name: String::new(),
        };
        result += watch_count.get(&cluster_wide).copied().unwrap_or(0);

        // Watch for all objects in the same namespace
        if !request_info.namespace.is_empty() {
            let namespace_wide = WatchIdentifier {
                api_group: request_info.api_group.clone(),
                resource: request_info.resource.clone(),
                namespace: request_info.namespace.clone(),
                name: String::new(),
            };
            result += watch_count.get(&namespace_wide).copied().unwrap_or(0);
        }

        // Watch for this specific object
        if !request_info.name.is_empty() {
            let specific = WatchIdentifier {
                api_group: request_info.api_group.clone(),
                resource: request_info.resource.clone(),
                namespace: request_info.namespace.clone(),
                name: request_info.name.clone(),
            };
            result += watch_count.get(&specific).copied().unwrap_or(0);
        }

        result
    }

    /// Returns the current number of active watches.
    pub fn active_count(&self) -> usize {
        self.watches.read().len()
    }

    /// Returns statistics about active watches.
    pub fn stats(&self) -> WatchStats {
        let watches = self.watches.read();
        let mut by_resource: HashMap<String, usize> = HashMap::new();
        let mut by_user: HashMap<String, usize> = HashMap::new();

        for info in watches.values() {
            *by_resource.entry(info.resource.clone()).or_insert(0) += 1;
            *by_user.entry(info.username.clone()).or_insert(0) += 1;
        }

        WatchStats {
            total: watches.len(),
            by_resource,
            by_user,
        }
    }
}

impl Default for WatchTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// Statistics about active watches.
#[derive(Debug, Clone)]
pub struct WatchStats {
    /// Total number of active watches.
    pub total: usize,

    /// Watches grouped by resource.
    pub by_resource: HashMap<String, usize>,

    /// Watches grouped by user.
    pub by_user: HashMap<String, usize>,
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
    pub fn validate(&self) -> crate::validation::ValidationResult<()> {
        use crate::validation::ValidationCollector;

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

/// Configuration for a flow schema.
#[derive(Debug, Clone)]
pub struct FlowSchemaConfig {
    /// Name of the flow schema.
    pub name: String,

    /// UID of the flow schema.
    pub uid: String,

    /// Name of the priority level this flow schema maps to.
    pub priority_level_name: String,

    /// Distinguisher method for flow grouping.
    pub distinguisher: FlowDistinguisher,

    /// Matching predicate (simplified).
    pub match_predicate: MatchPredicate,
}

impl FlowSchemaConfig {
    /// Creates a new flow schema configuration.
    pub fn new(
        name: impl Into<String>,
        uid: impl Into<String>,
        priority_level_name: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            uid: uid.into(),
            priority_level_name: priority_level_name.into(),
            distinguisher: FlowDistinguisher::ByUser,
            match_predicate: MatchPredicate::All,
        }
    }

    /// Sets the distinguisher.
    pub fn with_distinguisher(mut self, distinguisher: FlowDistinguisher) -> Self {
        self.distinguisher = distinguisher;
        self
    }

    /// Sets the match predicate.
    pub fn with_match_predicate(mut self, predicate: MatchPredicate) -> Self {
        self.match_predicate = predicate;
        self
    }

    /// Validates the configuration and returns errors if invalid.
    ///
    /// Validation rules:
    /// - `name` must not be empty
    /// - `uid` must not be empty
    /// - `priority_level_name` must not be empty
    pub fn validate(&self) -> crate::validation::ValidationResult<()> {
        use crate::validation::ValidationCollector;

        let mut v = ValidationCollector::new();

        v.require_non_empty("name", &self.name);
        v.require_non_empty("uid", &self.uid);
        v.require_non_empty("priority_level_name", &self.priority_level_name);

        v.finish()
    }

    /// Validates the configuration including checking that the priority level exists.
    pub fn validate_with_priority_levels(
        &self,
        priority_levels: &[String],
    ) -> crate::validation::ValidationResult<()> {
        use crate::validation::{ValidationCollector, ValidationError};

        let mut v = ValidationCollector::new();

        v.require_non_empty("name", &self.name);
        v.require_non_empty("uid", &self.uid);
        v.require_non_empty("priority_level_name", &self.priority_level_name);

        if !priority_levels.contains(&self.priority_level_name) {
            v.add(ValidationError::ReferenceNotFound {
                field: "priority_level_name",
                reference: self.priority_level_name.clone(),
            });
        }

        v.finish()
    }

    /// Returns whether the configuration is valid.
    pub fn is_valid(&self) -> bool {
        self.validate().is_ok()
    }
}

/// Method for distinguishing flows within a priority level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowDistinguisher {
    /// Distinguish by user.
    ByUser,
    /// Distinguish by namespace.
    ByNamespace,
    /// No distinguishing (all requests in same flow).
    None,
}

/// Rule for matching resources in API requests.
#[derive(Debug, Clone, Default)]
pub struct ResourceRule {
    /// Verbs to match. Empty or ["*"] matches all verbs.
    pub verbs: Vec<String>,

    /// API groups to match. Empty or ["*"] matches all groups.
    pub api_groups: Vec<String>,

    /// Resources to match. Empty or ["*"] matches all resources.
    pub resources: Vec<String>,

    /// Namespaces to match. Empty matches all namespaces.
    /// ["*"] matches all namespaced resources.
    pub namespaces: Vec<String>,

    /// Whether to match cluster-scoped resources.
    pub cluster_scope: bool,
}

impl ResourceRule {
    /// Creates a new resource rule that matches all.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the verbs to match.
    pub fn with_verbs(mut self, verbs: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.verbs = verbs.into_iter().map(|v| v.into()).collect();
        self
    }

    /// Sets the API groups to match.
    pub fn with_api_groups(mut self, groups: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.api_groups = groups.into_iter().map(|g| g.into()).collect();
        self
    }

    /// Sets the resources to match.
    pub fn with_resources(
        mut self,
        resources: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.resources = resources.into_iter().map(|r| r.into()).collect();
        self
    }

    /// Sets the namespaces to match.
    pub fn with_namespaces(
        mut self,
        namespaces: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.namespaces = namespaces.into_iter().map(|n| n.into()).collect();
        self
    }

    /// Sets whether to match cluster-scoped resources.
    pub fn with_cluster_scope(mut self, cluster_scope: bool) -> Self {
        self.cluster_scope = cluster_scope;
        self
    }

    /// Checks if this rule matches the given request.
    pub fn matches(&self, request_info: &apiserver_filters_core::RequestInfo) -> bool {
        // Match verbs
        if !self.verbs.is_empty() && !self.verbs.contains(&"*".to_string()) {
            let verb_str = format!("{:?}", request_info.verb).to_lowercase();
            if !self.verbs.iter().any(|v| v.to_lowercase() == verb_str) {
                return false;
            }
        }

        // Match API groups
        if !self.api_groups.is_empty()
            && !self.api_groups.contains(&"*".to_string())
            && !self.api_groups.contains(&request_info.api_group)
        {
            return false;
        }

        // Match resources
        if !self.resources.is_empty()
            && !self.resources.contains(&"*".to_string())
            && !self.resources.contains(&request_info.resource)
        {
            return false;
        }

        // Match namespaces
        let is_namespaced = !request_info.namespace.is_empty();
        if is_namespaced {
            if !self.namespaces.is_empty()
                && !self.namespaces.contains(&"*".to_string())
                && !self.namespaces.contains(&request_info.namespace)
            {
                return false;
            }
        } else {
            // Cluster-scoped resource
            if !self.cluster_scope && !self.namespaces.is_empty() {
                return false;
            }
        }

        true
    }
}

/// Rule for matching subjects (users, groups, service accounts).
#[derive(Debug, Clone, Default)]
pub struct SubjectRule {
    /// Users to match. Empty matches none for Users kind.
    pub users: Vec<String>,

    /// Groups to match. Empty matches none for Group kind.
    pub groups: Vec<String>,

    /// Service accounts to match (format: "namespace:name").
    pub service_accounts: Vec<ServiceAccountSubject>,
}

/// Service account subject for matching.
#[derive(Debug, Clone)]
pub struct ServiceAccountSubject {
    /// Namespace of the service account. "*" matches all namespaces.
    pub namespace: String,

    /// Name of the service account. "*" matches all names.
    pub name: String,
}

impl ServiceAccountSubject {
    /// Creates a new service account subject.
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
        }
    }

    /// Matches a username that looks like a service account.
    pub fn matches(&self, username: &str) -> bool {
        // Service account usernames are: "system:serviceaccount:<namespace>:<name>"
        if let Some(rest) = username.strip_prefix("system:serviceaccount:") {
            if let Some((ns, name)) = rest.split_once(':') {
                let ns_match = self.namespace == "*" || self.namespace == ns;
                let name_match = self.name == "*" || self.name == name;
                return ns_match && name_match;
            }
        }
        false
    }
}

impl SubjectRule {
    /// Creates a new subject rule.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the users to match.
    pub fn with_users(mut self, users: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.users = users.into_iter().map(|u| u.into()).collect();
        self
    }

    /// Sets the groups to match.
    pub fn with_groups(mut self, groups: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.groups = groups.into_iter().map(|g| g.into()).collect();
        self
    }

    /// Adds a service account to match.
    pub fn with_service_account(mut self, namespace: impl Into<String>, name: impl Into<String>) -> Self {
        self.service_accounts.push(ServiceAccountSubject::new(namespace, name));
        self
    }

    /// Checks if this rule matches the given user.
    pub fn matches(&self, user: &apiserver_filters_core::UserInfo) -> bool {
        // Check direct user match
        if !self.users.is_empty()
            && (self.users.contains(&"*".to_string()) || self.users.contains(&user.username)) {
                return true;
            }

        // Check group match
        if !self.groups.is_empty() {
            for group in &user.groups {
                if self.groups.contains(&"*".to_string()) || self.groups.contains(group) {
                    return true;
                }
            }
        }

        // Check service account match
        for sa in &self.service_accounts {
            if sa.matches(&user.username) {
                return true;
            }
        }

        // If no rules specified, don't match
        if self.users.is_empty() && self.groups.is_empty() && self.service_accounts.is_empty() {
            return false;
        }

        false
    }
}

/// Predicate for matching requests to flow schemas.
#[derive(Debug, Clone)]
pub enum MatchPredicate {
    /// Matches all requests.
    All,
    /// Matches requests from specific users.
    Users(Vec<String>),
    /// Matches requests to specific resources.
    Resources(Vec<String>),
    /// Matches requests to specific namespaces.
    Namespaces(Vec<String>),
    /// Matches requests from users matching a regex pattern.
    UserRegex(Regex),
    /// Matches requests to resources matching a regex pattern.
    ResourceRegex(Regex),
    /// Matches requests to namespaces matching a regex pattern.
    NamespaceRegex(Regex),
    /// Matches based on resource rules.
    ResourceRule(ResourceRule),
    /// Matches based on subject rules.
    SubjectRule(SubjectRule),
    /// Matches if both predicates match (AND).
    And(Box<MatchPredicate>, Box<MatchPredicate>),
    /// Matches if either predicate matches (OR).
    Or(Box<MatchPredicate>, Box<MatchPredicate>),
    /// Matches if the predicate does not match (NOT).
    Not(Box<MatchPredicate>),
}

impl MatchPredicate {
    /// Checks if the predicate matches the given request.
    pub fn matches(&self, digest: &RequestDigest) -> bool {
        match self {
            MatchPredicate::All => true,
            MatchPredicate::Users(users) => users.contains(&digest.user.username),
            MatchPredicate::Resources(resources) => {
                resources.contains(&digest.request_info.resource)
            }
            MatchPredicate::Namespaces(namespaces) => {
                namespaces.contains(&digest.request_info.namespace)
            }
            MatchPredicate::UserRegex(regex) => regex.is_match(&digest.user.username),
            MatchPredicate::ResourceRegex(regex) => regex.is_match(&digest.request_info.resource),
            MatchPredicate::NamespaceRegex(regex) => {
                regex.is_match(&digest.request_info.namespace)
            }
            MatchPredicate::ResourceRule(rule) => rule.matches(&digest.request_info),
            MatchPredicate::SubjectRule(rule) => rule.matches(&digest.user),
            MatchPredicate::And(left, right) => left.matches(digest) && right.matches(digest),
            MatchPredicate::Or(left, right) => left.matches(digest) || right.matches(digest),
            MatchPredicate::Not(inner) => !inner.matches(digest),
        }
    }

    /// Creates an AND predicate combining two predicates.
    pub fn and(self, other: MatchPredicate) -> MatchPredicate {
        MatchPredicate::And(Box::new(self), Box::new(other))
    }

    /// Creates an OR predicate combining two predicates.
    pub fn or(self, other: MatchPredicate) -> MatchPredicate {
        MatchPredicate::Or(Box::new(self), Box::new(other))
    }

    /// Creates a NOT predicate negating this predicate.
    #[allow(clippy::should_implement_trait)]
    pub fn not(self) -> MatchPredicate {
        MatchPredicate::Not(Box::new(self))
    }

    /// Creates a UserRegex predicate from a pattern string.
    /// Returns None if the pattern is not a valid regex.
    pub fn user_regex(pattern: &str) -> Option<MatchPredicate> {
        Regex::new(pattern).ok().map(MatchPredicate::UserRegex)
    }

    /// Creates a ResourceRegex predicate from a pattern string.
    /// Returns None if the pattern is not a valid regex.
    pub fn resource_regex(pattern: &str) -> Option<MatchPredicate> {
        Regex::new(pattern).ok().map(MatchPredicate::ResourceRegex)
    }

    /// Creates a NamespaceRegex predicate from a pattern string.
    /// Returns None if the pattern is not a valid regex.
    pub fn namespace_regex(pattern: &str) -> Option<MatchPredicate> {
        Regex::new(pattern).ok().map(MatchPredicate::NamespaceRegex)
    }
}

/// Broker for managing excess capacity sharing across priority levels.
///
/// This component implements the excess capacity sharing algorithm where:
/// 1. Each priority level has an assured concurrency (guaranteed minimum)
/// 2. Each priority level has a concurrency limit (maximum capacity)
/// 3. Unused capacity from one level can be borrowed by others
/// 4. Excess capacity is distributed proportionally based on assured shares
pub struct ConcurrencyBroker {
    /// Total system concurrency capacity.
    total_capacity: AtomicU64,

    /// Currently used capacity across all priority levels.
    used_capacity: AtomicU64,

    /// Map of priority level name to its assured concurrency.
    assured_concurrency: RwLock<HashMap<String, u64>>,

    /// Map of priority level name to its current usage.
    current_usage: RwLock<HashMap<String, u64>>,

    /// Map of priority level name to its configured limit.
    configured_limits: RwLock<HashMap<String, u64>>,
}

impl ConcurrencyBroker {
    /// Creates a new concurrency broker.
    pub fn new() -> Self {
        Self {
            total_capacity: AtomicU64::new(0),
            used_capacity: AtomicU64::new(0),
            assured_concurrency: RwLock::new(HashMap::new()),
            current_usage: RwLock::new(HashMap::new()),
            configured_limits: RwLock::new(HashMap::new()),
        }
    }

    /// Creates a broker with the given total capacity.
    pub fn with_capacity(capacity: u64) -> Self {
        Self {
            total_capacity: AtomicU64::new(capacity),
            used_capacity: AtomicU64::new(0),
            assured_concurrency: RwLock::new(HashMap::new()),
            current_usage: RwLock::new(HashMap::new()),
            configured_limits: RwLock::new(HashMap::new()),
        }
    }

    /// Sets the total system capacity.
    pub fn set_total_capacity(&self, capacity: u64) {
        self.total_capacity.store(capacity, Ordering::SeqCst);
    }

    /// Registers a priority level with its assured concurrency and limit.
    pub fn register_priority_level(&self, name: &str, assured: u64, limit: u64) {
        let mut assured_map = self.assured_concurrency.write();
        assured_map.insert(name.to_string(), assured);

        let mut limits_map = self.configured_limits.write();
        limits_map.insert(name.to_string(), limit);

        let mut usage_map = self.current_usage.write();
        usage_map.entry(name.to_string()).or_insert(0);
    }

    /// Unregisters a priority level.
    pub fn unregister_priority_level(&self, name: &str) {
        let mut assured_map = self.assured_concurrency.write();
        assured_map.remove(name);

        let mut limits_map = self.configured_limits.write();
        limits_map.remove(name);

        let mut usage_map = self.current_usage.write();
        usage_map.remove(name);
    }

    /// Updates the assured concurrency and limit for a priority level.
    pub fn update_priority_level(&self, name: &str, assured: u64, limit: u64) {
        let mut assured_map = self.assured_concurrency.write();
        assured_map.insert(name.to_string(), assured);

        let mut limits_map = self.configured_limits.write();
        limits_map.insert(name.to_string(), limit);
    }

    /// Updates just the assured concurrency for a priority level.
    pub fn update_assured_concurrency(&self, name: &str, assured: u64) {
        let mut assured_map = self.assured_concurrency.write();
        assured_map.insert(name.to_string(), assured);
    }

    /// Returns the total capacity.
    pub fn total_capacity(&self) -> u64 {
        self.total_capacity.load(Ordering::SeqCst)
    }

    /// Returns the currently used capacity.
    pub fn used_capacity(&self) -> u64 {
        self.used_capacity.load(Ordering::SeqCst)
    }

    /// Returns the available (unused) capacity.
    pub fn available_capacity(&self) -> u64 {
        let total = self.total_capacity.load(Ordering::SeqCst);
        let used = self.used_capacity.load(Ordering::SeqCst);
        total.saturating_sub(used)
    }

    /// Attempts to acquire capacity for a priority level.
    ///
    /// # Arguments
    /// * `name` - The priority level name
    /// * `seats` - Number of seats to acquire
    /// * `level_limit` - The priority level's configured limit
    ///
    /// # Returns
    /// Returns true if capacity was acquired, false otherwise.
    pub fn try_acquire(&self, name: &str, seats: u64, level_limit: u64) -> bool {
        let assured_map = self.assured_concurrency.read();
        let assured = assured_map.get(name).copied().unwrap_or(0);
        drop(assured_map);

        let mut usage_map = self.current_usage.write();
        let current = usage_map.get(name).copied().unwrap_or(0);
        let new_usage = current + seats;

        // Check if within the level's configured limit
        if new_usage > level_limit {
            return false;
        }

        // If within assured concurrency, always allow
        if new_usage <= assured {
            usage_map.insert(name.to_string(), new_usage);
            self.used_capacity.fetch_add(seats, Ordering::SeqCst);
            return true;
        }

        // Otherwise, check if there's excess capacity available
        let total = self.total_capacity.load(Ordering::SeqCst);
        let used = self.used_capacity.load(Ordering::SeqCst);

        if used + seats <= total {
            // There's excess capacity, allow borrowing
            usage_map.insert(name.to_string(), new_usage);
            self.used_capacity.fetch_add(seats, Ordering::SeqCst);
            return true;
        }

        false
    }

    /// Releases capacity for a priority level.
    pub fn release(&self, name: &str, seats: u64) {
        let mut usage_map = self.current_usage.write();
        if let Some(current) = usage_map.get_mut(name) {
            *current = current.saturating_sub(seats);
        }
        self.used_capacity.fetch_sub(seats, Ordering::SeqCst);
    }

    /// Returns the current usage for a priority level.
    pub fn get_usage(&self, name: &str) -> u64 {
        let usage_map = self.current_usage.read();
        usage_map.get(name).copied().unwrap_or(0)
    }

    /// Returns whether a priority level is using borrowed capacity.
    pub fn is_borrowing(&self, name: &str) -> bool {
        let assured_map = self.assured_concurrency.read();
        let assured = assured_map.get(name).copied().unwrap_or(0);
        drop(assured_map);

        let usage_map = self.current_usage.read();
        let current = usage_map.get(name).copied().unwrap_or(0);

        current > assured
    }

    /// Returns the sum of all assured concurrency values.
    pub fn sum_assured(&self) -> u64 {
        let assured_map = self.assured_concurrency.read();
        assured_map.values().sum()
    }

    /// Computes how much capacity a priority level can lend to others.
    ///
    /// A level can lend capacity when its current usage is below its assured concurrency.
    /// The lendable amount is the difference between assured and current usage.
    pub fn lendable_capacity(&self, name: &str) -> u64 {
        let assured_map = self.assured_concurrency.read();
        let assured = assured_map.get(name).copied().unwrap_or(0);
        drop(assured_map);

        let usage_map = self.current_usage.read();
        let current = usage_map.get(name).copied().unwrap_or(0);

        assured.saturating_sub(current)
    }

    /// Computes the total lendable capacity across all priority levels.
    pub fn total_lendable_capacity(&self) -> u64 {
        let assured_map = self.assured_concurrency.read();
        let usage_map = self.current_usage.read();

        let mut total_lendable = 0u64;
        for (name, &assured) in assured_map.iter() {
            let usage = usage_map.get(name).copied().unwrap_or(0);
            total_lendable += assured.saturating_sub(usage);
        }
        total_lendable
    }

    /// Computes the effective limit for a priority level.
    ///
    /// The effective limit is the minimum of:
    /// 1. The configured limit for this level
    /// 2. The assured concurrency plus fair share of borrowable capacity
    ///
    /// Fair share of borrowable capacity is computed proportionally based on
    /// the level's assured concurrency relative to the sum of all assured values.
    ///
    /// # Arguments
    /// * `name` - The priority level name
    ///
    /// # Returns
    /// The effective concurrency limit for this level.
    pub fn compute_effective_limit(&self, name: &str) -> u64 {
        let assured_map = self.assured_concurrency.read();
        let limits_map = self.configured_limits.read();
        let _usage_map = self.current_usage.read();

        let my_assured = assured_map.get(name).copied().unwrap_or(0);
        let my_limit = limits_map.get(name).copied().unwrap_or(my_assured);

        // Sum of all assured concurrency values
        let sum_assured: u64 = assured_map.values().sum();
        if sum_assured == 0 {
            return my_limit;
        }

        // Calculate total lendable capacity from other levels
        let total = self.total_capacity.load(Ordering::SeqCst);
        let used = self.used_capacity.load(Ordering::SeqCst);
        let global_available = total.saturating_sub(used);

        // Calculate fair share of borrowable capacity
        // Each level gets a share proportional to its assured concurrency
        let fair_share = if sum_assured > 0 {
            (global_available as f64 * my_assured as f64 / sum_assured as f64).floor() as u64
        } else {
            0
        };

        // Effective limit is assured + fair share, capped at configured limit
        

        my_assured.saturating_add(fair_share).min(my_limit)
    }

    /// Checks if a priority level should yield borrowed capacity.
    ///
    /// A level should yield when:
    /// 1. It is using more than its assured concurrency (borrowing)
    /// 2. Another level needs capacity but is below its assured concurrency
    ///
    /// This is used to implement fair capacity reclamation.
    pub fn should_yield(&self, name: &str) -> bool {
        let assured_map = self.assured_concurrency.read();
        let usage_map = self.current_usage.read();

        let my_assured = assured_map.get(name).copied().unwrap_or(0);
        let my_usage = usage_map.get(name).copied().unwrap_or(0);

        // Not borrowing, no need to yield
        if my_usage <= my_assured {
            return false;
        }

        // Check if any other level needs capacity (is starved)
        for (other_name, &other_assured) in assured_map.iter() {
            if other_name == name {
                continue;
            }
            let other_usage = usage_map.get(other_name).copied().unwrap_or(0);
            // Another level is below its assured concurrency - it's starved
            if other_usage < other_assured {
                return true;
            }
        }

        false
    }

    /// Returns statistics about capacity sharing.
    pub fn stats(&self) -> ConcurrencyBrokerStats {
        let total = self.total_capacity.load(Ordering::SeqCst);
        let used = self.used_capacity.load(Ordering::SeqCst);
        let usage_map = self.current_usage.read();
        let assured_map = self.assured_concurrency.read();
        let limits_map = self.configured_limits.read();

        // Sum of all assured for fair share calculation
        let sum_assured: u64 = assured_map.values().sum();
        let global_available = total.saturating_sub(used);

        let mut level_stats = HashMap::new();
        for (name, &usage) in usage_map.iter() {
            let assured = assured_map.get(name).copied().unwrap_or(0);
            let configured_limit = limits_map.get(name).copied().unwrap_or(assured);
            let borrowed = usage.saturating_sub(assured);
            let lendable = assured.saturating_sub(usage);

            // Calculate fair share of borrowable capacity
            let fair_share = if sum_assured > 0 {
                (global_available as f64 * assured as f64 / sum_assured as f64).floor() as u64
            } else {
                0
            };
            let effective_limit = assured.saturating_add(fair_share).min(configured_limit);

            level_stats.insert(name.clone(), ConcurrencyLevelStats {
                assured,
                configured_limit,
                effective_limit,
                current_usage: usage,
                borrowed,
                lendable,
            });
        }

        ConcurrencyBrokerStats {
            total_capacity: total,
            used_capacity: used,
            available_capacity: total.saturating_sub(used),
            sum_assured,
            level_stats,
        }
    }
}

impl Default for ConcurrencyBroker {
    fn default() -> Self {
        Self::new()
    }
}

/// Statistics for the concurrency broker.
#[derive(Debug, Clone)]
pub struct ConcurrencyBrokerStats {
    /// Total system capacity.
    pub total_capacity: u64,

    /// Currently used capacity.
    pub used_capacity: u64,

    /// Available (unused) capacity.
    pub available_capacity: u64,

    /// Sum of all assured concurrency values.
    pub sum_assured: u64,

    /// Per-level statistics.
    pub level_stats: HashMap<String, ConcurrencyLevelStats>,
}

/// Statistics for a single priority level's concurrency.
#[derive(Debug, Clone)]
pub struct ConcurrencyLevelStats {
    /// Assured concurrency for this level.
    pub assured: u64,

    /// Configured maximum limit for this level.
    pub configured_limit: u64,

    /// Effective limit including fair share of borrowable capacity.
    pub effective_limit: u64,

    /// Current usage.
    pub current_usage: u64,

    /// Amount of borrowed capacity (usage above assured).
    pub borrowed: u64,

    /// Amount of lendable capacity (assured minus usage).
    pub lendable: u64,
}

/// State for a priority level including its queue set.
struct PriorityLevelState {
    /// Configuration for this priority level.
    config: PriorityLevelConfig,

    /// Queue set for this priority level (None if exempt).
    queue_set: Option<Arc<QueueSet>>,
}

impl PriorityLevelState {
    fn new(config: PriorityLevelConfig) -> Self {
        let queue_set = if config.exempt {
            None
        } else {
            let qs_config = QueueSetConfig::new(&config.name, config.concurrency_limit)
                .with_num_queues(config.num_queues)
                .with_queue_length_limit(config.queue_length_limit)
                .with_hand_size(config.hand_size);
            Some(Arc::new(QueueSet::new(qs_config)))
        };

        Self { config, queue_set }
    }
}

/// Inner state of the APF Controller (wrapped in Arc for cloning).
struct ApfControllerInner {
    /// Priority levels by name.
    priority_levels: RwLock<HashMap<String, Arc<Mutex<PriorityLevelState>>>>,

    /// Flow schemas in priority order.
    flow_schemas: RwLock<Vec<FlowSchemaConfig>>,

    /// Default priority level name for unmatched requests.
    default_priority_level: String,

    /// Watch tracker for managing active watches.
    watch_tracker: Arc<WatchTracker>,
}

/// The APF Controller that implements FlowControlInterface.
///
/// This struct is cheaply clonable (just an Arc clone) and can be shared
/// across async tasks safely.
#[derive(Clone)]
pub struct ApfController {
    inner: Arc<ApfControllerInner>,
}

impl ApfController {
    /// Creates a new APF controller.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(ApfControllerInner {
                priority_levels: RwLock::new(HashMap::new()),
                flow_schemas: RwLock::new(Vec::new()),
                default_priority_level: "global-default".to_string(),
                watch_tracker: Arc::new(WatchTracker::new()),
            }),
        }
    }

    /// Creates a new APF controller with configuration.
    pub fn with_config(
        priority_levels: Vec<PriorityLevelConfig>,
        flow_schemas: Vec<FlowSchemaConfig>,
        default_priority_level: impl Into<String>,
    ) -> Self {
        let inner = ApfControllerInner {
            priority_levels: RwLock::new(HashMap::new()),
            flow_schemas: RwLock::new(flow_schemas),
            default_priority_level: default_priority_level.into(),
            watch_tracker: Arc::new(WatchTracker::new()),
        };

        // Initialize priority levels
        {
            let mut levels = inner.priority_levels.write();
            for config in priority_levels {
                let state = PriorityLevelState::new(config.clone());
                levels.insert(config.name.clone(), Arc::new(Mutex::new(state)));
            }
        }

        Self { inner: Arc::new(inner) }
    }

    /// Creates a new APF controller with a watch limit.
    pub fn with_watch_limit(max_watches: u64) -> Self {
        Self {
            inner: Arc::new(ApfControllerInner {
                priority_levels: RwLock::new(HashMap::new()),
                flow_schemas: RwLock::new(Vec::new()),
                default_priority_level: "global-default".to_string(),
                watch_tracker: Arc::new(WatchTracker::with_max_watches(max_watches)),
            }),
        }
    }

    /// Returns the watch tracker for direct access to watch statistics.
    pub fn watch_tracker(&self) -> &WatchTracker {
        &self.inner.watch_tracker
    }

    /// Adds a priority level configuration.
    pub fn add_priority_level(&self, config: PriorityLevelConfig) {
        let mut levels = self.inner.priority_levels.write();
        let state = PriorityLevelState::new(config.clone());
        levels.insert(config.name.clone(), Arc::new(Mutex::new(state)));
        info!(priority_level = %config.name, "priority level added");
    }

    /// Adds a flow schema configuration.
    pub fn add_flow_schema(&self, config: FlowSchemaConfig) {
        let mut schemas = self.inner.flow_schemas.write();
        schemas.push(config.clone());
        info!(flow_schema = %config.name, "flow schema added");
    }

    // ========================================================================
    // Dynamic Configuration Update Methods
    // ========================================================================

    /// Updates an existing priority level configuration.
    /// If the priority level doesn't exist, it will be created.
    ///
    /// This method implements lossless configuration updates by:
    /// 1. Draining all waiting requests from the old queue
    /// 2. Creating a new queue set with the updated configuration
    /// 3. Re-enqueuing the drained requests to the new queue
    /// 4. Rejecting requests that couldn't be re-enqueued
    ///
    /// Note: Requests that are currently executing will continue until they complete.
    pub fn update_priority_level(&self, config: PriorityLevelConfig) {
        let mut levels = self.inner.priority_levels.write();
        let name = config.name.clone();

        // Check if updating or creating
        let is_update = levels.contains_key(&name);

        // Drain requests from old queue if updating
        let drained_requests = if is_update {
            if let Some(old_state_arc) = levels.get(&name) {
                let old_state = old_state_arc.lock();
                if let Some(ref old_queue_set) = old_state.queue_set {
                    old_queue_set.drain_all()
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };

        let drained_count = drained_requests.len();

        // Create new state with updated configuration
        let new_state = PriorityLevelState::new(config);

        // Re-enqueue drained requests to the new queue set
        let mut reenqueued_count = 0;
        let mut rejected_count = 0;

        if let Some(ref new_queue_set) = new_state.queue_set {
            for request in drained_requests {
                // Compute flow hash based on user (consistent with ByUser distinguisher)
                let flow_hash = compute_flow_hash(&request.digest.user.username, "", "");

                match new_queue_set.enqueue_existing(request, flow_hash) {
                    Ok(_) => {
                        reenqueued_count += 1;
                    }
                    Err((_, mut failed_request)) => {
                        // Reject the request by sending false through the channel
                        if let Some(tx) = failed_request.execute_tx.take() {
                            let _ = tx.send(false);
                        }
                        rejected_count += 1;
                    }
                }
            }
        } else {
            // New configuration is exempt, reject all drained requests
            for mut request in drained_requests {
                if let Some(tx) = request.execute_tx.take() {
                    let _ = tx.send(false);
                }
                rejected_count += 1;
            }
        }

        levels.insert(name.clone(), Arc::new(Mutex::new(new_state)));

        if is_update {
            info!(
                priority_level = %name,
                drained = drained_count,
                reenqueued = reenqueued_count,
                rejected = rejected_count,
                "priority level updated with lossless migration"
            );
        } else {
            info!(priority_level = %name, "priority level created");
        }
    }

    /// Removes a priority level configuration.
    /// Returns true if the priority level was removed, false if it didn't exist.
    ///
    /// Any requests queued in this priority level will be drained and rejected
    /// by sending false through their execute channels.
    pub fn remove_priority_level(&self, name: &str) -> bool {
        let mut levels = self.inner.priority_levels.write();
        if let Some(old_state_arc) = levels.remove(name) {
            // Drain and reject all queued requests
            let old_state = old_state_arc.lock();
            let rejected_count = if let Some(ref old_queue_set) = old_state.queue_set {
                let drained = old_queue_set.drain_all();
                let count = drained.len();
                for mut request in drained {
                    if let Some(tx) = request.execute_tx.take() {
                        let _ = tx.send(false);
                    }
                }
                count
            } else {
                0
            };

            info!(
                priority_level = %name,
                rejected = rejected_count,
                "priority level removed"
            );
            true
        } else {
            warn!(priority_level = %name, "attempted to remove non-existent priority level");
            false
        }
    }

    /// Updates an existing flow schema configuration by name.
    /// If the flow schema doesn't exist, it will be added at the end.
    pub fn update_flow_schema(&self, config: FlowSchemaConfig) {
        let mut schemas = self.inner.flow_schemas.write();
        let name = config.name.clone();

        // Find and update existing schema
        if let Some(existing) = schemas.iter_mut().find(|s| s.name == name) {
            *existing = config;
            info!(flow_schema = %name, "flow schema updated");
        } else {
            schemas.push(config);
            info!(flow_schema = %name, "flow schema created");
        }
    }

    /// Removes a flow schema configuration by name.
    /// Returns true if the flow schema was removed, false if it didn't exist.
    pub fn remove_flow_schema(&self, name: &str) -> bool {
        let mut schemas = self.inner.flow_schemas.write();
        let len_before = schemas.len();
        schemas.retain(|s| s.name != name);
        let removed = schemas.len() < len_before;

        if removed {
            info!(flow_schema = %name, "flow schema removed");
        } else {
            warn!(flow_schema = %name, "attempted to remove non-existent flow schema");
        }
        removed
    }

    /// Returns a list of all configured priority level names.
    pub fn get_priority_level_names(&self) -> Vec<String> {
        let levels = self.inner.priority_levels.read();
        levels.keys().cloned().collect()
    }

    /// Returns a copy of a specific priority level configuration.
    pub fn get_priority_level(&self, name: &str) -> Option<PriorityLevelConfig> {
        let levels = self.inner.priority_levels.read();
        levels.get(name).map(|state| state.lock().config.clone())
    }

    /// Returns a list of all configured flow schema names.
    pub fn get_flow_schema_names(&self) -> Vec<String> {
        let schemas = self.inner.flow_schemas.read();
        schemas.iter().map(|s| s.name.clone()).collect()
    }

    /// Returns a copy of a specific flow schema configuration.
    pub fn get_flow_schema(&self, name: &str) -> Option<FlowSchemaConfig> {
        let schemas = self.inner.flow_schemas.read();
        schemas.iter().find(|s| s.name == name).cloned()
    }

    /// Replaces all flow schemas with a new list.
    /// The new schemas should be in priority order (first match wins).
    pub fn set_flow_schemas(&self, new_schemas: Vec<FlowSchemaConfig>) {
        let mut schemas = self.inner.flow_schemas.write();
        *schemas = new_schemas;
        info!(count = schemas.len(), "flow schemas replaced");
    }

    /// Returns statistics about the current configuration.
    pub fn config_stats(&self) -> ConfigStats {
        let levels = self.inner.priority_levels.read();
        let schemas = self.inner.flow_schemas.read();

        // Calculate total shares for assured concurrency computation
        let total_shares: u32 = levels
            .values()
            .map(|state| state.lock().config.assured_concurrency_shares)
            .sum();

        // Calculate total nominal concurrency (sum of all non-exempt limits)
        let total_concurrency: u32 = levels
            .values()
            .filter_map(|state| {
                let s = state.lock();
                if s.config.exempt {
                    None
                } else {
                    Some(s.config.concurrency_limit)
                }
            })
            .sum();

        let mut queue_stats: HashMap<String, QueueLevelStats> = HashMap::new();

        for (name, state) in levels.iter() {
            let state = state.lock();

            // Calculate assured concurrency limit from shares
            let assured_limit = if total_shares > 0 && state.config.assured_concurrency_shares > 0 {
                // Share-based calculation: (shares / total_shares) * total_concurrency
                let share_fraction = state.config.assured_concurrency_shares as f64 / total_shares as f64;
                (share_fraction * total_concurrency as f64).ceil() as u32
            } else {
                0
            };

            let stats = if let Some(ref qs) = state.queue_set {
                let qs_stats = qs.stats();
                let concurrency_limit = state.config.concurrency_limit as u64;
                let available = concurrency_limit.saturating_sub(qs_stats.executing_seats);
                let is_idle = qs_stats.executing == 0 && qs_stats.waiting == 0;
                QueueLevelStats {
                    concurrency_limit: state.config.concurrency_limit,
                    assured_concurrency_shares: state.config.assured_concurrency_shares,
                    assured_concurrency_limit: assured_limit,
                    num_queues: state.config.num_queues,
                    queued_requests: qs_stats.waiting as usize,
                    executing_requests: qs_stats.executing as usize,
                    available_capacity: available,
                    exempt: false,
                    active_queues: qs_stats.active_queues,
                    is_idle,
                    dispatched_requests: qs_stats.dispatched,
                    rejected_requests: qs_stats.rejected,
                    timedout_requests: qs_stats.timedout,
                    cancelled_requests: qs_stats.cancelled,
                    current_seats: qs_stats.executing_seats as u32,
                    virtual_time: qs_stats.virtual_time,
                }
            } else {
                QueueLevelStats {
                    concurrency_limit: state.config.concurrency_limit,
                    assured_concurrency_shares: state.config.assured_concurrency_shares,
                    assured_concurrency_limit: assured_limit,
                    num_queues: 0,
                    queued_requests: 0,
                    executing_requests: 0,
                    available_capacity: u64::MAX,
                    exempt: true,
                    active_queues: 0,
                    is_idle: true,
                    dispatched_requests: 0,
                    rejected_requests: 0,
                    timedout_requests: 0,
                    cancelled_requests: 0,
                    current_seats: 0,
                    virtual_time: 0.0,
                }
            };
            queue_stats.insert(name.clone(), stats);
        }

        ConfigStats {
            priority_level_count: levels.len(),
            flow_schema_count: schemas.len(),
            queue_stats,
        }
    }

    /// Classifies a request and returns the matching flow schema and priority level.
    fn classify(&self, digest: &RequestDigest) -> (FlowSchemaConfig, PriorityLevelConfig) {
        let schemas = self.inner.flow_schemas.read();
        let levels = self.inner.priority_levels.read();

        // Find matching flow schema
        for schema in schemas.iter() {
            if schema.match_predicate.matches(digest) {
                if let Some(level_state) = levels.get(&schema.priority_level_name) {
                    let state = level_state.lock();
                    return (schema.clone(), state.config.clone());
                }
            }
        }

        // Fall back to default
        let default_schema = FlowSchemaConfig::new(
            "catch-all",
            "catch-all-uid",
            &self.inner.default_priority_level,
        );

        let default_level = if let Some(level_state) = levels.get(&self.inner.default_priority_level) {
            level_state.lock().config.clone()
        } else {
            PriorityLevelConfig::new(&self.inner.default_priority_level, "default-uid", 100)
        };

        (default_schema, default_level)
    }

    /// Computes the flow hash for a request.
    fn compute_flow_hash(&self, digest: &RequestDigest, distinguisher: FlowDistinguisher) -> u64 {
        match distinguisher {
            FlowDistinguisher::ByUser => {
                compute_flow_hash(&digest.user.username, "", "")
            }
            FlowDistinguisher::ByNamespace => {
                compute_flow_hash("", "", &digest.request_info.namespace)
            }
            FlowDistinguisher::None => 0,
        }
    }

    /// Runs the dispatch loop for a priority level.
    pub fn dispatch_priority_level(&self, priority_level_name: &str) -> u32 {
        let levels = self.inner.priority_levels.read();
        if let Some(level_state) = levels.get(priority_level_name) {
            let state = level_state.lock();
            if let Some(ref qs) = state.queue_set {
                return qs.dispatch();
            }
        }
        0
    }

    /// Runs dispatch for all priority levels.
    pub fn dispatch_all(&self) -> u32 {
        let mut total = 0;
        let levels = self.inner.priority_levels.read();
        for level_state in levels.values() {
            let state = level_state.lock();
            if let Some(ref qs) = state.queue_set {
                total += qs.dispatch();
            }
        }
        total
    }

    /// Removes expired requests from all queues.
    pub fn remove_expired(&self) {
        let levels = self.inner.priority_levels.read();
        for (name, level_state) in levels.iter() {
            let state = level_state.lock();
            if let Some(ref qs) = state.queue_set {
                let expired = qs.remove_expired();
                for mut req in expired {
                    // Signal rejection to expired requests
                    if let Some(tx) = req.execute_tx.take() {
                        let _ = tx.send(false);
                    }
                    warn!(
                        priority_level = %name,
                        username = %req.digest.user.username,
                        wait_duration_ms = %req.wait_duration().as_millis(),
                        "request expired in queue"
                    );
                }
            }
        }
    }

    /// Starts a background task that periodically cleans up expired requests.
    /// The cleanup runs at the specified interval.
    /// Returns a JoinHandle for the cleanup task.
    pub fn start_expiration_cleanup(
        &self,
        interval: Duration,
        mut stop: broadcast::Receiver<()>,
    ) -> tokio::task::JoinHandle<()>
    where
        Self: 'static,
    {
        // Collect all queue sets that need cleanup
        let queue_sets: Vec<(String, Arc<QueueSet>)> = {
            let levels = self.inner.priority_levels.read();
            levels
                .iter()
                .filter_map(|(name, level_state)| {
                    let state = level_state.lock();
                    state.queue_set.as_ref().map(|qs| (name.clone(), Arc::clone(qs)))
                })
                .collect()
        };

        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    biased;

                    _ = stop.recv() => {
                        debug!("expiration cleanup task stopping");
                        break;
                    }

                    _ = ticker.tick() => {
                        let mut total_expired = 0;
                        for (name, qs) in &queue_sets {
                            let expired = qs.remove_expired();
                            for mut req in expired {
                                if let Some(tx) = req.execute_tx.take() {
                                    let _ = tx.send(false);
                                }
                                warn!(
                                    priority_level = %name,
                                    username = %req.digest.user.username,
                                    wait_duration_ms = %req.wait_duration().as_millis(),
                                    "request expired in queue"
                                );
                                total_expired += 1;
                            }
                        }
                        if total_expired > 0 {
                            debug!(
                                expired_count = total_expired,
                                "cleaned up expired requests"
                            );
                        }
                    }
                }
            }
        })
    }

    /// Starts background dispatch tasks for all priority levels.
    /// Returns JoinHandles for all dispatch tasks.
    pub fn start_async_dispatch_tasks(
        &self,
        stop: &broadcast::Sender<()>,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        let levels = self.inner.priority_levels.read();
        let mut handles = Vec::new();

        for (name, level_state) in levels.iter() {
            let state = level_state.lock();
            if let Some(ref qs) = state.queue_set {
                let handle = qs.start_async_dispatch(stop.subscribe());
                debug!(priority_level = %name, "started async dispatch task");
                handles.push(handle);
            }
        }

        handles
    }

    /// Starts all background tasks for the APF controller.
    /// This includes:
    /// - Async dispatch tasks for each priority level
    /// - Expiration cleanup task
    ///
    /// Returns all JoinHandles for the background tasks.
    pub fn start_background_tasks(
        &self,
        stop: &broadcast::Sender<()>,
        cleanup_interval: Duration,
    ) -> Vec<tokio::task::JoinHandle<()>>
    where
        Self: 'static,
    {
        let mut handles = self.start_async_dispatch_tasks(stop);
        handles.push(self.start_expiration_cleanup(cleanup_interval, stop.subscribe()));
        info!(
            task_count = handles.len(),
            "started APF background tasks"
        );
        handles
    }
}

impl Default for ApfController {
    fn default() -> Self {
        // Create with sensible defaults
        let exempt_level = PriorityLevelConfig::exempt("exempt", "exempt-uid");
        let system_level = PriorityLevelConfig::new("system", "system-uid", 30);
        let workload_high = PriorityLevelConfig::new("workload-high", "workload-high-uid", 40);
        let workload_low = PriorityLevelConfig::new("workload-low", "workload-low-uid", 100);
        let global_default = PriorityLevelConfig::new("global-default", "global-default-uid", 20);

        let system_schema = FlowSchemaConfig::new("system", "system-uid", "system")
            .with_match_predicate(MatchPredicate::Users(vec![
                "system:kube-scheduler".to_string(),
                "system:kube-controller-manager".to_string(),
            ]));

        let catch_all = FlowSchemaConfig::new("catch-all", "catch-all-uid", "global-default");

        Self::with_config(
            vec![
                exempt_level,
                system_level,
                workload_high,
                workload_low,
                global_default,
            ],
            vec![system_schema, catch_all],
            "global-default",
        )
    }
}

impl FlowControlInterface for ApfController {
    fn handle(
        &self,
        digest: RequestDigest,
        deadline: Option<Instant>,
        note_fn: NoteFn,
        work_estimator: WorkEstimatorFn,
        queue_note_fn: QueueNoteFn,
        execute: Box<dyn FnOnce() + Send>,
    ) -> bool {
        let start_time = Instant::now();

        // Step 1: Classify the request
        let (flow_schema, priority_level) = self.classify(&digest);

        let fs = FlowSchema::new(&flow_schema.name, &flow_schema.uid);
        let pl = PriorityLevelConfiguration::new(&priority_level.name, &priority_level.uid);

        // Notify classification
        note_fn(&fs, &pl, &digest.user.username);

        debug!(
            flow_schema = %flow_schema.name,
            priority_level = %priority_level.name,
            username = %digest.user.username,
            "request classified"
        );

        // Step 2: Get work estimate
        let work_estimate = work_estimator();

        metrics::observe_work_estimated_seats(
            &priority_level.name,
            &flow_schema.name,
            work_estimate.initial_seats,
        );

        // Step 3: Handle exempt priority levels (no queuing)
        if priority_level.exempt {
            debug!(
                priority_level = %priority_level.name,
                "exempt priority level, executing immediately"
            );
            execute();
            return true;
        }

        // Step 4: Get the queue set for this priority level
        let levels = self.inner.priority_levels.read();
        let level_state = match levels.get(&priority_level.name) {
            Some(state) => Arc::clone(state),
            None => {
                warn!(
                    priority_level = %priority_level.name,
                    "priority level not found, rejecting"
                );
                return false;
            }
        };
        drop(levels); // Release read lock

        let state = level_state.lock();
        let queue_set = match &state.queue_set {
            Some(qs) => qs,
            None => {
                // Exempt level without queue set - execute immediately
                drop(state);
                execute();
                return true;
            }
        };

        // Step 5: Try to execute immediately if capacity is available
        if queue_set.can_execute_immediately(work_estimate.initial_seats)
            && queue_set.acquire_capacity(work_estimate.initial_seats) {
                drop(state);

                // Update executing count metric
                metrics::update_executing_count(&priority_level.name, &flow_schema.name, 1);

                debug!(
                    priority_level = %priority_level.name,
                    seats = %work_estimate.initial_seats,
                    "executing immediately without queuing"
                );

                // Execute the request
                execute();

                // Record execution duration
                let exec_duration = start_time.elapsed();
                metrics::observe_execution_duration(
                    &priority_level.name,
                    &flow_schema.name,
                    exec_duration,
                );

                // Update executing count metric (decrement)
                metrics::update_executing_count(&priority_level.name, &flow_schema.name, -1);

                // Release capacity
                let state = level_state.lock();
                if let Some(ref qs) = state.queue_set {
                    qs.release_capacity(work_estimate.initial_seats);
                    // Dispatch any waiting requests
                    qs.dispatch();
                }

                return true;
            }

        // Step 6: Enqueue the request
        let flow_hash = self.compute_flow_hash(&digest, flow_schema.distinguisher);

        // Record queue length before enqueueing
        let queue_length_before = queue_set.waiting_count() as usize;
        metrics::observe_queue_length_on_arrival(
            &priority_level.name,
            &flow_schema.name,
            queue_length_before,
        );

        let enqueue_result = queue_set.enqueue(
            digest.clone(),
            work_estimate,
            deadline,
            flow_hash,
            flow_schema.name.clone(),
        );

        let (_queue_idx, rx) = match enqueue_result {
            Ok(result) => result,
            Err(EnqueueError::QueueFull) => {
                warn!(
                    priority_level = %priority_level.name,
                    flow_schema = %flow_schema.name,
                    "queue full, rejecting request"
                );
                metrics::record_dropped_request(
                    &digest.request_info.verb.to_string(),
                    &digest.request_info.path,
                    "apf",
                    digest.request_info.verb.is_mutating(),
                );
                return false;
            }
        };

        drop(state); // Release lock before waiting

        // Update waiting count metric
        metrics::update_waiting_count(&priority_level.name, &flow_schema.name, 1);

        // Notify that we're waiting in queue
        queue_note_fn(true);

        debug!(
            priority_level = %priority_level.name,
            flow_schema = %flow_schema.name,
            "request enqueued, waiting for dispatch"
        );

        // Try to dispatch (this might dispatch our request or others)
        {
            let state = level_state.lock();
            if let Some(ref qs) = state.queue_set {
                qs.dispatch();
            }
        }

        // Step 7: Wait for dispatch signal
        // Note: This is blocking. In a real async context, this would be async.
        let should_execute = match rx.blocking_recv() {
            Ok(true) => true,
            Ok(false) | Err(_) => false,
        };

        // Update waiting count metric (decrement - no longer waiting)
        metrics::update_waiting_count(&priority_level.name, &flow_schema.name, -1);

        // Notify that we're no longer waiting
        queue_note_fn(false);

        let queue_wait_duration = start_time.elapsed();
        metrics::observe_queue_wait_duration(
            &priority_level.name,
            &flow_schema.name,
            queue_wait_duration,
        );

        if !should_execute {
            info!(
                priority_level = %priority_level.name,
                wait_duration_ms = %queue_wait_duration.as_millis(),
                "request rejected after waiting in queue"
            );
            metrics::record_rejected_request(
                &priority_level.name,
                &flow_schema.name,
                "timeout",
            );
            return false;
        }

        // Update executing count metric (increment - about to execute)
        metrics::update_executing_count(&priority_level.name, &flow_schema.name, 1);

        debug!(
            priority_level = %priority_level.name,
            wait_duration_ms = %queue_wait_duration.as_millis(),
            "request dispatched from queue"
        );

        // Step 8: Execute the request
        let exec_start = Instant::now();
        execute();
        let exec_duration = exec_start.elapsed();

        metrics::observe_execution_duration(
            &priority_level.name,
            &flow_schema.name,
            exec_duration,
        );

        // Record end-to-end latency (queue wait + execution)
        let e2e_duration = start_time.elapsed();
        metrics::observe_e2e_latency(
            &priority_level.name,
            &flow_schema.name,
            e2e_duration,
        );

        // Update executing count metric (decrement - done executing)
        metrics::update_executing_count(&priority_level.name, &flow_schema.name, -1);

        // Step 9: Release capacity and dispatch waiting requests
        {
            let state = level_state.lock();
            if let Some(ref qs) = state.queue_set {
                qs.release_capacity(work_estimate.initial_seats);
                qs.dispatch();
            }
        }

        true
    }

    fn register_watch(&self, request_info: &RequestInfo) -> Option<ForgetWatchFunc> {
        self.register_watch_with_user(request_info, "unknown")
    }
}

impl ApfController {
    /// Registers a watch with user information.
    /// This is preferred over register_watch from the trait as it tracks the user.
    pub fn register_watch_with_user(
        &self,
        request_info: &RequestInfo,
        username: &str,
    ) -> Option<ForgetWatchFunc> {
        if !request_info.is_watch() {
            return None;
        }

        let watch_id = match self.inner.watch_tracker.register(request_info, username) {
            Some(id) => id,
            None => {
                // Watch capacity exceeded
                return None;
            }
        };

        // Clone the Arc so the forget function can unregister the watch
        let tracker = Arc::clone(&self.inner.watch_tracker);

        Some(Box::new(move || {
            tracker.unregister(watch_id);
        }))
    }

    /// Async version of handle that doesn't block the runtime.
    /// This should be preferred over the sync handle() when running in an async context.
    pub async fn async_handle<F>(
        &self,
        digest: RequestDigest,
        deadline: Option<Instant>,
        note_fn: NoteFn,
        work_estimator: WorkEstimatorFn,
        queue_note_fn: QueueNoteFn,
        execute: F,
    ) -> bool
    where
        F: FnOnce() + Send + 'static,
    {
        let start_time = Instant::now();

        // Step 1: Classify the request
        let (flow_schema, priority_level) = self.classify(&digest);

        let fs = FlowSchema::new(&flow_schema.name, &flow_schema.uid);
        let pl = PriorityLevelConfiguration::new(&priority_level.name, &priority_level.uid);

        // Notify classification
        note_fn(&fs, &pl, &digest.user.username);

        debug!(
            flow_schema = %flow_schema.name,
            priority_level = %priority_level.name,
            username = %digest.user.username,
            "request classified"
        );

        // Step 2: Get work estimate
        let work_estimate = work_estimator();

        metrics::observe_work_estimated_seats(
            &priority_level.name,
            &flow_schema.name,
            work_estimate.initial_seats,
        );

        // Step 3: Handle exempt priority levels (no queuing)
        if priority_level.exempt {
            debug!(
                priority_level = %priority_level.name,
                "exempt priority level, executing immediately"
            );
            execute();
            return true;
        }

        // Step 4: Get the queue set for this priority level (scoped to drop locks before await)
        let level_state = {
            let levels = self.inner.priority_levels.read();
            match levels.get(&priority_level.name) {
                Some(state) => Arc::clone(state),
                None => {
                    warn!(
                        priority_level = %priority_level.name,
                        "priority level not found, rejecting"
                    );
                    return false;
                }
            }
        };

        // Step 5: Try to execute immediately if capacity is available (scoped)
        enum EnqueueOutcome {
            ExecuteImmediately,
            Enqueued(tokio::sync::oneshot::Receiver<bool>),
            Failed,
        }

        let flow_hash = self.compute_flow_hash(&digest, flow_schema.distinguisher);

        let outcome = {
            let state = level_state.lock();
            let queue_set = match &state.queue_set {
                Some(qs) => qs,
                None => {
                    // Exempt level - execute immediately
                    drop(state);
                    return {
                        execute();
                        true
                    };
                }
            };

            // Try to execute immediately if capacity is available
            if queue_set.can_execute_immediately(work_estimate.initial_seats) {
                if queue_set.acquire_capacity(work_estimate.initial_seats) {
                    EnqueueOutcome::ExecuteImmediately
                } else {
                    // Record queue length before enqueueing
                    metrics::observe_queue_length_on_arrival(
                        &priority_level.name,
                        &flow_schema.name,
                        queue_set.waiting_count() as usize,
                    );
                    // Enqueue if we couldn't acquire capacity
                    match queue_set.enqueue(digest.clone(), work_estimate, deadline, flow_hash, flow_schema.name.clone()) {
                        Ok((_queue_idx, rx)) => EnqueueOutcome::Enqueued(rx),
                        Err(EnqueueError::QueueFull) => EnqueueOutcome::Failed,
                    }
                }
            } else {
                // Record queue length before enqueueing
                metrics::observe_queue_length_on_arrival(
                    &priority_level.name,
                    &flow_schema.name,
                    queue_set.waiting_count() as usize,
                );
                // Enqueue the request
                match queue_set.enqueue(digest.clone(), work_estimate, deadline, flow_hash, flow_schema.name.clone()) {
                    Ok((_queue_idx, rx)) => EnqueueOutcome::Enqueued(rx),
                    Err(EnqueueError::QueueFull) => EnqueueOutcome::Failed,
                }
            }
        };

        match outcome {
            EnqueueOutcome::ExecuteImmediately => {
                metrics::update_executing_count(&priority_level.name, &flow_schema.name, 1);

                debug!(
                    priority_level = %priority_level.name,
                    seats = %work_estimate.initial_seats,
                    "executing immediately without queuing"
                );

                execute();

                let exec_duration = start_time.elapsed();
                metrics::observe_execution_duration(
                    &priority_level.name,
                    &flow_schema.name,
                    exec_duration,
                );

                metrics::update_executing_count(&priority_level.name, &flow_schema.name, -1);

                {
                    let state = level_state.lock();
                    if let Some(ref qs) = state.queue_set {
                        qs.release_capacity(work_estimate.initial_seats);
                        qs.dispatch();
                    }
                }

                true
            }

            EnqueueOutcome::Failed => {
                warn!(
                    priority_level = %priority_level.name,
                    flow_schema = %flow_schema.name,
                    "queue full, rejecting request"
                );
                metrics::record_dropped_request(
                    &digest.request_info.verb.to_string(),
                    &digest.request_info.path,
                    "apf",
                    digest.request_info.verb.is_mutating(),
                );
                false
            }

            EnqueueOutcome::Enqueued(rx) => {
                metrics::update_waiting_count(&priority_level.name, &flow_schema.name, 1);
                queue_note_fn(true);

                debug!(
                    priority_level = %priority_level.name,
                    flow_schema = %flow_schema.name,
                    "request enqueued, waiting for dispatch"
                );

                // Try to dispatch
                {
                    let state = level_state.lock();
                    if let Some(ref qs) = state.queue_set {
                        qs.dispatch();
                    }
                }

                // Step 7: Async wait for dispatch signal (non-blocking)
                // All locks are now dropped, so rx.await is safe across threads
                let should_execute = match rx.await {
                    Ok(true) => true,
                    Ok(false) | Err(_) => false,
                };

                metrics::update_waiting_count(&priority_level.name, &flow_schema.name, -1);
                queue_note_fn(false);

                let queue_wait_duration = start_time.elapsed();
                metrics::observe_queue_wait_duration(
                    &priority_level.name,
                    &flow_schema.name,
                    queue_wait_duration,
                );

                if !should_execute {
                    info!(
                        priority_level = %priority_level.name,
                        wait_duration_ms = %queue_wait_duration.as_millis(),
                        "request rejected after waiting in queue"
                    );
                    metrics::record_rejected_request(
                        &priority_level.name,
                        &flow_schema.name,
                        "timeout",
                    );
                    return false;
                }

                metrics::update_executing_count(&priority_level.name, &flow_schema.name, 1);

                debug!(
                    priority_level = %priority_level.name,
                    wait_duration_ms = %queue_wait_duration.as_millis(),
                    "request dispatched from queue"
                );

                // Step 8: Execute the request
                let exec_start = Instant::now();
                execute();
                let exec_duration = exec_start.elapsed();

                metrics::observe_execution_duration(
                    &priority_level.name,
                    &flow_schema.name,
                    exec_duration,
                );

                // Record end-to-end latency (queue wait + execution)
                let e2e_duration = start_time.elapsed();
                metrics::observe_e2e_latency(
                    &priority_level.name,
                    &flow_schema.name,
                    e2e_duration,
                );

                metrics::update_executing_count(&priority_level.name, &flow_schema.name, -1);

                // Step 9: Release capacity and dispatch waiting requests
                {
                    let state = level_state.lock();
                    if let Some(ref qs) = state.queue_set {
                        qs.release_capacity(work_estimate.initial_seats);
                        qs.dispatch();
                    }
                }

                true
            }
        }
    }

    /// Runs the APF controller until the stop signal is received.
    ///
    /// This method starts background tasks including:
    /// - Periodic concurrency borrowing rebalancing
    /// - Cleanup of expired requests
    ///
    /// # Arguments
    /// * `stop` - A future that completes when the controller should stop
    ///
    /// # Example
    /// ```ignore
    /// use tokio::signal;
    ///
    /// let controller = ApfController::new();
    /// let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    ///
    /// // Run controller in background
    /// tokio::spawn(async move {
    ///     controller.run(async { shutdown_rx.await.ok(); }).await;
    /// });
    ///
    /// // ... do work ...
    ///
    /// // Signal shutdown
    /// shutdown_tx.send(()).ok();
    /// ```
    pub async fn run<F>(&self, stop: F)
    where
        F: std::future::Future<Output = ()> + Send,
    {
        use tokio::time::{interval, Duration};

        info!("Starting API Priority and Fairness controller");

        // Default borrowing adjustment period (similar to Go's borrowingAdjustmentPeriod)
        let borrowing_adjustment_period = Duration::from_secs(10);

        // Create interval for periodic tasks
        let mut borrowing_interval = interval(borrowing_adjustment_period);

        // Pin the stop future
        tokio::pin!(stop);

        loop {
            tokio::select! {
                _ = &mut stop => {
                    info!("Shutting down API Priority and Fairness controller");
                    break;
                }
                _ = borrowing_interval.tick() => {
                    self.update_borrowing();
                }
            }
        }

        info!("API Priority and Fairness controller stopped");
    }

    /// Updates concurrency borrowing between priority levels.
    /// This is called periodically to rebalance capacity.
    fn update_borrowing(&self) {
        let levels = self.inner.priority_levels.read();

        // Log current utilization for each priority level
        for (name, state) in levels.iter() {
            let state = state.lock();
            if let Some(ref qs) = state.queue_set {
                let stats = qs.stats();
                let utilization = if state.config.concurrency_limit > 0 {
                    (stats.executing_seats as f64 / state.config.concurrency_limit as f64) * 100.0
                } else {
                    0.0
                };

                if stats.executing > 0 || stats.waiting > 0 {
                    debug!(
                        priority_level = %name,
                        executing = stats.executing,
                        waiting = stats.waiting,
                        seats_in_use = stats.executing_seats,
                        concurrency_limit = state.config.concurrency_limit,
                        utilization_pct = format!("{:.1}", utilization),
                        "periodic borrowing update"
                    );
                }
            }
        }
    }
}

impl AsyncFlowControlInterface for ApfController {
    fn handle_async(
        &self,
        digest: RequestDigest,
        deadline: Option<Instant>,
        note_fn: NoteFn,
        work_estimator: WorkEstimatorFn,
        queue_note_fn: QueueNoteFn,
        execute: Box<dyn FnOnce() + Send>,
    ) -> HandleAsyncResult {
        // Clone self (cheap Arc clone) to move into the async block
        let controller = self.clone();

        Box::pin(async move {
            controller
                .async_handle(
                    digest,
                    deadline,
                    note_fn,
                    work_estimator,
                    queue_note_fn,
                    execute,
                )
                .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::work_estimate::WorkEstimate;
    use apiserver_filters_core::UserInfo;

    #[test]
    fn test_priority_level_config() {
        let config = PriorityLevelConfig::new("test", "test-uid", 50)
            .with_num_queues(32)
            .with_queue_length_limit(100)
            .with_hand_size(4);

        assert_eq!(config.name, "test");
        assert_eq!(config.concurrency_limit, 50);
        assert_eq!(config.num_queues, 32);
        assert!(!config.exempt);
    }

    #[test]
    fn test_exempt_priority_level() {
        let config = PriorityLevelConfig::exempt("exempt", "exempt-uid");
        assert!(config.exempt);
        assert_eq!(config.concurrency_limit, u32::MAX);
    }

    #[test]
    fn test_flow_schema_config() {
        let config = FlowSchemaConfig::new("test", "test-uid", "workload-high")
            .with_distinguisher(FlowDistinguisher::ByNamespace)
            .with_match_predicate(MatchPredicate::Namespaces(vec!["kube-system".to_string()]));

        assert_eq!(config.name, "test");
        assert_eq!(config.priority_level_name, "workload-high");
    }

    #[test]
    fn test_match_predicate() {
        let digest = RequestDigest::new(
            RequestInfo {
                namespace: "default".to_string(),
                resource: "pods".to_string(),
                ..Default::default()
            },
            UserInfo::new("test-user"),
        );

        assert!(MatchPredicate::All.matches(&digest));
        assert!(MatchPredicate::Users(vec!["test-user".to_string()]).matches(&digest));
        assert!(!MatchPredicate::Users(vec!["other-user".to_string()]).matches(&digest));
        assert!(MatchPredicate::Resources(vec!["pods".to_string()]).matches(&digest));
        assert!(MatchPredicate::Namespaces(vec!["default".to_string()]).matches(&digest));
    }

    #[test]
    fn test_match_predicate_regex() {
        let digest = RequestDigest::new(
            RequestInfo {
                namespace: "kube-system".to_string(),
                resource: "configmaps".to_string(),
                ..Default::default()
            },
            UserInfo::new("system:serviceaccount:default:my-sa"),
        );

        // Test UserRegex
        let user_regex = MatchPredicate::user_regex(r"^system:serviceaccount:.*").unwrap();
        assert!(user_regex.matches(&digest));

        let user_regex_no_match = MatchPredicate::user_regex(r"^admin:.*").unwrap();
        assert!(!user_regex_no_match.matches(&digest));

        // Test ResourceRegex
        let resource_regex = MatchPredicate::resource_regex(r"^config.*").unwrap();
        assert!(resource_regex.matches(&digest));

        let resource_regex_no_match = MatchPredicate::resource_regex(r"^secrets$").unwrap();
        assert!(!resource_regex_no_match.matches(&digest));

        // Test NamespaceRegex
        let ns_regex = MatchPredicate::namespace_regex(r"^kube-.*").unwrap();
        assert!(ns_regex.matches(&digest));

        let ns_regex_no_match = MatchPredicate::namespace_regex(r"^default$").unwrap();
        assert!(!ns_regex_no_match.matches(&digest));

        // Test invalid regex returns None
        assert!(MatchPredicate::user_regex(r"[invalid").is_none());
        assert!(MatchPredicate::resource_regex(r"[invalid").is_none());
        assert!(MatchPredicate::namespace_regex(r"[invalid").is_none());

        // Test combining regex with other predicates
        let combined = MatchPredicate::user_regex(r"^system:.*")
            .unwrap()
            .and(MatchPredicate::namespace_regex(r"^kube-.*").unwrap());
        assert!(combined.matches(&digest));

        let not_combined = MatchPredicate::user_regex(r"^admin:.*")
            .unwrap()
            .and(MatchPredicate::namespace_regex(r"^kube-.*").unwrap());
        assert!(!not_combined.matches(&digest));
    }

    #[test]
    fn test_apf_controller_classification() {
        let controller = ApfController::default();

        // System user should match system schema
        let system_digest = RequestDigest::new(
            RequestInfo::default(),
            UserInfo::new("system:kube-scheduler"),
        );
        let (schema, level) = controller.classify(&system_digest);
        assert_eq!(schema.name, "system");
        assert_eq!(level.name, "system");

        // Regular user should match catch-all
        let user_digest = RequestDigest::new(
            RequestInfo::default(),
            UserInfo::new("regular-user"),
        );
        let (schema, level) = controller.classify(&user_digest);
        assert_eq!(schema.name, "catch-all");
        assert_eq!(level.name, "global-default");
    }

    #[test]
    fn test_apf_controller_exempt_execution() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::exempt("exempt", "exempt-uid"));
        controller.add_flow_schema(
            FlowSchemaConfig::new("exempt-schema", "exempt-schema-uid", "exempt")
                .with_match_predicate(MatchPredicate::All),
        );

        let digest = RequestDigest::new(RequestInfo::default(), UserInfo::new("test-user"));

        let executed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let executed_clone = std::sync::Arc::clone(&executed);

        let result = controller.handle(
            digest,
            None,
            Box::new(|_, _, _| {}),
            Arc::new(|| WorkEstimate::new(1)),
            Box::new(|_| {}),
            Box::new(move || {
                executed_clone.store(true, std::sync::atomic::Ordering::SeqCst);
            }),
        );

        assert!(result);
        assert!(executed.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn test_apf_controller_with_custom_config() {
        let levels = vec![
            PriorityLevelConfig::new("high", "high-uid", 50),
            PriorityLevelConfig::new("low", "low-uid", 20),
        ];

        let schemas = vec![
            FlowSchemaConfig::new("high-schema", "high-schema-uid", "high")
                .with_match_predicate(MatchPredicate::Users(vec!["admin".to_string()])),
            FlowSchemaConfig::new("low-schema", "low-schema-uid", "low"),
        ];

        let controller = ApfController::with_config(levels, schemas, "low");

        // Admin should match high priority
        let admin_digest = RequestDigest::new(RequestInfo::default(), UserInfo::new("admin"));
        let (_, level) = controller.classify(&admin_digest);
        assert_eq!(level.name, "high");

        // Regular user should match low priority
        let user_digest = RequestDigest::new(RequestInfo::default(), UserInfo::new("user"));
        let (_, level) = controller.classify(&user_digest);
        assert_eq!(level.name, "low");
    }

    #[test]
    fn test_watch_tracker_basic() {
        let tracker = WatchTracker::new();

        let request_info = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            resource: "pods".to_string(),
            namespace: "default".to_string(),
            ..Default::default()
        };

        // Register a watch
        let id = tracker.register(&request_info, "user1").unwrap();
        assert!(id > 0);
        assert_eq!(tracker.active_count(), 1);

        // Register another watch
        let id2 = tracker.register(&request_info, "user2").unwrap();
        assert_ne!(id, id2);
        assert_eq!(tracker.active_count(), 2);

        // Unregister first watch
        tracker.unregister(id);
        assert_eq!(tracker.active_count(), 1);

        // Unregister second watch
        tracker.unregister(id2);
        assert_eq!(tracker.active_count(), 0);
    }

    #[test]
    fn test_watch_tracker_with_limit() {
        let tracker = WatchTracker::with_max_watches(2);

        let request_info = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            resource: "pods".to_string(),
            ..Default::default()
        };

        // Register up to limit
        let id1 = tracker.register(&request_info, "user1");
        let id2 = tracker.register(&request_info, "user2");
        assert!(id1.is_some());
        assert!(id2.is_some());

        // Should fail - at capacity
        let id3 = tracker.register(&request_info, "user3");
        assert!(id3.is_none());

        // Unregister one
        tracker.unregister(id1.unwrap());

        // Should succeed now
        let id4 = tracker.register(&request_info, "user4");
        assert!(id4.is_some());
    }

    #[test]
    fn test_watch_tracker_stats() {
        let tracker = WatchTracker::new();

        let pods_info = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            resource: "pods".to_string(),
            namespace: "default".to_string(),
            ..Default::default()
        };

        let secrets_info = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            resource: "secrets".to_string(),
            namespace: "kube-system".to_string(),
            ..Default::default()
        };

        tracker.register(&pods_info, "user1");
        tracker.register(&pods_info, "user1");
        tracker.register(&secrets_info, "user2");

        let stats = tracker.stats();
        assert_eq!(stats.total, 3);
        assert_eq!(stats.by_resource.get("pods"), Some(&2));
        assert_eq!(stats.by_resource.get("secrets"), Some(&1));
        assert_eq!(stats.by_user.get("user1"), Some(&2));
        assert_eq!(stats.by_user.get("user2"), Some(&1));
    }

    #[test]
    fn test_apf_controller_watch_registration() {
        let controller = ApfController::with_watch_limit(10);

        let watch_info = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            resource: "pods".to_string(),
            ..Default::default()
        };

        // Register watch
        let forget = controller.register_watch_with_user(&watch_info, "test-user");
        assert!(forget.is_some());
        assert_eq!(controller.watch_tracker().active_count(), 1);

        // Call forget to unregister
        forget.unwrap()();
        assert_eq!(controller.watch_tracker().active_count(), 0);
    }

    #[test]
    fn test_apf_controller_watch_non_watch_request() {
        let controller = ApfController::new();

        let non_watch_info = RequestInfo {
            verb: apiserver_filters_core::Verb::Get,
            resource: "pods".to_string(),
            ..Default::default()
        };

        // Should return None for non-watch request
        let forget = controller.register_watch_with_user(&non_watch_info, "test-user");
        assert!(forget.is_none());
        assert_eq!(controller.watch_tracker().active_count(), 0);
    }

    #[test]
    fn test_get_interested_watch_count() {
        let tracker = WatchTracker::new();

        // Register cluster-wide watch (empty namespace and name)
        let cluster_watch = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            namespace: String::new(),
            name: String::new(),
            ..Default::default()
        };
        tracker.register(&cluster_watch, "user1");

        // Register namespace-wide watch (empty name)
        let namespace_watch = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            namespace: "default".to_string(),
            name: String::new(),
            ..Default::default()
        };
        tracker.register(&namespace_watch, "user2");

        // Register specific object watch
        let specific_watch = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            namespace: "default".to_string(),
            name: "nginx".to_string(),
            ..Default::default()
        };
        tracker.register(&specific_watch, "user3");

        // Test: mutation to specific object should match all 3 watches
        let mutation = RequestInfo {
            verb: apiserver_filters_core::Verb::Update,
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            namespace: "default".to_string(),
            name: "nginx".to_string(),
            ..Default::default()
        };
        assert_eq!(tracker.get_interested_watch_count(&mutation), 3);

        // Test: mutation to different object in same namespace should match 2 watches
        let mutation2 = RequestInfo {
            verb: apiserver_filters_core::Verb::Update,
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            namespace: "default".to_string(),
            name: "other".to_string(),
            ..Default::default()
        };
        assert_eq!(tracker.get_interested_watch_count(&mutation2), 2);

        // Test: mutation to different namespace should match only cluster-wide
        let mutation3 = RequestInfo {
            verb: apiserver_filters_core::Verb::Update,
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            namespace: "kube-system".to_string(),
            name: "other".to_string(),
            ..Default::default()
        };
        assert_eq!(tracker.get_interested_watch_count(&mutation3), 1);

        // Test: read-only request should return 0
        let read_request = RequestInfo {
            verb: apiserver_filters_core::Verb::Get,
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            namespace: "default".to_string(),
            name: "nginx".to_string(),
            ..Default::default()
        };
        assert_eq!(tracker.get_interested_watch_count(&read_request), 0);

        // Test: watch request should return 0
        let watch_request = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            namespace: "default".to_string(),
            name: "nginx".to_string(),
            ..Default::default()
        };
        assert_eq!(tracker.get_interested_watch_count(&watch_request), 0);
    }

    #[test]
    fn test_get_interested_watch_count_different_resources() {
        let tracker = WatchTracker::new();

        // Register watch for pods
        let pods_watch = RequestInfo {
            verb: apiserver_filters_core::Verb::Watch,
            api_group: "".to_string(),
            resource: "pods".to_string(),
            namespace: "default".to_string(),
            ..Default::default()
        };
        tracker.register(&pods_watch, "user1");

        // Mutation to deployment should not match pod watches
        let deployment_mutation = RequestInfo {
            verb: apiserver_filters_core::Verb::Create,
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            namespace: "default".to_string(),
            ..Default::default()
        };
        assert_eq!(tracker.get_interested_watch_count(&deployment_mutation), 0);

        // Mutation to pods should match
        let pods_mutation = RequestInfo {
            verb: apiserver_filters_core::Verb::Delete,
            api_group: "".to_string(),
            resource: "pods".to_string(),
            namespace: "default".to_string(),
            name: "nginx-123".to_string(),
            ..Default::default()
        };
        assert_eq!(tracker.get_interested_watch_count(&pods_mutation), 1);
    }

    // ========================================================================
    // Dynamic Configuration Tests
    // ========================================================================

    #[test]
    fn test_update_priority_level() {
        let controller = ApfController::new();

        // Add initial level
        controller.add_priority_level(PriorityLevelConfig::new("test", "test-uid", 50));
        assert!(controller.get_priority_level("test").is_some());
        assert_eq!(controller.get_priority_level("test").unwrap().concurrency_limit, 50);

        // Update existing level
        controller.update_priority_level(PriorityLevelConfig::new("test", "test-uid", 100));
        assert_eq!(controller.get_priority_level("test").unwrap().concurrency_limit, 100);

        // Update creates if not exists
        controller.update_priority_level(PriorityLevelConfig::new("new", "new-uid", 25));
        assert!(controller.get_priority_level("new").is_some());
    }

    #[test]
    fn test_remove_priority_level() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("test", "test-uid", 50));

        assert!(controller.remove_priority_level("test"));
        assert!(controller.get_priority_level("test").is_none());

        // Removing non-existent returns false
        assert!(!controller.remove_priority_level("test"));
    }

    #[test]
    fn test_update_flow_schema() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("low", "low-uid", 50));

        // Add initial schema
        controller.add_flow_schema(FlowSchemaConfig::new("test", "test-uid", "low"));
        assert!(controller.get_flow_schema("test").is_some());
        assert_eq!(controller.get_flow_schema("test").unwrap().priority_level_name, "low");

        // Update existing schema
        controller.update_flow_schema(
            FlowSchemaConfig::new("test", "test-uid-2", "low")
                .with_distinguisher(FlowDistinguisher::ByNamespace),
        );
        let updated = controller.get_flow_schema("test").unwrap();
        assert_eq!(updated.uid, "test-uid-2");
        assert_eq!(updated.distinguisher, FlowDistinguisher::ByNamespace);
    }

    #[test]
    fn test_remove_flow_schema() {
        let controller = ApfController::new();
        controller.add_flow_schema(FlowSchemaConfig::new("test", "test-uid", "global-default"));

        assert!(controller.remove_flow_schema("test"));
        assert!(controller.get_flow_schema("test").is_none());

        // Removing non-existent returns false
        assert!(!controller.remove_flow_schema("test"));
    }

    #[test]
    fn test_get_names() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("level1", "uid1", 50));
        controller.add_priority_level(PriorityLevelConfig::new("level2", "uid2", 50));
        controller.add_flow_schema(FlowSchemaConfig::new("schema1", "uid1", "level1"));
        controller.add_flow_schema(FlowSchemaConfig::new("schema2", "uid2", "level2"));

        let level_names = controller.get_priority_level_names();
        assert!(level_names.contains(&"level1".to_string()));
        assert!(level_names.contains(&"level2".to_string()));

        let schema_names = controller.get_flow_schema_names();
        assert_eq!(schema_names, vec!["schema1", "schema2"]);
    }

    #[test]
    fn test_set_flow_schemas() {
        let controller = ApfController::new();
        controller.add_flow_schema(FlowSchemaConfig::new("old", "old-uid", "global-default"));

        let new_schemas = vec![
            FlowSchemaConfig::new("new1", "new1-uid", "global-default"),
            FlowSchemaConfig::new("new2", "new2-uid", "global-default"),
        ];
        controller.set_flow_schemas(new_schemas);

        let names = controller.get_flow_schema_names();
        assert!(!names.contains(&"old".to_string()));
        assert!(names.contains(&"new1".to_string()));
        assert!(names.contains(&"new2".to_string()));
    }

    #[test]
    fn test_config_stats() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("test", "test-uid", 50));
        controller.add_priority_level(PriorityLevelConfig::exempt("exempt", "exempt-uid"));
        controller.add_flow_schema(FlowSchemaConfig::new("schema", "schema-uid", "test"));

        let stats = controller.config_stats();
        assert_eq!(stats.priority_level_count, 2);
        assert_eq!(stats.flow_schema_count, 1);

        let test_stats = stats.queue_stats.get("test").unwrap();
        assert_eq!(test_stats.concurrency_limit, 50);
        assert!(!test_stats.exempt);

        let exempt_stats = stats.queue_stats.get("exempt").unwrap();
        assert!(exempt_stats.exempt);
    }

    #[test]
    fn test_assured_concurrency_shares() {
        let controller = ApfController::new();

        // Add priority levels with assured concurrency shares
        // Total shares: 30 + 20 + 50 = 100
        // Total concurrency: 100 + 50 + 150 = 300
        controller.add_priority_level(
            PriorityLevelConfig::new("high", "high-uid", 100)
                .with_assured_concurrency_shares(30), // 30% = 90 seats
        );
        controller.add_priority_level(
            PriorityLevelConfig::new("medium", "medium-uid", 50)
                .with_assured_concurrency_shares(20), // 20% = 60 seats
        );
        controller.add_priority_level(
            PriorityLevelConfig::new("low", "low-uid", 150)
                .with_assured_concurrency_shares(50), // 50% = 150 seats
        );

        let stats = controller.config_stats();
        assert_eq!(stats.priority_level_count, 3);

        let high_stats = stats.queue_stats.get("high").unwrap();
        assert_eq!(high_stats.assured_concurrency_shares, 30);
        assert_eq!(high_stats.assured_concurrency_limit, 90); // 30% of 300

        let medium_stats = stats.queue_stats.get("medium").unwrap();
        assert_eq!(medium_stats.assured_concurrency_shares, 20);
        assert_eq!(medium_stats.assured_concurrency_limit, 60); // 20% of 300

        let low_stats = stats.queue_stats.get("low").unwrap();
        assert_eq!(low_stats.assured_concurrency_shares, 50);
        assert_eq!(low_stats.assured_concurrency_limit, 150); // 50% of 300
    }

    #[test]
    fn test_resource_rule_matching() {
        use apiserver_filters_core::Verb;

        // Test matching by verbs
        let rule = ResourceRule::new()
            .with_verbs(["get", "list"]);

        let get_request = RequestInfo {
            verb: Verb::Get,
            resource: "pods".to_string(),
            namespace: "default".to_string(),
            ..Default::default()
        };
        assert!(rule.matches(&get_request));

        let create_request = RequestInfo {
            verb: Verb::Create,
            resource: "pods".to_string(),
            namespace: "default".to_string(),
            ..Default::default()
        };
        assert!(!rule.matches(&create_request));

        // Test matching by resources
        let rule = ResourceRule::new()
            .with_resources(["pods", "services"]);

        let pod_request = RequestInfo {
            resource: "pods".to_string(),
            ..Default::default()
        };
        assert!(rule.matches(&pod_request));

        let deployment_request = RequestInfo {
            resource: "deployments".to_string(),
            ..Default::default()
        };
        assert!(!rule.matches(&deployment_request));

        // Test matching by API groups
        let rule = ResourceRule::new()
            .with_api_groups(["apps", "extensions"]);

        let apps_request = RequestInfo {
            api_group: "apps".to_string(),
            resource: "deployments".to_string(),
            ..Default::default()
        };
        assert!(rule.matches(&apps_request));

        let core_request = RequestInfo {
            api_group: "".to_string(),
            resource: "pods".to_string(),
            ..Default::default()
        };
        assert!(!rule.matches(&core_request));

        // Test matching by namespaces
        let rule = ResourceRule::new()
            .with_namespaces(["kube-system", "kube-public"]);

        let kube_system_request = RequestInfo {
            namespace: "kube-system".to_string(),
            resource: "pods".to_string(),
            ..Default::default()
        };
        assert!(rule.matches(&kube_system_request));

        let default_request = RequestInfo {
            namespace: "default".to_string(),
            resource: "pods".to_string(),
            ..Default::default()
        };
        assert!(!rule.matches(&default_request));

        // Test wildcard matching
        let rule = ResourceRule::new()
            .with_verbs(["*"])
            .with_resources(["*"]);

        assert!(rule.matches(&get_request));
        assert!(rule.matches(&create_request));
    }

    #[test]
    fn test_subject_rule_matching() {
        // Test matching by users
        let rule = SubjectRule::new()
            .with_users(["admin", "operator"]);

        let admin_user = UserInfo::new("admin");
        assert!(rule.matches(&admin_user));

        let regular_user = UserInfo::new("regular");
        assert!(!rule.matches(&regular_user));

        // Test matching by groups
        let rule = SubjectRule::new()
            .with_groups(["system:masters", "developers"]);

        let mut master_user = UserInfo::new("user1");
        master_user.groups = vec!["system:masters".to_string()];
        assert!(rule.matches(&master_user));

        let mut regular_user = UserInfo::new("user2");
        regular_user.groups = vec!["readers".to_string()];
        assert!(!rule.matches(&regular_user));

        // Test matching by service accounts
        let rule = SubjectRule::new()
            .with_service_account("kube-system", "default");

        let sa_user = UserInfo::new("system:serviceaccount:kube-system:default");
        assert!(rule.matches(&sa_user));

        let other_sa_user = UserInfo::new("system:serviceaccount:default:default");
        assert!(!rule.matches(&other_sa_user));

        // Test wildcard service account
        let rule = SubjectRule::new()
            .with_service_account("*", "default");

        let kube_sa = UserInfo::new("system:serviceaccount:kube-system:default");
        let default_sa = UserInfo::new("system:serviceaccount:default:default");
        assert!(rule.matches(&kube_sa));
        assert!(rule.matches(&default_sa));
    }

    #[test]
    fn test_combined_predicates() {
        let digest = RequestDigest::new(
            RequestInfo {
                namespace: "kube-system".to_string(),
                resource: "pods".to_string(),
                ..Default::default()
            },
            UserInfo::new("admin"),
        );

        // Test AND predicate
        let predicate = MatchPredicate::Users(vec!["admin".to_string()])
            .and(MatchPredicate::Namespaces(vec!["kube-system".to_string()]));
        assert!(predicate.matches(&digest));

        let wrong_user_digest = RequestDigest::new(
            RequestInfo {
                namespace: "kube-system".to_string(),
                resource: "pods".to_string(),
                ..Default::default()
            },
            UserInfo::new("guest"),
        );
        assert!(!predicate.matches(&wrong_user_digest));

        // Test OR predicate
        let predicate = MatchPredicate::Users(vec!["admin".to_string()])
            .or(MatchPredicate::Users(vec!["operator".to_string()]));
        assert!(predicate.matches(&digest));

        // Test NOT predicate
        let predicate = MatchPredicate::Users(vec!["guest".to_string()]).not();
        assert!(predicate.matches(&digest));

        // Test complex combination
        let predicate = MatchPredicate::ResourceRule(
            ResourceRule::new()
                .with_resources(["pods", "deployments"])
        ).and(
            MatchPredicate::SubjectRule(
                SubjectRule::new()
                    .with_groups(["system:masters"])
            ).or(
                MatchPredicate::Users(vec!["admin".to_string()])
            )
        );

        assert!(predicate.matches(&digest));
    }

    #[test]
    fn test_concurrency_broker_basic() {
        let broker = ConcurrencyBroker::with_capacity(100);

        // Register two priority levels (assured, limit)
        broker.register_priority_level("high", 40, 50);
        broker.register_priority_level("low", 30, 50);

        assert_eq!(broker.total_capacity(), 100);
        assert_eq!(broker.used_capacity(), 0);
        assert_eq!(broker.available_capacity(), 100);

        // Acquire within assured - should succeed
        assert!(broker.try_acquire("high", 20, 50));
        assert_eq!(broker.used_capacity(), 20);
        assert_eq!(broker.get_usage("high"), 20);
        assert!(!broker.is_borrowing("high"));

        // Acquire more within assured - should succeed
        assert!(broker.try_acquire("high", 20, 50));
        assert_eq!(broker.used_capacity(), 40);
        assert!(!broker.is_borrowing("high"));

        // Acquire beyond assured but within limit - should borrow
        assert!(broker.try_acquire("high", 10, 50));
        assert_eq!(broker.used_capacity(), 50);
        assert!(broker.is_borrowing("high"));

        // Release capacity
        broker.release("high", 30);
        assert_eq!(broker.used_capacity(), 20);
        assert_eq!(broker.get_usage("high"), 20);
    }

    #[test]
    fn test_concurrency_broker_excess_capacity_sharing() {
        let broker = ConcurrencyBroker::with_capacity(100);

        // Register priority levels with assured shares
        // High: 40 assured, 60 limit
        // Low: 30 assured, 50 limit
        // Total assured: 70, System capacity: 100, Excess: 30
        broker.register_priority_level("high", 40, 60);
        broker.register_priority_level("low", 30, 50);

        // Low uses all its assured
        assert!(broker.try_acquire("low", 30, 50));
        assert!(!broker.is_borrowing("low"));

        // Low tries to borrow excess
        assert!(broker.try_acquire("low", 20, 50)); // Uses 50 total, borrows 20
        assert!(broker.is_borrowing("low"));
        assert_eq!(broker.get_usage("low"), 50);

        // High uses its assured
        assert!(broker.try_acquire("high", 40, 60));

        // System is at 90 capacity now
        assert_eq!(broker.used_capacity(), 90);

        // High tries to borrow remaining 10
        assert!(broker.try_acquire("high", 10, 60));
        assert!(broker.is_borrowing("high"));

        // System is full, no more borrowing
        assert_eq!(broker.used_capacity(), 100);
        assert!(!broker.try_acquire("high", 1, 60));
        assert!(!broker.try_acquire("low", 1, 51)); // Also can't exceed limit
    }

    #[test]
    fn test_concurrency_broker_stats() {
        let broker = ConcurrencyBroker::with_capacity(100);

        broker.register_priority_level("high", 40, 60);
        broker.register_priority_level("low", 30, 50);

        broker.try_acquire("high", 50, 60);
        broker.try_acquire("low", 20, 50);

        let stats = broker.stats();
        assert_eq!(stats.total_capacity, 100);
        assert_eq!(stats.used_capacity, 70);
        assert_eq!(stats.available_capacity, 30);
        assert_eq!(stats.sum_assured, 70);

        let high_stats = stats.level_stats.get("high").unwrap();
        assert_eq!(high_stats.assured, 40);
        assert_eq!(high_stats.configured_limit, 60);
        assert_eq!(high_stats.current_usage, 50);
        assert_eq!(high_stats.borrowed, 10);
        assert_eq!(high_stats.lendable, 0); // Using more than assured

        let low_stats = stats.level_stats.get("low").unwrap();
        assert_eq!(low_stats.assured, 30);
        assert_eq!(low_stats.configured_limit, 50);
        assert_eq!(low_stats.current_usage, 20);
        assert_eq!(low_stats.borrowed, 0);
        assert_eq!(low_stats.lendable, 10); // Assured(30) - Usage(20) = 10
    }

    #[test]
    fn test_concurrency_broker_advanced() {
        let broker = ConcurrencyBroker::with_capacity(100);

        // Register priority levels
        broker.register_priority_level("high", 40, 60);
        broker.register_priority_level("medium", 30, 50);
        broker.register_priority_level("low", 20, 40);

        // Test sum_assured
        assert_eq!(broker.sum_assured(), 90);

        // Low level is idle, test lendable capacity
        assert_eq!(broker.lendable_capacity("low"), 20);
        assert_eq!(broker.total_lendable_capacity(), 90);

        // Use some capacity
        broker.try_acquire("high", 30, 60);
        assert_eq!(broker.lendable_capacity("high"), 10); // Assured(40) - Usage(30)

        // Test effective limit computation
        // Total: 100, Used: 30, Available: 70
        // High gets: 40 + floor(70 * 40 / 90) = 40 + 31 = 71, capped at 60
        let effective = broker.compute_effective_limit("high");
        assert_eq!(effective, 60); // Capped at configured limit

        // Test should_yield
        assert!(!broker.should_yield("high")); // Not borrowing

        // High borrows more
        broker.try_acquire("high", 30, 60);
        assert!(broker.is_borrowing("high")); // Now borrowing (usage=60, assured=40)

        // Medium is below assured - high should yield
        assert!(broker.should_yield("high"));
    }

    #[test]
    fn test_priority_level_config_validation() {
        // Valid non-exempt config
        let config = PriorityLevelConfig::new("test", "test-uid", 50)
            .with_num_queues(16)
            .with_hand_size(8);
        assert!(config.validate().is_ok());

        // Valid exempt config
        let config = PriorityLevelConfig::exempt("exempt", "exempt-uid");
        assert!(config.validate().is_ok());

        // Invalid: empty name
        let mut config = PriorityLevelConfig::new("test", "test-uid", 50);
        config.name = String::new();
        assert!(config.validate().is_err());

        // Invalid: empty uid
        let mut config = PriorityLevelConfig::new("test", "test-uid", 50);
        config.uid = String::new();
        assert!(config.validate().is_err());

        // Invalid: concurrency_limit = 0 for non-exempt
        let config = PriorityLevelConfig::new("test", "test-uid", 0);
        assert!(config.validate().is_err());

        // Invalid: hand_size > num_queues
        let config = PriorityLevelConfig::new("test", "test-uid", 50)
            .with_num_queues(4)
            .with_hand_size(8);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_flow_schema_config_validation() {
        // Valid config
        let config = FlowSchemaConfig::new("test", "test-uid", "global-default");
        assert!(config.validate().is_ok());

        // Invalid: empty name
        let mut config = FlowSchemaConfig::new("test", "test-uid", "global-default");
        config.name = String::new();
        assert!(config.validate().is_err());

        // Invalid: empty uid
        let mut config = FlowSchemaConfig::new("test", "test-uid", "global-default");
        config.uid = String::new();
        assert!(config.validate().is_err());

        // Invalid: empty priority_level_name
        let mut config = FlowSchemaConfig::new("test", "test-uid", "global-default");
        config.priority_level_name = String::new();
        assert!(config.validate().is_err());

        // Validation with priority levels
        let config = FlowSchemaConfig::new("test", "test-uid", "global-default");
        let priority_levels = vec!["global-default".to_string(), "other".to_string()];
        assert!(config.validate_with_priority_levels(&priority_levels).is_ok());

        // Reference not found
        let config = FlowSchemaConfig::new("test", "test-uid", "missing-level");
        let priority_levels = vec!["global-default".to_string()];
        assert!(config.validate_with_priority_levels(&priority_levels).is_err());
    }
}
