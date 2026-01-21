//! Watch tracker for tracking active watch requests.
//!
//! This module provides functionality to track active watch requests and
//! estimate the cost of mutating requests based on interested watches.

use apiserver_filters_core::RequestInfo;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tracing::{debug, warn};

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

#[cfg(test)]
mod tests {
    use super::*;
    use apiserver_filters_core::Verb;

    fn make_request_info(resource: &str, namespace: &str, name: &str, verb: Verb) -> RequestInfo {
        RequestInfo {
            is_resource_request: true,
            path: format!("/api/v1/namespaces/{}/{}s/{}", namespace, resource, name),
            verb,
            api_prefix: "api".to_string(),
            api_group: "".to_string(),
            api_version: "v1".to_string(),
            namespace: namespace.to_string(),
            resource: resource.to_string(),
            subresource: "".to_string(),
            name: name.to_string(),
            parts: vec![],
        }
    }

    #[test]
    fn test_watch_tracker_basic() {
        let tracker = WatchTracker::new();

        let request = make_request_info("pods", "default", "", Verb::Watch);
        let id = tracker.register(&request, "user1").unwrap();

        assert_eq!(tracker.active_count(), 1);

        tracker.unregister(id);
        assert_eq!(tracker.active_count(), 0);
    }

    #[test]
    fn test_watch_tracker_with_limit() {
        let tracker = WatchTracker::with_max_watches(2);

        let request = make_request_info("pods", "default", "", Verb::Watch);

        assert!(tracker.register(&request, "user1").is_some());
        assert!(tracker.register(&request, "user2").is_some());
        assert!(tracker.register(&request, "user3").is_none()); // Should fail

        assert_eq!(tracker.active_count(), 2);
    }

    #[test]
    fn test_get_interested_watch_count() {
        let tracker = WatchTracker::new();

        // Register a cluster-wide watch for pods
        let watch_request = make_request_info("pods", "", "", Verb::Watch);
        tracker.register(&watch_request, "watcher1");

        // A mutating request should count the watch
        let mutate_request = make_request_info("pods", "default", "my-pod", Verb::Update);
        assert_eq!(tracker.get_interested_watch_count(&mutate_request), 1);

        // A read request should not count watches
        let read_request = make_request_info("pods", "default", "my-pod", Verb::Get);
        assert_eq!(tracker.get_interested_watch_count(&read_request), 0);
    }

    #[test]
    fn test_watch_tracker_stats() {
        let tracker = WatchTracker::new();

        let pods_request = make_request_info("pods", "default", "", Verb::Watch);
        let deployments_request = make_request_info("deployments", "default", "", Verb::Watch);

        tracker.register(&pods_request, "user1");
        tracker.register(&pods_request, "user2");
        tracker.register(&deployments_request, "user1");

        let stats = tracker.stats();
        assert_eq!(stats.total, 3);
        assert_eq!(stats.by_resource.get("pods"), Some(&2));
        assert_eq!(stats.by_resource.get("deployments"), Some(&1));
        assert_eq!(stats.by_user.get("user1"), Some(&2));
        assert_eq!(stats.by_user.get("user2"), Some(&1));
    }
}
