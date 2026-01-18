//! Request information types.

use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// HTTP verbs used in Kubernetes API requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verb {
    Get,
    List,
    Watch,
    Create,
    Update,
    Patch,
    Delete,
    DeleteCollection,
    Proxy,
}

impl Verb {
    /// Returns true if this is a mutating verb.
    pub fn is_mutating(&self) -> bool {
        !matches!(self, Verb::Get | Verb::List | Verb::Watch)
    }

    /// Returns true if this is a watch verb.
    pub fn is_watch(&self) -> bool {
        matches!(self, Verb::Watch)
    }

    /// Returns the verb as a string.
    pub fn as_str(&self) -> &'static str {
        match self {
            Verb::Get => "get",
            Verb::List => "list",
            Verb::Watch => "watch",
            Verb::Create => "create",
            Verb::Update => "update",
            Verb::Patch => "patch",
            Verb::Delete => "delete",
            Verb::DeleteCollection => "deletecollection",
            Verb::Proxy => "proxy",
        }
    }
}

impl std::fmt::Display for Verb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// Set of verbs that are considered non-mutating.
#[allow(dead_code)]
pub fn non_mutating_verbs() -> HashSet<Verb> {
    [Verb::Get, Verb::List, Verb::Watch].into_iter().collect()
}

/// Set of verbs that are watch verbs.
#[allow(dead_code)]
pub fn watch_verbs() -> HashSet<Verb> {
    [Verb::Watch].into_iter().collect()
}

/// RequestInfo contains information about a request that policies might need.
/// Similar to k8s.io/apiserver/pkg/endpoints/request.RequestInfo
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestInfo {
    /// Is this request for an API resource?
    pub is_resource_request: bool,

    /// Path is the URL path of the request.
    pub path: String,

    /// Verb is the verb associated with the request.
    pub verb: Verb,

    /// APIPrefix is the prefix for the API (e.g., "api", "apis").
    pub api_prefix: String,

    /// APIGroup is the group for the request (e.g., "apps", "extensions").
    pub api_group: String,

    /// APIVersion is the version for the request (e.g., "v1", "v1beta1").
    pub api_version: String,

    /// Namespace is the namespace of the request, if applicable.
    pub namespace: String,

    /// Resource is the resource of the request (e.g., "pods", "services").
    pub resource: String,

    /// Subresource is the subresource of the request (e.g., "status", "scale").
    pub subresource: String,

    /// Name is the name of the resource being requested.
    pub name: String,

    /// Parts is the remaining path parts after the resource.
    pub parts: Vec<String>,
}

impl RequestInfo {
    /// Creates a new empty RequestInfo.
    pub fn new() -> Self {
        Self {
            is_resource_request: false,
            path: String::new(),
            verb: Verb::Get,
            api_prefix: String::new(),
            api_group: String::new(),
            api_version: String::new(),
            namespace: String::new(),
            resource: String::new(),
            subresource: String::new(),
            name: String::new(),
            parts: Vec::new(),
        }
    }

    /// Returns true if the verb is mutating.
    pub fn is_mutating(&self) -> bool {
        self.verb.is_mutating()
    }

    /// Returns true if this is a watch request.
    pub fn is_watch(&self) -> bool {
        self.verb.is_watch()
    }
}

impl Default for RequestInfo {
    fn default() -> Self {
        Self::new()
    }
}
