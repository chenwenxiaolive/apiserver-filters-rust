//! Flow schema configuration and matching predicates.
//!
//! This module provides types for configuring flow schemas that classify
//! requests into priority levels based on various matching criteria.

use crate::flowcontrol::RequestDigest;
use crate::validation::{ValidationCollector, ValidationError, ValidationResult};
use regex::Regex;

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
    pub fn validate(&self) -> ValidationResult<()> {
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
    ) -> ValidationResult<()> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use apiserver_filters_core::{RequestInfo, UserInfo, Verb};

    fn make_digest(user: &str, resource: &str, namespace: &str) -> RequestDigest {
        RequestDigest {
            request_info: RequestInfo {
                is_resource_request: true,
                path: "/api/v1/pods".to_string(),
                verb: Verb::Get,
                api_prefix: "api".to_string(),
                api_group: "".to_string(),
                api_version: "v1".to_string(),
                namespace: namespace.to_string(),
                resource: resource.to_string(),
                subresource: "".to_string(),
                name: "test".to_string(),
                parts: vec![],
            },
            user: UserInfo {
                username: user.to_string(),
                uid: "".to_string(),
                groups: vec![],
                extra: std::collections::HashMap::new(),
            },
        }
    }

    #[test]
    fn test_flow_schema_config() {
        let config = FlowSchemaConfig::new("test-schema", "uid-1", "workload-high");
        assert_eq!(config.name, "test-schema");
        assert_eq!(config.priority_level_name, "workload-high");
        assert!(config.is_valid());
    }

    #[test]
    fn test_flow_schema_config_validation() {
        let config = FlowSchemaConfig::new("", "uid", "priority");
        assert!(!config.is_valid());
    }

    #[test]
    fn test_match_predicate() {
        let digest = make_digest("admin", "pods", "default");

        assert!(MatchPredicate::All.matches(&digest));
        assert!(MatchPredicate::Users(vec!["admin".to_string()]).matches(&digest));
        assert!(!MatchPredicate::Users(vec!["other".to_string()]).matches(&digest));
        assert!(MatchPredicate::Resources(vec!["pods".to_string()]).matches(&digest));
        assert!(MatchPredicate::Namespaces(vec!["default".to_string()]).matches(&digest));
    }

    #[test]
    fn test_combined_predicates() {
        let digest = make_digest("admin", "pods", "default");

        let pred = MatchPredicate::Users(vec!["admin".to_string()])
            .and(MatchPredicate::Resources(vec!["pods".to_string()]));
        assert!(pred.matches(&digest));

        let pred = MatchPredicate::Users(vec!["other".to_string()])
            .or(MatchPredicate::Resources(vec!["pods".to_string()]));
        assert!(pred.matches(&digest));

        let pred = MatchPredicate::Users(vec!["admin".to_string()]).not();
        assert!(!pred.matches(&digest));
    }

    #[test]
    fn test_match_predicate_regex() {
        let digest = make_digest("system:serviceaccount:kube-system:default", "pods", "default");

        let pred = MatchPredicate::user_regex(r"^system:serviceaccount:.*").unwrap();
        assert!(pred.matches(&digest));

        let pred = MatchPredicate::user_regex(r"^admin").unwrap();
        assert!(!pred.matches(&digest));
    }

    #[test]
    fn test_resource_rule_matching() {
        let request = RequestInfo {
            is_resource_request: true,
            path: "/apis/apps/v1/namespaces/default/deployments/nginx".to_string(),
            verb: Verb::Get,
            api_prefix: "apis".to_string(),
            api_group: "apps".to_string(),
            api_version: "v1".to_string(),
            namespace: "default".to_string(),
            resource: "deployments".to_string(),
            subresource: "".to_string(),
            name: "nginx".to_string(),
            parts: vec![],
        };

        let rule = ResourceRule::new()
            .with_api_groups(["apps"])
            .with_resources(["deployments"]);
        assert!(rule.matches(&request));

        let rule = ResourceRule::new()
            .with_api_groups([""])
            .with_resources(["pods"]);
        assert!(!rule.matches(&request));
    }

    #[test]
    fn test_subject_rule_matching() {
        let user = UserInfo {
            username: "system:serviceaccount:kube-system:default".to_string(),
            uid: "".to_string(),
            groups: vec!["system:serviceaccounts".to_string()],
            extra: std::collections::HashMap::new(),
        };

        let rule = SubjectRule::new()
            .with_service_account("kube-system", "default");
        assert!(rule.matches(&user));

        let rule = SubjectRule::new()
            .with_groups(["system:serviceaccounts"]);
        assert!(rule.matches(&user));
    }
}
