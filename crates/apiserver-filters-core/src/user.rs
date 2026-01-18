//! User information types.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// UserInfo contains information about a user.
/// Similar to k8s.io/apiserver/pkg/authentication/user.Info
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserInfo {
    /// The name that uniquely identifies this user.
    pub username: String,

    /// A unique value that identifies this user across time.
    pub uid: String,

    /// The names of groups this user is a part of.
    pub groups: Vec<String>,

    /// Any additional information provided by the authenticator.
    pub extra: HashMap<String, Vec<String>>,
}

impl UserInfo {
    /// Creates a new UserInfo with the given username.
    pub fn new(username: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            uid: String::new(),
            groups: Vec::new(),
            extra: HashMap::new(),
        }
    }

    /// Returns the username.
    pub fn get_name(&self) -> &str {
        &self.username
    }

    /// Returns the UID.
    pub fn get_uid(&self) -> &str {
        &self.uid
    }

    /// Returns the groups.
    pub fn get_groups(&self) -> &[String] {
        &self.groups
    }

    /// Returns the extra information.
    pub fn get_extra(&self) -> &HashMap<String, Vec<String>> {
        &self.extra
    }
}

impl Default for UserInfo {
    fn default() -> Self {
        Self::new("")
    }
}
