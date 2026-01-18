//! Core types and traits for Kubernetes API server filters.

mod request;
mod user;
mod error;

pub use request::{RequestInfo, Verb};
pub use user::UserInfo;
pub use error::FilterError;

/// UID represents a unique identifier type (similar to k8s.io/apimachinery/pkg/types.UID)
pub type UID = String;
