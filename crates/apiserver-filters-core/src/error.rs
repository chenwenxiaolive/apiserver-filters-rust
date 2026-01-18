//! Error types for filters.

use thiserror::Error;

/// Errors that can occur in filters.
#[derive(Error, Debug)]
pub enum FilterError {
    /// No RequestInfo found in context.
    #[error("no RequestInfo found in context")]
    NoRequestInfo,

    /// No User found in context.
    #[error("no User found in context")]
    NoUser,

    /// Request was rejected due to flow control.
    #[error("too many requests")]
    TooManyRequests { retry_after: u32 },

    /// Internal error.
    #[error("internal error: {0}")]
    Internal(String),
}
