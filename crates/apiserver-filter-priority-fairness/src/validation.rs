//! Configuration validation for APF types.
//!
//! This module provides validation for configuration structures used in
//! API Priority and Fairness.

use std::fmt;

/// Validation error types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidationError {
    /// A required field is empty or missing.
    EmptyField { field: &'static str },

    /// A numeric value is out of valid range.
    OutOfRange {
        field: &'static str,
        value: u64,
        min: Option<u64>,
        max: Option<u64>,
    },

    /// A value is invalid relative to another value.
    InvalidRelation {
        field1: &'static str,
        field2: &'static str,
        message: String,
    },

    /// A referenced entity does not exist.
    ReferenceNotFound {
        field: &'static str,
        reference: String,
    },

    /// Multiple validation errors occurred.
    Multiple(Vec<ValidationError>),
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ValidationError::EmptyField { field } => {
                write!(f, "field '{}' cannot be empty", field)
            }
            ValidationError::OutOfRange {
                field,
                value,
                min,
                max,
            } => {
                match (min, max) {
                    (Some(min), Some(max)) => {
                        write!(f, "field '{}' value {} must be between {} and {}", field, value, min, max)
                    }
                    (Some(min), None) => {
                        write!(f, "field '{}' value {} must be at least {}", field, value, min)
                    }
                    (None, Some(max)) => {
                        write!(f, "field '{}' value {} must be at most {}", field, value, max)
                    }
                    (None, None) => {
                        write!(f, "field '{}' value {} is out of range", field, value)
                    }
                }
            }
            ValidationError::InvalidRelation {
                field1,
                field2,
                message,
            } => {
                write!(f, "invalid relation between '{}' and '{}': {}", field1, field2, message)
            }
            ValidationError::ReferenceNotFound { field, reference } => {
                write!(f, "field '{}' references non-existent entity '{}'", field, reference)
            }
            ValidationError::Multiple(errors) => {
                write!(f, "multiple validation errors: ")?;
                for (i, err) in errors.iter().enumerate() {
                    if i > 0 {
                        write!(f, "; ")?;
                    }
                    write!(f, "{}", err)?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for ValidationError {}

/// Result type for validation operations.
pub type ValidationResult<T> = Result<T, ValidationError>;

/// Trait for types that can be validated.
pub trait Validate {
    /// Validates the configuration and returns errors if invalid.
    fn validate(&self) -> ValidationResult<()>;

    /// Returns whether the configuration is valid.
    fn is_valid(&self) -> bool {
        self.validate().is_ok()
    }
}

/// Helper for collecting multiple validation errors.
#[derive(Default)]
pub struct ValidationCollector {
    errors: Vec<ValidationError>,
}

impl ValidationCollector {
    /// Creates a new validation collector.
    pub fn new() -> Self {
        Self { errors: Vec::new() }
    }

    /// Adds an error if the condition is true.
    pub fn add_if(&mut self, condition: bool, error: ValidationError) {
        if condition {
            self.errors.push(error);
        }
    }

    /// Adds an error.
    pub fn add(&mut self, error: ValidationError) {
        self.errors.push(error);
    }

    /// Validates that a string field is not empty.
    pub fn require_non_empty(&mut self, field: &'static str, value: &str) {
        if value.is_empty() {
            self.errors.push(ValidationError::EmptyField { field });
        }
    }

    /// Validates that a numeric field is within range.
    pub fn require_range(&mut self, field: &'static str, value: u64, min: Option<u64>, max: Option<u64>) {
        let below_min = min.is_some_and(|m| value < m);
        let above_max = max.is_some_and(|m| value > m);

        if below_min || above_max {
            self.errors.push(ValidationError::OutOfRange {
                field,
                value,
                min,
                max,
            });
        }
    }

    /// Validates that a numeric field is at least a minimum value.
    pub fn require_min(&mut self, field: &'static str, value: u64, min: u64) {
        self.require_range(field, value, Some(min), None);
    }

    /// Validates that a numeric field is at most a maximum value.
    pub fn require_max(&mut self, field: &'static str, value: u64, max: u64) {
        self.require_range(field, value, None, Some(max));
    }

    /// Validates a relation between two fields.
    pub fn require_relation<F>(&mut self, field1: &'static str, field2: &'static str, check: F, message: impl Into<String>)
    where
        F: FnOnce() -> bool,
    {
        if !check() {
            self.errors.push(ValidationError::InvalidRelation {
                field1,
                field2,
                message: message.into(),
            });
        }
    }

    /// Returns the validation result.
    pub fn finish(self) -> ValidationResult<()> {
        match self.errors.len() {
            0 => Ok(()),
            1 => Err(self.errors.into_iter().next().unwrap()),
            _ => Err(ValidationError::Multiple(self.errors)),
        }
    }

    /// Returns whether any errors have been collected.
    pub fn has_errors(&self) -> bool {
        !self.errors.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validation_error_display() {
        let err = ValidationError::EmptyField { field: "name" };
        assert_eq!(format!("{}", err), "field 'name' cannot be empty");

        let err = ValidationError::OutOfRange {
            field: "count",
            value: 0,
            min: Some(1),
            max: Some(100),
        };
        assert_eq!(format!("{}", err), "field 'count' value 0 must be between 1 and 100");

        let err = ValidationError::OutOfRange {
            field: "count",
            value: 0,
            min: Some(1),
            max: None,
        };
        assert_eq!(format!("{}", err), "field 'count' value 0 must be at least 1");
    }

    #[test]
    fn test_validation_collector() {
        let mut collector = ValidationCollector::new();
        collector.require_non_empty("name", "test");
        assert!(collector.finish().is_ok());

        let mut collector = ValidationCollector::new();
        collector.require_non_empty("name", "");
        assert!(collector.finish().is_err());

        let mut collector = ValidationCollector::new();
        collector.require_min("count", 5, 1);
        assert!(collector.finish().is_ok());

        let mut collector = ValidationCollector::new();
        collector.require_min("count", 0, 1);
        assert!(collector.finish().is_err());
    }

    #[test]
    fn test_multiple_errors() {
        let mut collector = ValidationCollector::new();
        collector.require_non_empty("name", "");
        collector.require_min("count", 0, 1);
        let result = collector.finish();
        assert!(result.is_err());

        if let Err(ValidationError::Multiple(errors)) = result {
            assert_eq!(errors.len(), 2);
        } else {
            panic!("expected Multiple error");
        }
    }
}
