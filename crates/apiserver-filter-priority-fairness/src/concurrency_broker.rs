//! Concurrency broker for managing excess capacity sharing.
//!
//! This module implements the excess capacity sharing algorithm where priority
//! levels can borrow unused capacity from other levels.

use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_concurrency_broker_basic() {
        let broker = ConcurrencyBroker::with_capacity(100);
        broker.register_priority_level("high", 60, 80);
        broker.register_priority_level("low", 40, 60);

        assert_eq!(broker.total_capacity(), 100);
        assert_eq!(broker.used_capacity(), 0);
        assert_eq!(broker.available_capacity(), 100);
    }

    #[test]
    fn test_concurrency_broker_acquire_release() {
        let broker = ConcurrencyBroker::with_capacity(100);
        broker.register_priority_level("test", 50, 80);

        // Acquire within assured
        assert!(broker.try_acquire("test", 30, 80));
        assert_eq!(broker.get_usage("test"), 30);
        assert_eq!(broker.used_capacity(), 30);

        // Acquire more (borrowing)
        assert!(broker.try_acquire("test", 20, 80));
        assert_eq!(broker.get_usage("test"), 50);
        assert!(broker.is_borrowing("test") == false); // Still at assured

        // Release
        broker.release("test", 30);
        assert_eq!(broker.get_usage("test"), 20);
        assert_eq!(broker.used_capacity(), 20);
    }

    #[test]
    fn test_concurrency_broker_excess_capacity_sharing() {
        let broker = ConcurrencyBroker::with_capacity(100);
        broker.register_priority_level("high", 60, 100);
        broker.register_priority_level("low", 40, 100);

        // High uses only 30 (lending 30)
        assert!(broker.try_acquire("high", 30, 100));

        // Low can borrow excess
        assert!(broker.try_acquire("low", 50, 100));
        assert!(broker.is_borrowing("low"));

        // Check stats
        let stats = broker.stats();
        assert_eq!(stats.total_capacity, 100);
        assert_eq!(stats.used_capacity, 80);
    }

    #[test]
    fn test_concurrency_broker_stats() {
        let broker = ConcurrencyBroker::with_capacity(100);
        broker.register_priority_level("level1", 50, 80);
        broker.register_priority_level("level2", 30, 60);

        broker.try_acquire("level1", 40, 80);
        broker.try_acquire("level2", 20, 60);

        let stats = broker.stats();
        assert_eq!(stats.sum_assured, 80);
        assert_eq!(stats.used_capacity, 60);

        let level1_stats = stats.level_stats.get("level1").unwrap();
        assert_eq!(level1_stats.current_usage, 40);
        assert_eq!(level1_stats.lendable, 10); // 50 - 40
    }

    #[test]
    fn test_concurrency_broker_advanced() {
        let broker = ConcurrencyBroker::with_capacity(100);
        broker.register_priority_level("critical", 40, 60);
        broker.register_priority_level("normal", 30, 50);
        broker.register_priority_level("batch", 20, 40);

        // Critical uses its assured
        assert!(broker.try_acquire("critical", 40, 60));

        // Normal uses some
        assert!(broker.try_acquire("normal", 20, 50));

        // Batch can borrow remaining
        assert!(broker.try_acquire("batch", 30, 40));

        // No more capacity
        assert!(!broker.try_acquire("batch", 20, 40));

        // Check lendable
        assert_eq!(broker.lendable_capacity("critical"), 0);
        assert_eq!(broker.lendable_capacity("normal"), 10);
    }
}
