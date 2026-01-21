//! APF Controller implementation.
//!
//! This module provides the actual FlowControlInterface implementation
//! that uses queue sets for fair queuing.

use crate::flow_schema::{FlowDistinguisher, FlowSchemaConfig, MatchPredicate};
use crate::flowcontrol::{
    FlowControlInterface, FlowSchema, ForgetWatchFunc,
    NoteFn, PriorityLevelConfiguration, QueueNoteFn, RequestDigest,
    WorkEstimatorFn,
};
use crate::metrics;
use crate::priority_level::{ConfigStats, PriorityLevelConfig, QueueLevelStats};
use crate::queue::{compute_flow_hash, EnqueueError, QueueSet, QueueSetConfig};
use crate::watch_tracker::WatchTracker;

use apiserver_filters_core::RequestInfo;
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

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
    pub fn update_flow_schema(&self, config: FlowSchemaConfig) {
        let mut schemas = self.inner.flow_schemas.write();
        let name = config.name.clone();

        if let Some(existing) = schemas.iter_mut().find(|s| s.name == name) {
            *existing = config;
            info!(flow_schema = %name, "flow schema updated");
        } else {
            schemas.push(config);
            info!(flow_schema = %name, "flow schema created");
        }
    }

    /// Removes a flow schema configuration by name.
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

        // Calculate total nominal concurrency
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
    pub fn start_expiration_cleanup(
        &self,
        interval: Duration,
        mut stop: broadcast::Receiver<()>,
    ) -> tokio::task::JoinHandle<()>
    where
        Self: 'static,
    {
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

    /// Registers a watch with user information.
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
                return None;
            }
        };

        let tracker = Arc::clone(&self.inner.watch_tracker);

        Some(Box::new(move || {
            tracker.unregister(watch_id);
        }))
    }

    /// Async version of handle that doesn't block the runtime.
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

        // Step 4: Get the queue set for this priority level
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

        // Step 5: Try to execute immediately if capacity is available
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
                    drop(state);
                    return {
                        execute();
                        true
                    };
                }
            };

            if queue_set.can_execute_immediately(work_estimate.initial_seats) {
                if queue_set.acquire_capacity(work_estimate.initial_seats) {
                    EnqueueOutcome::ExecuteImmediately
                } else {
                    metrics::observe_queue_length_on_arrival(
                        &priority_level.name,
                        &flow_schema.name,
                        queue_set.waiting_count() as usize,
                    );
                    match queue_set.enqueue(digest.clone(), work_estimate, deadline, flow_hash, flow_schema.name.clone()) {
                        Ok((_queue_idx, rx)) => EnqueueOutcome::Enqueued(rx),
                        Err(EnqueueError::QueueFull) => EnqueueOutcome::Failed,
                    }
                }
            } else {
                metrics::observe_queue_length_on_arrival(
                    &priority_level.name,
                    &flow_schema.name,
                    queue_set.waiting_count() as usize,
                );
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

                {
                    let state = level_state.lock();
                    if let Some(ref qs) = state.queue_set {
                        qs.dispatch();
                    }
                }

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

                let exec_start = Instant::now();
                execute();
                let exec_duration = exec_start.elapsed();

                metrics::observe_execution_duration(
                    &priority_level.name,
                    &flow_schema.name,
                    exec_duration,
                );

                let e2e_duration = start_time.elapsed();
                metrics::observe_e2e_latency(
                    &priority_level.name,
                    &flow_schema.name,
                    e2e_duration,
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
        }
    }

    /// Runs the APF controller until the stop signal is received.
    pub async fn run<F>(&self, stop: F)
    where
        F: std::future::Future<Output = ()> + Send,
    {
        use tokio::time::{interval, Duration};

        info!("Starting API Priority and Fairness controller");

        let borrowing_adjustment_period = Duration::from_secs(10);
        let mut borrowing_interval = interval(borrowing_adjustment_period);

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
    fn update_borrowing(&self) {
        let levels = self.inner.priority_levels.read();

        for (name, state) in levels.iter() {
            let state = state.lock();
            if let Some(ref qs) = state.queue_set {
                let stats = qs.stats();
                let utilization = if state.config.concurrency_limit > 0 {
                    stats.executing_seats as f64 / state.config.concurrency_limit as f64
                } else {
                    0.0
                };

                debug!(
                    priority_level = %name,
                    executing = stats.executing,
                    waiting = stats.waiting,
                    utilization = %format!("{:.1}%", utilization * 100.0),
                    "borrowing update"
                );
            }
        }
    }
}

impl Default for ApfController {
    fn default() -> Self {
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
        drop(levels);

        let state = level_state.lock();
        let queue_set = match &state.queue_set {
            Some(qs) => qs,
            None => {
                drop(state);
                execute();
                return true;
            }
        };

        // Step 5: Try to execute immediately if capacity is available
        if queue_set.can_execute_immediately(work_estimate.initial_seats)
            && queue_set.acquire_capacity(work_estimate.initial_seats)
        {
            drop(state);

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

            let state = level_state.lock();
            if let Some(ref qs) = state.queue_set {
                qs.release_capacity(work_estimate.initial_seats);
                qs.dispatch();
            }

            return true;
        }

        // Step 6: Enqueue the request
        let flow_hash = self.compute_flow_hash(&digest, flow_schema.distinguisher);

        metrics::observe_queue_length_on_arrival(
            &priority_level.name,
            &flow_schema.name,
            queue_set.waiting_count() as usize,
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

        drop(state);

        metrics::update_waiting_count(&priority_level.name, &flow_schema.name, 1);
        queue_note_fn(true);

        debug!(
            priority_level = %priority_level.name,
            flow_schema = %flow_schema.name,
            "request enqueued, waiting for dispatch"
        );

        {
            let state = level_state.lock();
            if let Some(ref qs) = state.queue_set {
                qs.dispatch();
            }
        }

        // Step 7: Wait for dispatch signal (blocking)
        let should_execute = match rx.blocking_recv() {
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

        let exec_start = Instant::now();
        execute();
        let exec_duration = exec_start.elapsed();

        metrics::observe_execution_duration(
            &priority_level.name,
            &flow_schema.name,
            exec_duration,
        );

        let e2e_duration = start_time.elapsed();
        metrics::observe_e2e_latency(
            &priority_level.name,
            &flow_schema.name,
            e2e_duration,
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

    fn register_watch(&self, request_info: &RequestInfo) -> Option<ForgetWatchFunc> {
        self.register_watch_with_user(request_info, "unknown")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apiserver_filters_core::{UserInfo, Verb};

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
    fn test_apf_controller_classification() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("test", "uid", 100));
        controller.add_flow_schema(
            FlowSchemaConfig::new("test-schema", "uid", "test")
                .with_match_predicate(MatchPredicate::Users(vec!["admin".to_string()]))
        );

        let digest = make_digest("admin", "pods", "default");
        let (fs, pl) = controller.classify(&digest);
        assert_eq!(fs.name, "test-schema");
        assert_eq!(pl.name, "test");
    }

    #[test]
    fn test_exempt_priority_level() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::exempt("exempt", "uid"));

        let config = controller.get_priority_level("exempt").unwrap();
        assert!(config.exempt);
    }

    #[test]
    fn test_get_names() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("level1", "uid1", 100));
        controller.add_priority_level(PriorityLevelConfig::new("level2", "uid2", 50));
        controller.add_flow_schema(FlowSchemaConfig::new("schema1", "uid1", "level1"));

        let level_names = controller.get_priority_level_names();
        assert!(level_names.contains(&"level1".to_string()));
        assert!(level_names.contains(&"level2".to_string()));

        let schema_names = controller.get_flow_schema_names();
        assert!(schema_names.contains(&"schema1".to_string()));
    }

    #[test]
    fn test_config_stats() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("test", "uid", 100));
        controller.add_flow_schema(FlowSchemaConfig::new("test-schema", "uid", "test"));

        let stats = controller.config_stats();
        assert_eq!(stats.priority_level_count, 1);
        assert_eq!(stats.flow_schema_count, 1);
    }
}
