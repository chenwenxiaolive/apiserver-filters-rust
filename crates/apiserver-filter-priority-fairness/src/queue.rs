//! Queue implementation for Priority and Fairness.
//!
//! This module provides the queue data structures used for fair queuing in APF.

use crate::flowcontrol::RequestDigest;
use crate::metrics;
use crate::work_estimate::WorkEstimate;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, oneshot};

/// Represents a request waiting in a queue.
#[derive(Debug)]
pub struct QueuedRequest {
    /// The request digest containing request and user info.
    pub digest: RequestDigest,

    /// Work estimate for this request.
    pub work_estimate: WorkEstimate,

    /// When the request arrived.
    pub arrived_at: Instant,

    /// Deadline for waiting in queue.
    pub deadline: Option<Instant>,

    /// Channel to signal when the request can execute.
    pub execute_tx: Option<oneshot::Sender<bool>>,

    /// Sequence number for FIFO ordering within same virtual finish time.
    pub seq_num: u64,

    /// Name of the flow schema that classified this request.
    pub flow_schema: String,
}

impl QueuedRequest {
    /// Creates a new queued request.
    pub fn new(
        digest: RequestDigest,
        work_estimate: WorkEstimate,
        arrived_at: Instant,
        deadline: Option<Instant>,
        execute_tx: oneshot::Sender<bool>,
        seq_num: u64,
        flow_schema: String,
    ) -> Self {
        Self {
            digest,
            work_estimate,
            arrived_at,
            deadline,
            execute_tx: Some(execute_tx),
            seq_num,
            flow_schema,
        }
    }

    /// Returns whether the request has exceeded its deadline.
    pub fn is_expired(&self) -> bool {
        if let Some(deadline) = self.deadline {
            Instant::now() >= deadline
        } else {
            false
        }
    }

    /// Returns how long this request has been waiting.
    pub fn wait_duration(&self) -> Duration {
        self.arrived_at.elapsed()
    }
}

/// A FIFO queue for requests.
#[derive(Debug)]
pub struct FIFOQueue {
    /// Requests waiting in this queue.
    requests: VecDeque<QueuedRequest>,

    /// Virtual start time for fair queuing.
    virtual_start: f64,

    /// Total seats requested by all waiting requests.
    total_seats: u64,
}

impl FIFOQueue {
    /// Creates a new empty FIFO queue.
    pub fn new() -> Self {
        Self {
            requests: VecDeque::new(),
            virtual_start: 0.0,
            total_seats: 0,
        }
    }

    /// Returns the number of requests in the queue.
    pub fn len(&self) -> usize {
        self.requests.len()
    }

    /// Returns whether the queue is empty.
    /// This is a standard companion to len() for API consistency.
    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }

    /// Enqueues a request.
    pub fn enqueue(&mut self, request: QueuedRequest) {
        self.total_seats += request.work_estimate.initial_seats;
        self.requests.push_back(request);
    }

    /// Dequeues the front request.
    pub fn dequeue(&mut self) -> Option<QueuedRequest> {
        if let Some(request) = self.requests.pop_front() {
            self.total_seats = self
                .total_seats
                .saturating_sub(request.work_estimate.initial_seats);
            Some(request)
        } else {
            None
        }
    }

    /// Peeks at the front request without removing it.
    pub fn peek(&self) -> Option<&QueuedRequest> {
        self.requests.front()
    }

    /// Gets the virtual start time.
    pub fn virtual_start(&self) -> f64 {
        self.virtual_start
    }

    /// Sets the virtual start time.
    pub fn set_virtual_start(&mut self, vs: f64) {
        self.virtual_start = vs;
    }

    /// Gets the total seats of all waiting requests.
    pub fn total_seats(&self) -> u64 {
        self.total_seats
    }

    /// Removes expired requests and returns them.
    pub fn remove_expired(&mut self) -> Vec<QueuedRequest> {
        let mut expired = Vec::new();
        let mut i = 0;
        while i < self.requests.len() {
            if self.requests[i].is_expired() {
                if let Some(req) = self.requests.remove(i) {
                    self.total_seats = self
                        .total_seats
                        .saturating_sub(req.work_estimate.initial_seats);
                    expired.push(req);
                }
            } else {
                i += 1;
            }
        }
        expired
    }
}

impl Default for FIFOQueue {
    fn default() -> Self {
        Self::new()
    }
}

/// Configuration for a queue set.
#[derive(Debug, Clone)]
pub struct QueueSetConfig {
    /// Name of the priority level this queue set belongs to.
    pub name: String,

    /// Maximum number of concurrent requests that can execute.
    pub concurrency_limit: u32,

    /// Number of queues in the set.
    pub num_queues: u32,

    /// Maximum queue length per queue.
    pub queue_length_limit: u32,

    /// Number of queues to consider when selecting via shuffle sharding.
    pub hand_size: u32,

    /// Burst capacity - additional temporary capacity above concurrency_limit.
    /// When burst is enabled, up to (concurrency_limit + burst_capacity) requests
    /// can execute simultaneously for short periods.
    pub burst_capacity: u32,

    /// Burst duration in milliseconds. After this duration without going below
    /// concurrency_limit, burst capacity starts to decay.
    pub burst_duration_ms: u64,
}

impl QueueSetConfig {
    /// Creates a new queue set configuration.
    pub fn new(name: impl Into<String>, concurrency_limit: u32) -> Self {
        Self {
            name: name.into(),
            concurrency_limit,
            num_queues: 64,
            queue_length_limit: 50,
            hand_size: 8,
            burst_capacity: 0,
            burst_duration_ms: 1000, // 1 second default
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

    /// Sets the hand size for shuffle sharding.
    pub fn with_hand_size(mut self, hand_size: u32) -> Self {
        self.hand_size = hand_size;
        self
    }

    /// Sets the burst capacity.
    ///
    /// Burst capacity allows the queue set to temporarily exceed its concurrency
    /// limit during traffic spikes. The effective limit becomes
    /// `concurrency_limit + burst_capacity`.
    pub fn with_burst_capacity(mut self, burst_capacity: u32) -> Self {
        self.burst_capacity = burst_capacity;
        self
    }

    /// Sets the burst duration in milliseconds.
    pub fn with_burst_duration_ms(mut self, duration_ms: u64) -> Self {
        self.burst_duration_ms = duration_ms;
        self
    }

    /// Returns the effective maximum capacity (concurrency_limit + burst_capacity).
    pub fn effective_max_capacity(&self) -> u32 {
        self.concurrency_limit.saturating_add(self.burst_capacity)
    }

    /// Validates the configuration and returns errors if invalid.
    ///
    /// Validation rules:
    /// - `name` must not be empty
    /// - `concurrency_limit` must be > 0
    /// - `num_queues` must be > 0
    /// - `queue_length_limit` must be > 0
    /// - `hand_size` must be <= `num_queues`
    /// - `burst_duration_ms` must be > 0 if `burst_capacity` > 0
    pub fn validate(&self) -> crate::validation::ValidationResult<()> {
        use crate::validation::ValidationCollector;

        let mut v = ValidationCollector::new();

        v.require_non_empty("name", &self.name);
        v.require_min("concurrency_limit", self.concurrency_limit as u64, 1);
        v.require_min("num_queues", self.num_queues as u64, 1);
        v.require_min("queue_length_limit", self.queue_length_limit as u64, 1);

        v.require_relation(
            "hand_size",
            "num_queues",
            || self.hand_size <= self.num_queues,
            "hand_size must be <= num_queues",
        );

        if self.burst_capacity > 0 {
            v.require_min("burst_duration_ms", self.burst_duration_ms, 1);
        }

        v.finish()
    }

    /// Returns whether the configuration is valid.
    pub fn is_valid(&self) -> bool {
        self.validate().is_ok()
    }
}

impl Default for QueueSetConfig {
    fn default() -> Self {
        Self::new("default", 100)
    }
}

/// Statistics for a queue set.
#[derive(Debug, Clone, Default)]
pub struct QueueSetStats {
    /// Number of requests currently executing.
    pub executing: u32,

    /// Number of requests currently waiting in queues.
    pub waiting: u32,

    /// Total seats occupied by executing requests.
    pub executing_seats: u64,

    /// Total seats requested by waiting requests.
    pub waiting_seats: u64,

    /// Number of active (non-empty) queues.
    pub active_queues: usize,

    /// Current virtual time.
    pub virtual_time: f64,

    /// Total dispatched requests.
    pub dispatched: u64,

    /// Total rejected requests.
    pub rejected: u64,

    /// Total timed out requests.
    pub timedout: u64,

    /// Total cancelled requests.
    pub cancelled: u64,
}

/// A set of queues for a priority level implementing fair queuing.
pub struct QueueSet {
    /// Configuration for this queue set.
    config: QueueSetConfig,

    /// The queues in this set.
    queues: Vec<Mutex<FIFOQueue>>,

    /// Current number of executing requests.
    executing: AtomicU64,

    /// Current number of seats being used by executing requests.
    executing_seats: AtomicU64,

    /// Global sequence counter for FIFO ordering.
    seq_counter: AtomicU64,

    /// Global virtual time for fair queuing.
    virtual_time: Mutex<f64>,

    /// Last time a request was dispatched (for idle time adjustment).
    last_dispatch_time: Mutex<Option<Instant>>,

    /// Notifier for dispatch wake-up (capacity available or new request enqueued).
    dispatch_notify: Arc<tokio::sync::Notify>,

    /// When burst mode was entered (if currently in burst).
    burst_start_time: Mutex<Option<Instant>>,

    /// Total dispatched requests counter.
    dispatched_count: AtomicU64,

    /// Total rejected requests counter.
    rejected_count: AtomicU64,

    /// Total timed out requests counter.
    timedout_count: AtomicU64,

    /// Total cancelled requests counter.
    cancelled_count: AtomicU64,
}

impl QueueSet {
    /// Creates a new queue set with the given configuration.
    pub fn new(config: QueueSetConfig) -> Self {
        let num_queues = config.num_queues as usize;
        let queues = (0..num_queues)
            .map(|_| Mutex::new(FIFOQueue::new()))
            .collect();

        Self {
            config,
            queues,
            executing: AtomicU64::new(0),
            executing_seats: AtomicU64::new(0),
            seq_counter: AtomicU64::new(0),
            virtual_time: Mutex::new(0.0),
            last_dispatch_time: Mutex::new(None),
            dispatch_notify: Arc::new(tokio::sync::Notify::new()),
            burst_start_time: Mutex::new(None),
            dispatched_count: AtomicU64::new(0),
            rejected_count: AtomicU64::new(0),
            timedout_count: AtomicU64::new(0),
            cancelled_count: AtomicU64::new(0),
        }
    }

    /// Returns the configuration.
    pub fn config(&self) -> &QueueSetConfig {
        &self.config
    }

    /// Returns the next sequence number.
    fn next_seq(&self) -> u64 {
        self.seq_counter.fetch_add(1, Ordering::SeqCst)
    }

    /// Selects queues using shuffle sharding based on flow distinguisher.
    pub fn shuffle_sharding_queues(&self, flow_hash: u64) -> Vec<usize> {
        let num_queues = self.config.num_queues as usize;
        let hand_size = self.config.hand_size as usize;

        if hand_size >= num_queues {
            return (0..num_queues).collect();
        }

        let mut selected = Vec::with_capacity(hand_size);
        let mut hash = flow_hash;

        for i in 0..hand_size {
            // Use different parts of the hash for each selection
            let remaining = num_queues - i;
            let idx = (hash % remaining as u64) as usize;

            // Map to actual queue index, avoiding already selected ones
            let mut actual_idx = idx;
            for &sel in &selected {
                if actual_idx >= sel {
                    actual_idx += 1;
                }
            }
            selected.push(actual_idx);
            selected.sort_unstable();

            // Mix the hash for next iteration
            hash = hash.wrapping_mul(6364136223846793005).wrapping_add(1);
        }

        selected
    }

    /// Selects the best queue from the shuffle sharding set.
    /// Returns the queue index with the smallest virtual finish time.
    pub fn select_queue(&self, flow_hash: u64) -> usize {
        let candidates = self.shuffle_sharding_queues(flow_hash);

        let mut best_idx = candidates[0];
        let mut best_virtual_start = f64::MAX;
        let mut best_len = usize::MAX;

        for &idx in &candidates {
            let queue = self.queues[idx].lock();
            let vs = queue.virtual_start();
            let len = queue.len();

            // Prefer queue with smaller virtual start, then smaller length
            if vs < best_virtual_start || (vs == best_virtual_start && len < best_len) {
                best_virtual_start = vs;
                best_len = len;
                best_idx = idx;
            }
        }

        best_idx
    }

    /// Checks if the system is idle (no waiting or executing requests).
    fn is_idle(&self) -> bool {
        if self.executing.load(Ordering::SeqCst) > 0 {
            return false;
        }

        for queue_mutex in &self.queues {
            let queue = queue_mutex.lock();
            if !queue.is_empty() {
                return false;
            }
        }

        true
    }

    /// Adjusts virtual time when the system has been idle.
    /// This prevents head-of-line blocking for new requests after an idle period.
    ///
    /// When requests arrive after an idle period, without this adjustment,
    /// they would get very high virtual finish times compared to potential
    /// subsequent requests, causing unfair scheduling.
    fn adjust_idle_virtual_time(&self, queue_idx: usize) {
        // Only adjust if the system is idle
        if !self.is_idle() {
            return;
        }

        let vt = self.virtual_time.lock();
        let mut queue = self.queues[queue_idx].lock();

        // Reset the queue's virtual start to the global virtual time
        // This ensures the first request after idle doesn't have an unfair advantage/disadvantage
        if queue.virtual_start() < *vt {
            queue.set_virtual_start(*vt);
        }

        // Update last dispatch time to track idle periods
        let mut last_dispatch = self.last_dispatch_time.lock();
        *last_dispatch = Some(Instant::now());
    }

    /// Gets the minimum virtual start time across all non-empty queues.
    #[allow(dead_code)]
    fn min_virtual_start(&self) -> f64 {
        let mut min_vs = f64::MAX;
        for queue_mutex in &self.queues {
            let queue = queue_mutex.lock();
            if !queue.is_empty() && queue.virtual_start() < min_vs {
                min_vs = queue.virtual_start();
            }
        }
        min_vs
    }

    /// Attempts to enqueue a request.
    /// Returns Ok(receiver) if enqueued, Err if queue is full.
    pub fn enqueue(
        &self,
        digest: RequestDigest,
        work_estimate: WorkEstimate,
        deadline: Option<Instant>,
        flow_hash: u64,
        flow_schema: String,
    ) -> Result<(usize, oneshot::Receiver<bool>), EnqueueError> {
        let queue_idx = self.select_queue(flow_hash);

        // Adjust virtual time if the system has been idle
        self.adjust_idle_virtual_time(queue_idx);

        let (tx, rx) = oneshot::channel();

        let mut queue = self.queues[queue_idx].lock();

        // Check queue length limit
        if queue.len() >= self.config.queue_length_limit as usize {
            return Err(EnqueueError::QueueFull);
        }

        let seq_num = self.next_seq();
        let request = QueuedRequest::new(
            digest,
            work_estimate,
            Instant::now(),
            deadline,
            tx,
            seq_num,
            flow_schema,
        );

        queue.enqueue(request);
        drop(queue);

        // Notify dispatch that a new request is available
        self.dispatch_notify.notify_one();

        Ok((queue_idx, rx))
    }

    /// Returns the current effective capacity limit, considering burst and decay.
    ///
    /// If burst is enabled:
    /// - For the first `burst_duration_ms` in burst mode: full burst capacity available
    /// - After `burst_duration_ms`: burst capacity decays linearly to 0 over another
    ///   `burst_duration_ms` period
    /// - Once fully decayed: only base concurrency_limit is available until burst mode exits
    fn effective_capacity(&self) -> u64 {
        if self.config.burst_capacity == 0 {
            return self.config.concurrency_limit as u64;
        }

        let concurrency_limit = self.config.concurrency_limit as u64;
        let burst_capacity = self.config.burst_capacity as u64;
        let burst_duration = Duration::from_millis(self.config.burst_duration_ms);

        // Check if we're in burst mode and calculate decay
        let burst_start = self.burst_start_time.lock();
        if let Some(start_time) = *burst_start {
            let elapsed = start_time.elapsed();

            if elapsed < burst_duration {
                // Still within burst window - full burst capacity available
                return concurrency_limit + burst_capacity;
            }

            // Burst window expired - calculate decay
            let decay_elapsed = elapsed - burst_duration;
            let decay_ratio = decay_elapsed.as_secs_f64() / burst_duration.as_secs_f64();

            if decay_ratio >= 1.0 {
                // Fully decayed - only base capacity available
                return concurrency_limit;
            }

            // Linear decay: burst_capacity * (1.0 - decay_ratio)
            let available_burst = (burst_capacity as f64 * (1.0 - decay_ratio)) as u64;
            return concurrency_limit + available_burst;
        }

        // Not in burst mode - full burst capacity is available for new bursts
        concurrency_limit + burst_capacity
    }

    /// Returns the current available burst capacity after decay.
    /// Returns 0 if not configured or fully decayed.
    pub fn available_burst_capacity(&self) -> u64 {
        if self.config.burst_capacity == 0 {
            return 0;
        }

        let concurrency_limit = self.config.concurrency_limit as u64;
        let effective = self.effective_capacity();
        effective.saturating_sub(concurrency_limit)
    }

    /// Returns whether burst capacity is currently available.
    pub fn is_burst_available(&self) -> bool {
        if self.config.burst_capacity == 0 {
            return false;
        }

        let current_seats = self.executing_seats.load(Ordering::SeqCst);
        let concurrency_limit = self.config.concurrency_limit as u64;

        // Burst is available if we're at or above normal capacity
        // but below effective max
        if current_seats >= concurrency_limit {
            let effective_max = self.config.effective_max_capacity() as u64;
            return current_seats < effective_max;
        }

        false
    }

    /// Returns whether we're currently in burst mode.
    pub fn is_in_burst(&self) -> bool {
        let current_seats = self.executing_seats.load(Ordering::SeqCst);
        let concurrency_limit = self.config.concurrency_limit as u64;
        current_seats > concurrency_limit
    }

    /// Checks if a request can execute immediately without queuing.
    /// This considers burst capacity if enabled.
    pub fn can_execute_immediately(&self, seats: u64) -> bool {
        let current_seats = self.executing_seats.load(Ordering::SeqCst);
        let effective_limit = self.effective_capacity();

        current_seats + seats <= effective_limit
    }

    /// Acquires execution capacity for a request.
    /// Returns true if capacity was acquired, false otherwise.
    /// This considers burst capacity if enabled.
    pub fn acquire_capacity(&self, seats: u64) -> bool {
        let effective_limit = self.effective_capacity();
        let concurrency_limit = self.config.concurrency_limit as u64;

        loop {
            let current = self.executing_seats.load(Ordering::SeqCst);
            if current + seats > effective_limit {
                return false;
            }

            if self
                .executing_seats
                .compare_exchange(current, current + seats, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                self.executing.fetch_add(1, Ordering::SeqCst);

                // Track burst mode entry
                if current + seats > concurrency_limit && self.config.burst_capacity > 0 {
                    let mut burst_start = self.burst_start_time.lock();
                    if burst_start.is_none() {
                        *burst_start = Some(Instant::now());
                        tracing::debug!(
                            name = %self.config.name,
                            seats = current + seats,
                            limit = concurrency_limit,
                            "entering burst mode"
                        );
                    }
                }

                return true;
            }
        }
    }

    /// Releases execution capacity after a request completes.
    pub fn release_capacity(&self, seats: u64) {
        let concurrency_limit = self.config.concurrency_limit as u64;
        let was_in_burst = self.executing_seats.load(Ordering::SeqCst) > concurrency_limit;

        self.executing_seats.fetch_sub(seats, Ordering::SeqCst);
        self.executing.fetch_sub(1, Ordering::SeqCst);

        // Check if we exited burst mode
        if was_in_burst && self.config.burst_capacity > 0 {
            let current = self.executing_seats.load(Ordering::SeqCst);
            if current <= concurrency_limit {
                let mut burst_start = self.burst_start_time.lock();
                if burst_start.is_some() {
                    tracing::debug!(
                        name = %self.config.name,
                        seats = current,
                        limit = concurrency_limit,
                        "exiting burst mode"
                    );
                    *burst_start = None;
                }
            }
        }

        // Notify dispatch that capacity is now available
        self.dispatch_notify.notify_one();
    }

    /// Adjusts the seats for an executing request from initial to final seats.
    /// This is used for dynamic seat adjustment during request execution.
    ///
    /// # Arguments
    /// * `initial_seats` - The current seats occupied
    /// * `final_seats` - The new seats to occupy
    ///
    /// # Returns
    /// Returns true if the adjustment was successful, false if there wasn't
    /// enough capacity for the increased seats.
    pub fn adjust_seats(&self, initial_seats: u64, final_seats: u64) -> bool {
        if final_seats == initial_seats {
            return true;
        }

        if final_seats > initial_seats {
            // Increasing seats - need to acquire additional capacity
            let additional = final_seats - initial_seats;
            let concurrency_limit = self.config.concurrency_limit as u64;

            loop {
                let current = self.executing_seats.load(Ordering::SeqCst);
                if current + additional > concurrency_limit {
                    // Not enough capacity for the increase
                    tracing::debug!(
                        initial = initial_seats,
                        final_seats = final_seats,
                        current_executing = current,
                        limit = concurrency_limit,
                        "insufficient capacity for seat adjustment"
                    );
                    return false;
                }

                if self
                    .executing_seats
                    .compare_exchange(
                        current,
                        current + additional,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
                {
                    tracing::debug!(
                        initial = initial_seats,
                        final_seats = final_seats,
                        "seats increased during execution"
                    );
                    return true;
                }
            }
        } else {
            // Decreasing seats - always allowed, just release the difference
            let released = initial_seats - final_seats;
            self.executing_seats.fetch_sub(released, Ordering::SeqCst);

            tracing::debug!(
                initial = initial_seats,
                final_seats = final_seats,
                "seats decreased during execution"
            );

            // Notify dispatch that capacity is now available
            self.dispatch_notify.notify_one();
            true
        }
    }

    /// Dispatches requests from queues that can now execute.
    /// Returns the number of requests dispatched.
    pub fn dispatch(&self) -> u32 {
        let mut dispatched = 0;

        // Find the queue with the smallest virtual finish time that has requests
        loop {
            let mut best_queue_idx: Option<usize> = None;
            let mut best_virtual_finish = f64::MAX;
            let mut best_seats = 0u64;

            // Scan all queues to find the best candidate
            for (idx, queue_mutex) in self.queues.iter().enumerate() {
                let queue = queue_mutex.lock();
                if let Some(req) = queue.peek() {
                    // Calculate virtual finish time
                    let vf = queue.virtual_start()
                        + req.work_estimate.initial_seats as f64;

                    if vf < best_virtual_finish {
                        best_virtual_finish = vf;
                        best_queue_idx = Some(idx);
                        best_seats = req.work_estimate.initial_seats;
                    }
                }
            }

            // Try to dispatch from the best queue
            if let Some(idx) = best_queue_idx {
                // Check if we have capacity
                if !self.can_execute_immediately(best_seats) {
                    break;
                }

                // Acquire capacity
                if !self.acquire_capacity(best_seats) {
                    break;
                }

                // Dequeue and dispatch
                let mut queue = self.queues[idx].lock();
                if let Some(mut request) = queue.dequeue() {
                    // Update virtual start for this queue
                    let new_vs = queue.virtual_start()
                        + request.work_estimate.initial_seats as f64;
                    queue.set_virtual_start(new_vs);

                    // Record dispatch latency (time from enqueue to dispatch)
                    let dispatch_latency = request.arrived_at.elapsed();
                    metrics::observe_dispatch_latency(
                        &self.config.name,
                        &request.flow_schema,
                        dispatch_latency,
                    );

                    // Signal the request to execute
                    if let Some(tx) = request.execute_tx.take() {
                        let _ = tx.send(true);
                    }

                    dispatched += 1;

                    // Update global virtual time
                    {
                        let mut vt = self.virtual_time.lock();
                        if *vt < new_vs {
                            *vt = new_vs;
                        }
                    }

                    // Track last dispatch time for idle detection
                    {
                        let mut last_dispatch = self.last_dispatch_time.lock();
                        *last_dispatch = Some(Instant::now());
                    }
                } else {
                    // Queue was emptied between check and dequeue, release capacity
                    self.release_capacity(best_seats);
                }
            } else {
                // No more requests to dispatch
                break;
            }
        }

        dispatched
    }

    /// Starts an async dispatch loop that continuously dispatches requests.
    /// This method runs until the stop signal is received.
    /// Returns a JoinHandle for the dispatch task.
    pub fn start_async_dispatch(
        self: &Arc<Self>,
        mut stop: broadcast::Receiver<()>,
    ) -> tokio::task::JoinHandle<()> {
        let queue_set = Arc::clone(self);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;

                    _ = stop.recv() => {
                        tracing::debug!("async dispatch loop stopping");
                        break;
                    }

                    _ = queue_set.dispatch_notify.notified() => {
                        // Dispatch as many requests as possible
                        queue_set.dispatch();
                    }
                }
            }
        })
    }

    /// Returns a clone of the dispatch notifier for external notification.
    pub fn dispatch_notifier(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.dispatch_notify)
    }

    /// Removes expired requests from all queues.
    /// Returns the expired requests.
    pub fn remove_expired(&self) -> Vec<QueuedRequest> {
        let mut expired = Vec::new();

        for queue_mutex in &self.queues {
            let mut queue = queue_mutex.lock();
            expired.extend(queue.remove_expired());
        }

        expired
    }

    /// Returns current statistics.
    pub fn stats(&self) -> QueueSetStats {
        let executing = self.executing.load(Ordering::SeqCst) as u32;
        let executing_seats = self.executing_seats.load(Ordering::SeqCst);

        let mut waiting = 0u32;
        let mut waiting_seats = 0u64;
        let mut active_queues = 0usize;

        for queue_mutex in &self.queues {
            let queue = queue_mutex.lock();
            let len = queue.len();
            waiting += len as u32;
            waiting_seats += queue.total_seats();
            if len > 0 {
                active_queues += 1;
            }
        }

        let virtual_time = *self.virtual_time.lock();

        QueueSetStats {
            executing,
            waiting,
            executing_seats,
            waiting_seats,
            active_queues,
            virtual_time,
            dispatched: self.dispatched_count.load(Ordering::SeqCst),
            rejected: self.rejected_count.load(Ordering::SeqCst),
            timedout: self.timedout_count.load(Ordering::SeqCst),
            cancelled: self.cancelled_count.load(Ordering::SeqCst),
        }
    }

    /// Increments the dispatched counter.
    pub fn record_dispatched(&self) {
        self.dispatched_count.fetch_add(1, Ordering::SeqCst);
    }

    /// Increments the rejected counter.
    pub fn record_rejected(&self) {
        self.rejected_count.fetch_add(1, Ordering::SeqCst);
    }

    /// Increments the timed out counter.
    pub fn record_timedout(&self) {
        self.timedout_count.fetch_add(1, Ordering::SeqCst);
    }

    /// Increments the cancelled counter.
    pub fn record_cancelled(&self) {
        self.cancelled_count.fetch_add(1, Ordering::SeqCst);
    }

    /// Returns the total number of waiting requests.
    pub fn waiting_count(&self) -> u32 {
        self.queues
            .iter()
            .map(|q| q.lock().len() as u32)
            .sum()
    }

    /// Returns the current executing count.
    pub fn executing_count(&self) -> u32 {
        self.executing.load(Ordering::SeqCst) as u32
    }

    /// Drains all waiting requests from all queues.
    /// Returns the requests in an unspecified order.
    /// This is used for lossless configuration updates.
    ///
    /// Note: This only drains waiting requests. Executing requests will continue
    /// until they complete.
    pub fn drain_all(&self) -> Vec<QueuedRequest> {
        let mut requests = Vec::new();

        for queue_mutex in &self.queues {
            let mut queue = queue_mutex.lock();
            while let Some(request) = queue.dequeue() {
                requests.push(request);
            }
        }

        tracing::debug!(
            name = %self.config.name,
            drained_count = requests.len(),
            "drained all waiting requests"
        );

        requests
    }

    /// Returns whether there are any executing requests.
    /// This is used during configuration updates to check if the old queue
    /// can be safely dropped.
    pub fn has_executing(&self) -> bool {
        self.executing.load(Ordering::SeqCst) > 0
    }

    /// Waits until all executing requests complete.
    /// Returns immediately if there are no executing requests.
    ///
    /// Note: This is a polling-based wait. For better efficiency in async contexts,
    /// consider using a notification mechanism.
    pub async fn wait_for_drain(&self, check_interval: std::time::Duration) {
        while self.has_executing() {
            tokio::time::sleep(check_interval).await;
        }
    }

    /// Enqueues an existing request that was drained from another queue.
    ///
    /// This is used during configuration updates to re-enqueue requests
    /// that were waiting in the old queue. Unlike `enqueue`, this method:
    /// - Preserves the original request's oneshot channel
    /// - Uses the original arrival time and deadline
    /// - Assigns a new sequence number for ordering
    ///
    /// Returns Ok(queue_idx) if enqueued, Err((error, request)) if the queue is full.
    /// The request is returned on error so the caller can handle it appropriately.
    #[allow(clippy::result_large_err)]
    pub fn enqueue_existing(
        &self,
        mut request: QueuedRequest,
        flow_hash: u64,
    ) -> Result<usize, (EnqueueError, QueuedRequest)> {
        let queue_idx = self.select_queue(flow_hash);

        // Adjust virtual time if the system has been idle
        self.adjust_idle_virtual_time(queue_idx);

        let mut queue = self.queues[queue_idx].lock();

        // Check queue length limit
        if queue.len() >= self.config.queue_length_limit as usize {
            return Err((EnqueueError::QueueFull, request));
        }

        // Assign a new sequence number for FIFO ordering within the new queue
        request.seq_num = self.next_seq();

        queue.enqueue(request);
        drop(queue);

        // Notify dispatch that a new request is available
        self.dispatch_notify.notify_one();

        Ok(queue_idx)
    }

    /// Bulk enqueues multiple existing requests that were drained from another queue.
    ///
    /// This is more efficient than calling `enqueue_existing` multiple times
    /// when re-enqueuing many requests during configuration updates.
    ///
    /// Returns a tuple of (successfully enqueued count, failed requests).
    /// Failed requests are returned so the caller can handle them (e.g., reject them).
    pub fn enqueue_existing_bulk(
        &self,
        requests: Vec<QueuedRequest>,
        flow_hash_fn: impl Fn(&QueuedRequest) -> u64,
    ) -> (usize, Vec<QueuedRequest>) {
        let mut success_count = 0;
        let mut failed = Vec::new();

        for request in requests {
            let flow_hash = flow_hash_fn(&request);
            match self.enqueue_existing(request, flow_hash) {
                Ok(_) => success_count += 1,
                Err((_, req)) => {
                    failed.push(req);
                }
            }
        }

        tracing::debug!(
            name = %self.config.name,
            success_count,
            failed_count = failed.len(),
            "bulk enqueued existing requests"
        );

        (success_count, failed)
    }
}

/// Error when enqueueing fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnqueueError {
    /// The queue is full.
    QueueFull,
}

impl std::fmt::Display for EnqueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EnqueueError::QueueFull => write!(f, "queue is full"),
        }
    }
}

impl std::error::Error for EnqueueError {}

/// Computes a hash for flow distinguishing.
pub fn compute_flow_hash(username: &str, resource: &str, namespace: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    use std::collections::hash_map::DefaultHasher;

    let mut hasher = DefaultHasher::new();
    username.hash(&mut hasher);
    resource.hash(&mut hasher);
    namespace.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use apiserver_filters_core::{RequestInfo, UserInfo};
    use std::sync::Arc;

    #[test]
    fn test_fifo_queue_basic() {
        let mut queue = FIFOQueue::new();
        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);

        let (tx, _rx) = oneshot::channel();
        let digest = RequestDigest::new(RequestInfo::default(), UserInfo::new("user1"));
        let request = QueuedRequest::new(
            digest,
            WorkEstimate::new(2),
            Instant::now(),
            None,
            tx,
            1,
            "test-flow".to_string(),
        );

        queue.enqueue(request);
        assert_eq!(queue.len(), 1);
        assert_eq!(queue.total_seats(), 2);

        let dequeued = queue.dequeue().unwrap();
        assert_eq!(dequeued.work_estimate.initial_seats, 2);
        assert!(queue.is_empty());
        assert_eq!(queue.total_seats(), 0);
    }

    #[test]
    fn test_queue_set_config() {
        let config = QueueSetConfig::new("test", 50)
            .with_num_queues(32)
            .with_queue_length_limit(100)
            .with_hand_size(4);

        assert_eq!(config.name, "test");
        assert_eq!(config.concurrency_limit, 50);
        assert_eq!(config.num_queues, 32);
        assert_eq!(config.queue_length_limit, 100);
        assert_eq!(config.hand_size, 4);
    }

    #[test]
    fn test_shuffle_sharding() {
        let config = QueueSetConfig::new("test", 100).with_num_queues(16).with_hand_size(4);
        let qs = QueueSet::new(config);

        // Same hash should give same queues
        let queues1 = qs.shuffle_sharding_queues(12345);
        let queues2 = qs.shuffle_sharding_queues(12345);
        assert_eq!(queues1, queues2);

        // Different hashes should likely give different queues
        let queues3 = qs.shuffle_sharding_queues(67890);
        assert_ne!(queues1, queues3);

        // Should return hand_size queues
        assert_eq!(queues1.len(), 4);

        // All indices should be within range
        for &idx in &queues1 {
            assert!(idx < 16);
        }
    }

    #[test]
    fn test_queue_set_enqueue_dequeue() {
        let config = QueueSetConfig::new("test", 10).with_num_queues(4);
        let qs = QueueSet::new(config);

        let digest = RequestDigest::new(RequestInfo::default(), UserInfo::new("user1"));
        let flow_hash = compute_flow_hash("user1", "pods", "default");

        let result = qs.enqueue(digest, WorkEstimate::new(1), None, flow_hash, "test-flow".to_string());
        assert!(result.is_ok());

        let stats = qs.stats();
        assert_eq!(stats.waiting, 1);
        assert_eq!(stats.executing, 0);
    }

    #[test]
    fn test_queue_set_capacity() {
        let config = QueueSetConfig::new("test", 5);
        let qs = QueueSet::new(config);

        // Should be able to acquire capacity up to limit
        assert!(qs.acquire_capacity(3));
        assert!(qs.acquire_capacity(2));
        assert!(!qs.acquire_capacity(1)); // Over limit

        // Release and try again
        qs.release_capacity(2);
        assert!(qs.acquire_capacity(2));
    }

    #[test]
    fn test_compute_flow_hash() {
        let hash1 = compute_flow_hash("user1", "pods", "default");
        let hash2 = compute_flow_hash("user1", "pods", "default");
        let hash3 = compute_flow_hash("user2", "pods", "default");

        assert_eq!(hash1, hash2);
        assert_ne!(hash1, hash3);
    }

    #[tokio::test]
    async fn test_queue_set_dispatch() {
        let config = QueueSetConfig::new("test", 10).with_num_queues(4);
        let qs = Arc::new(QueueSet::new(config));

        // Enqueue a request
        let digest = RequestDigest::new(RequestInfo::default(), UserInfo::new("user1"));
        let flow_hash = compute_flow_hash("user1", "pods", "default");

        let (queue_idx, rx) = qs
            .enqueue(digest, WorkEstimate::new(1), None, flow_hash, "test-flow".to_string())
            .unwrap();

        assert!(queue_idx < 4);

        // Dispatch should send the request
        let dispatched = qs.dispatch();
        assert_eq!(dispatched, 1);

        // Receiver should get true
        let result = rx.await.unwrap();
        assert!(result);

        // Stats should reflect execution
        let stats = qs.stats();
        assert_eq!(stats.waiting, 0);
        assert_eq!(stats.executing, 1);
    }

    #[test]
    fn test_adjust_seats() {
        let config = QueueSetConfig::new("test", 10);
        let qs = QueueSet::new(config);

        // Acquire initial capacity
        assert!(qs.acquire_capacity(3));
        assert_eq!(qs.stats().executing_seats, 3);

        // Increase seats (should succeed)
        assert!(qs.adjust_seats(3, 5));
        assert_eq!(qs.stats().executing_seats, 5);

        // Try to increase beyond limit (should fail)
        assert!(!qs.adjust_seats(5, 15));
        assert_eq!(qs.stats().executing_seats, 5); // unchanged

        // Decrease seats (should always succeed)
        assert!(qs.adjust_seats(5, 2));
        assert_eq!(qs.stats().executing_seats, 2);

        // Same seats (no-op, should succeed)
        assert!(qs.adjust_seats(2, 2));
        assert_eq!(qs.stats().executing_seats, 2);
    }

    #[tokio::test]
    async fn test_idle_virtual_time_adjustment() {
        let config = QueueSetConfig::new("test", 10).with_num_queues(4);
        let qs = Arc::new(QueueSet::new(config));

        // Enqueue and dispatch first request - this establishes virtual time
        let digest1 = RequestDigest::new(RequestInfo::default(), UserInfo::new("user1"));
        let flow_hash1 = compute_flow_hash("user1", "pods", "default");

        let (_, rx1) = qs
            .enqueue(digest1, WorkEstimate::new(5), None, flow_hash1, "test-flow".to_string())
            .unwrap();

        // Dispatch the request
        qs.dispatch();
        let _ = rx1.await;

        // Release capacity to simulate completion
        qs.release_capacity(5);

        // Now the system should be idle
        // Enqueue another request - it should get proper virtual time adjustment
        let digest2 = RequestDigest::new(RequestInfo::default(), UserInfo::new("user2"));
        let flow_hash2 = compute_flow_hash("user2", "pods", "default");

        let (_, rx2) = qs
            .enqueue(digest2, WorkEstimate::new(3), None, flow_hash2, "test-flow".to_string())
            .unwrap();

        // Dispatch should work properly
        let dispatched = qs.dispatch();
        assert_eq!(dispatched, 1);

        let result = rx2.await.unwrap();
        assert!(result);

        // Stats should show one executing
        let stats = qs.stats();
        assert_eq!(stats.executing, 1);
        assert_eq!(stats.executing_seats, 3);
    }

    #[test]
    fn test_burst_capacity() {
        let config = QueueSetConfig::new("test", 5)
            .with_burst_capacity(3)
            .with_burst_duration_ms(5000);

        let qs = QueueSet::new(config);

        // Should be able to acquire up to normal limit
        assert!(qs.acquire_capacity(5));
        assert_eq!(qs.stats().executing_seats, 5);
        assert!(!qs.is_in_burst());

        // Should be able to use burst capacity
        assert!(qs.acquire_capacity(2));
        assert_eq!(qs.stats().executing_seats, 7);
        assert!(qs.is_in_burst());

        // Should be able to use more burst
        assert!(qs.acquire_capacity(1));
        assert_eq!(qs.stats().executing_seats, 8);

        // Should not exceed effective max (5 + 3 = 8)
        assert!(!qs.acquire_capacity(1));

        // Release to exit burst
        qs.release_capacity(4);
        assert_eq!(qs.stats().executing_seats, 4);
        assert!(!qs.is_in_burst());
    }

    #[test]
    fn test_burst_config() {
        let config = QueueSetConfig::new("test", 10)
            .with_burst_capacity(5)
            .with_burst_duration_ms(2000);

        assert_eq!(config.concurrency_limit, 10);
        assert_eq!(config.burst_capacity, 5);
        assert_eq!(config.burst_duration_ms, 2000);
        assert_eq!(config.effective_max_capacity(), 15);
    }

    #[test]
    fn test_queue_set_config_validation() {
        // Valid config
        let config = QueueSetConfig::new("test", 10)
            .with_num_queues(8)
            .with_hand_size(4);
        assert!(config.validate().is_ok());

        // Invalid: empty name
        let config = QueueSetConfig {
            name: String::new(),
            concurrency_limit: 10,
            num_queues: 8,
            queue_length_limit: 50,
            hand_size: 4,
            burst_capacity: 0,
            burst_duration_ms: 1000,
        };
        assert!(config.validate().is_err());

        // Invalid: concurrency_limit = 0
        let config = QueueSetConfig::new("test", 0);
        assert!(config.validate().is_err());

        // Invalid: hand_size > num_queues
        let config = QueueSetConfig::new("test", 10)
            .with_num_queues(4)
            .with_hand_size(8);
        assert!(config.validate().is_err());

        // Invalid: burst_capacity > 0 but burst_duration_ms = 0
        let config = QueueSetConfig::new("test", 10)
            .with_burst_capacity(5)
            .with_burst_duration_ms(0);
        assert!(config.validate().is_err());

        // Valid: burst_capacity with duration
        let config = QueueSetConfig::new("test", 10)
            .with_burst_capacity(5)
            .with_burst_duration_ms(1000);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_available_burst_capacity() {
        // Without burst configured
        let config = QueueSetConfig::new("test", 10);
        let qs = QueueSet::new(config);
        assert_eq!(qs.available_burst_capacity(), 0);

        // With burst configured but not in burst mode
        let config = QueueSetConfig::new("test", 10)
            .with_burst_capacity(5)
            .with_burst_duration_ms(1000);
        let qs = QueueSet::new(config);
        assert_eq!(qs.available_burst_capacity(), 5);

        // Enter burst mode
        assert!(qs.acquire_capacity(10)); // Fill to capacity
        assert!(qs.acquire_capacity(3));  // Enter burst
        assert!(qs.is_in_burst());
        // Should still have burst capacity available (within burst window)
        assert!(qs.available_burst_capacity() > 0);
    }

    #[tokio::test]
    async fn test_burst_decay() {
        // Use very short durations for testing
        let config = QueueSetConfig::new("test", 10)
            .with_burst_capacity(10)
            .with_burst_duration_ms(50); // 50ms burst window

        let qs = QueueSet::new(config);

        // Acquire capacity to enter burst mode
        assert!(qs.acquire_capacity(10)); // Fill to normal capacity
        assert!(qs.acquire_capacity(5));  // Enter burst (now at 15)
        assert!(qs.is_in_burst());

        // Initially, full burst capacity should be available
        let initial_burst = qs.available_burst_capacity();
        assert!(initial_burst > 0, "Should have burst capacity initially");

        // Wait for burst window to expire and decay to start
        tokio::time::sleep(Duration::from_millis(60)).await;

        // Some decay should have occurred
        let after_window = qs.available_burst_capacity();
        assert!(
            after_window < initial_burst,
            "Burst capacity should start decaying after burst window: initial={}, after={}",
            initial_burst,
            after_window
        );

        // Wait for full decay (another burst_duration_ms)
        tokio::time::sleep(Duration::from_millis(60)).await;

        // Should be fully decayed
        let after_decay = qs.available_burst_capacity();
        assert_eq!(
            after_decay, 0,
            "Burst capacity should be fully decayed: got {}",
            after_decay
        );

        // Effective capacity should now be just the base limit
        // But we still have 15 seats acquired, so can't acquire more
        assert!(!qs.can_execute_immediately(1));

        // Release some capacity
        qs.release_capacity(10);
        assert!(!qs.is_in_burst()); // Now at 5, below limit

        // After exiting burst mode, burst capacity should be available again
        assert_eq!(qs.available_burst_capacity(), 10);
    }
}
