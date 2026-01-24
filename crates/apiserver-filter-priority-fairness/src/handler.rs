//! Priority and Fairness HTTP handler.

use crate::classification::PriorityAndFairnessClassification;
use crate::flowcontrol::{
    DroppedRequestsTracker, FlowControlInterface, FlowSchema, InitializationSignal,
    NoteFn, PriorityLevelConfiguration, QueueNoteFn, RequestDigest, WorkEstimatorFn,
};
use crate::metrics::{
    observe_work_estimated_seats, record_dropped_request, record_request_termination,
    EXECUTING_WATERMARK, WAITING_WATERMARK,
};
use crate::watermark::{MUTATING_EXECUTING, MUTATING_WAITING, READ_ONLY_EXECUTING, READ_ONLY_WAITING};
use crate::work_estimate::WorkEstimate;
use crate::{HEADER_MATCHED_FLOW_SCHEMA_UID, HEADER_MATCHED_PRIORITY_LEVEL_UID};

use apiserver_filters_core::{RequestInfo, UserInfo};
use http::header::HeaderValue;
use http::{Request, Response, StatusCode};
use hyper::body::HttpBody;
use parking_lot::Mutex;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

// ============================================================================
// Custom Service/Layer traits to replace tower
// ============================================================================

/// A trait representing an asynchronous service.
/// This is a simplified version of tower::Service.
pub trait Service<Request> {
    /// The response type returned by the service.
    type Response;
    /// The error type returned by the service.
    type Error;
    /// The future response value.
    type Future: Future<Output = Result<Self::Response, Self::Error>> + Send;

    /// Returns `Poll::Ready(Ok(()))` when the service is able to process requests.
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>>;

    /// Process the request and return the response asynchronously.
    fn call(&mut self, req: Request) -> Self::Future;
}

/// A trait for producing middleware that wraps services.
/// This is a simplified version of tower::Layer.
pub trait Layer<S> {
    /// The wrapped service type.
    type Service;

    /// Wrap the given service with the middleware.
    fn layer(&self, inner: S) -> Self::Service;
}

/// Type alias for long-running request check function.
pub type LongRunningRequestCheck<ReqBody> =
    Arc<dyn Fn(&Request<ReqBody>, &RequestInfo) -> bool + Send + Sync>;

/// Type alias for work estimator function.
pub type WorkEstimator<ReqBody> =
    Arc<dyn Fn(&Request<ReqBody>, &str, &str) -> WorkEstimate + Send + Sync>;

/// Type alias for request info extractor.
pub type RequestInfoExtractor<ReqBody> =
    Arc<dyn Fn(&Request<ReqBody>) -> Option<RequestInfo> + Send + Sync>;

/// Type alias for user info extractor.
pub type UserInfoExtractor<ReqBody> =
    Arc<dyn Fn(&Request<ReqBody>) -> Option<UserInfo> + Send + Sync>;

/// Type alias for request deadline extractor.
/// Returns the deadline (if any) for the request.
pub type RequestDeadlineExtractor<ReqBody> =
    Arc<dyn Fn(&Request<ReqBody>) -> Option<Instant> + Send + Sync>;

/// Configuration for the Priority and Fairness handler.
pub struct PriorityAndFairnessConfig<ReqBody> {
    /// Check if a request is long-running (bypass flow control).
    pub long_running_request_check: Option<LongRunningRequestCheck<ReqBody>>,

    /// Flow control interface.
    pub flow_control: Arc<dyn FlowControlInterface>,

    /// Work estimator function.
    pub work_estimator: WorkEstimator<ReqBody>,

    /// Default wait limit for requests.
    pub default_request_wait_limit: Duration,

    /// Extract request info from request.
    pub request_info_extractor: RequestInfoExtractor<ReqBody>,

    /// Extract user info from request.
    pub user_info_extractor: UserInfoExtractor<ReqBody>,

    /// Extract request deadline from request (optional).
    /// If not provided, no external deadline is used.
    pub request_deadline_extractor: Option<RequestDeadlineExtractor<ReqBody>>,
}

/// Priority and Fairness handler that wraps an inner service.
pub struct PriorityAndFairnessHandler<S, ReqBody> {
    /// Inner service to call for requests that pass flow control.
    inner: S,

    /// Configuration.
    config: Arc<PriorityAndFairnessConfig<ReqBody>>,

    /// Dropped requests tracker.
    dropped_requests: Arc<DroppedRequestsTracker>,
}

impl<S, ReqBody> PriorityAndFairnessHandler<S, ReqBody> {
    /// Creates a new PriorityAndFairnessHandler.
    pub fn new(inner: S, config: PriorityAndFairnessConfig<ReqBody>) -> Self {
        Self {
            inner,
            config: Arc::new(config),
            dropped_requests: Arc::new(DroppedRequestsTracker::new()),
        }
    }
}

impl<S: Clone, ReqBody> Clone for PriorityAndFairnessHandler<S, ReqBody> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            config: Arc::clone(&self.config),
            dropped_requests: Arc::clone(&self.dropped_requests),
        }
    }
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for PriorityAndFairnessHandler<S, ReqBody>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Send,
    ReqBody: HttpBody + Send + 'static,
    ResBody: HttpBody + Default + Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        let inner = self.inner.clone();
        let config = Arc::clone(&self.config);
        let dropped_requests = Arc::clone(&self.dropped_requests);

        Box::pin(async move {
            handle_request(req, inner, config, dropped_requests).await
        })
    }
}

/// Handle a request through priority and fairness.
async fn handle_request<S, ReqBody, ResBody>(
    req: Request<ReqBody>,
    mut inner: S,
    config: Arc<PriorityAndFairnessConfig<ReqBody>>,
    dropped_requests: Arc<DroppedRequestsTracker>,
) -> Result<Response<ResBody>, S::Error>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Send,
    ReqBody: HttpBody + Send + 'static,
    ResBody: HttpBody + Default + Send + 'static,
{
    // Record request arrival time for deadline calculation
    let req_arrived_at = Instant::now();

    // Extract request info
    let request_info = match (config.request_info_extractor)(&req) {
        Some(info) => info,
        None => {
            return Ok(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "no RequestInfo found in context",
            ));
        }
    };

    // Extract user info
    let user = match (config.user_info_extractor)(&req) {
        Some(user) => user,
        None => {
            return Ok(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "no User found in context",
            ));
        }
    };

    let is_watch_request = request_info.is_watch();
    let is_mutating = request_info.is_mutating();
    let method = req.method().to_string();
    let uri = req.uri().to_string();

    if let Some(ref check) = config.long_running_request_check {
        if check(&req, &request_info) && !is_watch_request {
            log::debug!(
                "serving as long-running request: request_info={:?}, user={}",
                request_info, user.username
            );
            return inner.call(req).await;
        }
    }

    // Extract request deadline if extractor is configured
    let request_deadline = config
        .request_deadline_extractor
        .as_ref()
        .and_then(|extractor| extractor(&req));

    // Calculate wait deadline for queue waiting
    let wait_deadline = get_request_wait_deadline(
        req_arrived_at,
        request_deadline,
        config.default_request_wait_limit,
    );

    // Call work estimator early with request reference to get request-specific estimate.
    // We pass empty strings for classification since we don't have it yet.
    // The actual classification info will be used for metrics logging in the closure.
    let base_estimate = (config.work_estimator)(&req, "", "");

    // Classification result
    let classification: Arc<Mutex<Option<PriorityAndFairnessClassification>>> =
        Arc::new(Mutex::new(None));
    let classification_for_note = Arc::clone(&classification);

    // Note function for classification
    let note_fn: NoteFn = Box::new(move |fs: &FlowSchema, pl: &PriorityLevelConfiguration, _flow_distinguisher: &str| {
        let mut class = classification_for_note.lock();
        *class = Some(PriorityAndFairnessClassification::new(
            &fs.name,
            &fs.uid,
            &pl.name,
            &pl.uid,
        ));

        log::debug!(
            "request classified: priority_level={}, flow_schema={}",
            crate::truncate_log_field(&pl.name), crate::truncate_log_field(&fs.name)
        );
    });

    let classification_for_work = Arc::clone(&classification);
    let work_estimator: WorkEstimatorFn = Arc::new(move || {
        let class = classification_for_work.lock();
        if let Some(ref c) = *class {
            observe_work_estimated_seats(&c.priority_level_name, &c.flow_schema_name, base_estimate.max_seats());
            base_estimate
        } else {
            log::error!("work estimator invoked before classification");
            base_estimate
        }
    });

    // Queue note function
    let queue_note_fn: QueueNoteFn = Box::new(move |in_queue: bool| {
        let delta = if in_queue { 1 } else { -1 };
        if is_mutating {
            let new_val = MUTATING_WAITING.fetch_add(delta, Ordering::Relaxed) + delta;
            WAITING_WATERMARK.record_mutating(new_val);
        } else {
            let new_val = READ_ONLY_WAITING.fetch_add(delta, Ordering::Relaxed) + delta;
            WAITING_WATERMARK.record_read_only(new_val);
        }
    });

    // Track execution state
    let served = Arc::new(Mutex::new(false));

    // Create request digest
    let digest = RequestDigest::new(request_info.clone(), user);

    // For non-watch requests, we handle synchronously through flow control
    if !is_watch_request {
        let served_clone = Arc::clone(&served);

        let execute = Box::new(move || {
            *served_clone.lock() = true;
        });

        let was_executed = config.flow_control.handle(
            digest,
            Some(wait_deadline),
            note_fn,
            work_estimator,
            queue_note_fn,
            execute,
        );

        if was_executed {
            // Record executing watermark during actual execution
            if is_mutating {
                let new_val = MUTATING_EXECUTING.fetch_add(1, Ordering::Relaxed) + 1;
                EXECUTING_WATERMARK.record_mutating(new_val);
            } else {
                let new_val = READ_ONLY_EXECUTING.fetch_add(1, Ordering::Relaxed) + 1;
                EXECUTING_WATERMARK.record_read_only(new_val);
            }

            // Actually call the inner service
            let result = inner.call(req).await;

            // Decrement executing counter after actual execution
            if is_mutating {
                MUTATING_EXECUTING.fetch_sub(1, Ordering::Relaxed);
            } else {
                READ_ONLY_EXECUTING.fetch_sub(1, Ordering::Relaxed);
            }

            let mut response = result?;

            // Record successful request termination
            record_request_termination(&method, &uri, "apiserver", response.status().as_u16());

            // Set response headers
            if let Some(ref class) = *classification.lock() {
                if let Ok(val) = HeaderValue::from_str(&class.priority_level_uid) {
                    response.headers_mut().insert(HEADER_MATCHED_PRIORITY_LEVEL_UID, val);
                }
                if let Ok(val) = HeaderValue::from_str(&class.flow_schema_uid) {
                    response.headers_mut().insert(HEADER_MATCHED_FLOW_SCHEMA_UID, val);
                }
            }

            return Ok(response);
        }
    } else {
        // Watch request handling
        // For watch requests, we need special handling with initialization signals

        // First, check watch capacity and register the watch
        let forget_watch = match config.flow_control.register_watch(&request_info) {
            Some(forget_fn) => forget_fn,
            None => {
                // Watch capacity exceeded - reject immediately
                log::warn!(
                    "watch request rejected: capacity exceeded, resource={}, namespace={}",
                    request_info.resource, request_info.namespace
                );
                record_dropped_request(&method, &uri, "apiserver", is_mutating);
                record_request_termination(&method, &uri, "apiserver", 429);
                dropped_requests.record_dropped_request("watch-capacity");
                let retry_after = dropped_requests.get_retry_after("watch-capacity");
                return Ok(too_many_requests_response(retry_after));
            }
        };

        // Wrap in Option for deferred cleanup (FnOnce can only be called once)
        let forget_watch = Arc::new(Mutex::new(Some(forget_watch)));

        let init_signal = InitializationSignal::new();
        let (should_start_tx, should_start_rx) = tokio::sync::oneshot::channel::<()>();
        let should_start_tx = Arc::new(Mutex::new(Some(should_start_tx)));

        let served_clone = Arc::clone(&served);
        let should_start_tx_clone = Arc::clone(&should_start_tx);

        let execute = Box::new(move || {
            *served_clone.lock() = true;

            // Signal that watch can start
            if let Some(tx) = should_start_tx_clone.lock().take() {
                let _ = tx.send(());
            }
        });

        let was_executed = config.flow_control.handle(
            digest,
            Some(wait_deadline),
            note_fn,
            work_estimator,
            queue_note_fn,
            execute,
        );

        // Ensure the signal is sent if we're not executing (cleanup)
        if !was_executed {
            if let Some(tx) = should_start_tx.lock().take() {
                let _ = tx.send(());
            }
            // Unregister the watch since we're not proceeding
            if let Some(forget_fn) = forget_watch.lock().take() {
                forget_fn();
            }
        }

        if was_executed {
            // Wait for signal to start
            let _ = should_start_rx.await;

            // Record executing watermark during actual execution
            if is_mutating {
                let new_val = MUTATING_EXECUTING.fetch_add(1, Ordering::Relaxed) + 1;
                EXECUTING_WATERMARK.record_mutating(new_val);
            } else {
                let new_val = READ_ONLY_EXECUTING.fetch_add(1, Ordering::Relaxed) + 1;
                EXECUTING_WATERMARK.record_read_only(new_val);
            }

            // Call inner service for watch
            let result = inner.call(req).await;

            // Signal initialization complete
            init_signal.signal();

            // Decrement executing counter after actual execution
            if is_mutating {
                MUTATING_EXECUTING.fetch_sub(1, Ordering::Relaxed);
            } else {
                READ_ONLY_EXECUTING.fetch_sub(1, Ordering::Relaxed);
            }

            // Unregister the watch now that it's complete
            if let Some(forget_fn) = forget_watch.lock().take() {
                forget_fn();
            }

            let mut response = result?;

            // Record successful watch request termination
            record_request_termination(&method, &uri, "apiserver", response.status().as_u16());

            // Set response headers
            if let Some(ref class) = *classification.lock() {
                if let Ok(val) = HeaderValue::from_str(&class.priority_level_uid) {
                    response.headers_mut().insert(HEADER_MATCHED_PRIORITY_LEVEL_UID, val);
                }
                if let Ok(val) = HeaderValue::from_str(&class.flow_schema_uid) {
                    response.headers_mut().insert(HEADER_MATCHED_FLOW_SCHEMA_UID, val);
                }
            }

            return Ok(response);
        }
    }

    // Request was not served - return 429 Too Many Requests
    let class = classification.lock();
    let priority_level_name = class
        .as_ref()
        .map(|c| c.priority_level_name.as_str())
        .unwrap_or("unknown");

    record_dropped_request(&method, &uri, "apiserver", is_mutating);
    record_request_termination(&method, &uri, "apiserver", 429);
    dropped_requests.record_dropped_request(priority_level_name);

    let retry_after = dropped_requests.get_retry_after(priority_level_name);
    Ok(too_many_requests_response(retry_after))
}

/// Create an error response.
fn error_response<B: HttpBody + Default>(status: StatusCode, message: &str) -> Response<B> {
    log::error!("error response: status={}, message={}", status.as_u16(), message);
    let mut response = Response::new(B::default());
    *response.status_mut() = status;
    response
}

/// Create a 429 Too Many Requests response.
fn too_many_requests_response<B: HttpBody + Default>(retry_after: u32) -> Response<B> {
    let mut response = Response::new(B::default());
    *response.status_mut() = StatusCode::TOO_MANY_REQUESTS;
    if let Ok(val) = HeaderValue::from_str(&retry_after.to_string()) {
        response.headers_mut().insert("Retry-After", val);
    }
    response
}

/// Layer for applying Priority and Fairness to a service.
pub struct PriorityAndFairnessLayer<ReqBody> {
    config: Arc<PriorityAndFairnessConfig<ReqBody>>,
}

impl<ReqBody> PriorityAndFairnessLayer<ReqBody> {
    /// Creates a new PriorityAndFairnessLayer.
    pub fn new(config: PriorityAndFairnessConfig<ReqBody>) -> Self {
        Self {
            config: Arc::new(config),
        }
    }
}

impl<S, ReqBody> Layer<S> for PriorityAndFairnessLayer<ReqBody>
where
    ReqBody: 'static,
{
    type Service = PriorityAndFairnessHandler<S, ReqBody>;

    fn layer(&self, inner: S) -> Self::Service {
        PriorityAndFairnessHandler {
            inner,
            config: Arc::clone(&self.config),
            dropped_requests: Arc::new(DroppedRequestsTracker::new()),
        }
    }
}

impl<ReqBody> Clone for PriorityAndFairnessLayer<ReqBody> {
    fn clone(&self) -> Self {
        Self {
            config: Arc::clone(&self.config),
        }
    }
}

/// Create a Priority and Fairness middleware.
///
/// This is the main entry point, similar to Go's WithPriorityAndFairness.
pub fn with_priority_and_fairness<S, ReqBody>(
    inner: S,
    flow_control: Arc<dyn FlowControlInterface>,
    work_estimator: WorkEstimator<ReqBody>,
    request_info_extractor: RequestInfoExtractor<ReqBody>,
    user_info_extractor: UserInfoExtractor<ReqBody>,
    default_request_wait_limit: Duration,
) -> PriorityAndFairnessHandler<S, ReqBody> {
    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control,
        work_estimator,
        default_request_wait_limit,
        request_info_extractor,
        user_info_extractor,
        request_deadline_extractor: None,
    };

    PriorityAndFairnessHandler::new(inner, config)
}

/// Compute the wait context deadline for a request.
///
/// The wait limit is:
/// - If request has deadline: min(remaining deadline / 4, 1 minute)
/// - If no deadline: min(default_wait_limit, 1 minute)
pub fn get_request_wait_deadline(
    req_arrived_at: Instant,
    deadline: Option<Instant>,
    default_wait_limit: Duration,
) -> Instant {
    let wait_limit = if let Some(deadline) = deadline {
        let remaining = deadline.saturating_duration_since(req_arrived_at);
        remaining / 4
    } else {
        default_wait_limit
    };

    // Cap at 1 minute
    let wait_limit = wait_limit.min(Duration::from_secs(60));

    req_arrived_at + wait_limit
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_request_wait_deadline() {
        let now = Instant::now();
        let default_limit = Duration::from_secs(30);

        // No deadline - uses default
        let deadline = get_request_wait_deadline(now, None, default_limit);
        assert!(deadline > now);
        assert!(deadline <= now + default_limit);

        // With deadline - uses 1/4 of remaining
        let req_deadline = now + Duration::from_secs(40);
        let deadline = get_request_wait_deadline(now, Some(req_deadline), default_limit);
        // Should be ~10 seconds (40/4)
        assert!((deadline.duration_since(now).as_secs() as i64 - 10).abs() <= 1);

        // Long deadline - capped at 1 minute
        let req_deadline = now + Duration::from_secs(600); // 10 minutes
        let deadline = get_request_wait_deadline(now, Some(req_deadline), default_limit);
        // Would be 150 seconds (600/4) but capped at 60
        assert!(deadline <= now + Duration::from_secs(60));
    }
}
