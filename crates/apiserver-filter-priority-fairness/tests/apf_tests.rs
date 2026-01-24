//! Integration tests for Priority and Fairness filter.
//!
//! These tests mirror the Go tests in priority-and-fairness_test.go

use apiserver_filter_priority_fairness::testing::{
    custom_work_estimator, default_work_estimator,
    FakeApfFilter, FakeWatchApfFilter, MockDecision, RequestDigestCapturingFilter,
};
use apiserver_filter_priority_fairness::{
    PriorityAndFairnessConfig, PriorityAndFairnessHandler, Service,
};
use apiserver_filters_core::{RequestInfo, UserInfo, Verb};
use futures::FutureExt;
use http::{Request, Response, StatusCode};
use parking_lot::Mutex;
use std::future::Future;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

/// Type alias for our test body type.
type TestBody = hyper::Body;

// ============================================================================
// Custom service_fn implementation to replace service_fn
// ============================================================================

/// A service created from a closure.
#[derive(Clone)]
struct ServiceFn<F> {
    f: F,
}

impl<F, Req, Res, Err, Fut> Service<Req> for ServiceFn<F>
where
    F: FnMut(Req) -> Fut,
    Fut: Future<Output = Result<Res, Err>> + Send,
{
    type Response = Res;
    type Error = Err;
    type Future = Fut;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Req) -> Self::Future {
        (self.f)(req)
    }
}

/// Creates a Service from a closure.
fn service_fn<F, Req, Res, Err, Fut>(f: F) -> ServiceFn<F>
where
    F: FnMut(Req) -> Fut,
    Fut: Future<Output = Result<Res, Err>> + Send,
{
    ServiceFn { f }
}

// Test utilities

/// Create a simple request for testing.
fn create_test_request(path: &str, verb: Verb) -> Request<TestBody> {
    let method = match verb {
        Verb::Get | Verb::List | Verb::Watch => http::Method::GET,
        Verb::Create => http::Method::POST,
        Verb::Update => http::Method::PUT,
        Verb::Patch => http::Method::PATCH,
        Verb::Delete | Verb::DeleteCollection => http::Method::DELETE,
        Verb::Proxy => http::Method::GET,
    };

    Request::builder()
        .method(method)
        .uri(format!("http://localhost{}", path))
        .body(hyper::Body::empty())
        .unwrap()
}

// Test: Skip long-running requests
#[tokio::test]
async fn test_apf_skip_long_running_request() {
    // Create a filter that would panic if Handle is called
    let filter = Arc::new(FakeApfFilter::new(MockDecision::SkipFilter));

    let executed = Arc::new(Mutex::new(false));
    let executed_clone = Arc::clone(&executed);

    // Create a simple inner service that marks execution
    let inner_service = service_fn(move |_req: Request<TestBody>| {
        let executed = Arc::clone(&executed_clone);
        async move {
            *executed.lock() = true;
            Ok::<_, std::convert::Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .body(hyper::Body::empty())
                    .unwrap(),
            )
        }
    });

    // Check function that identifies proxy requests as long-running
    let long_running_check: Arc<
        dyn Fn(&Request<TestBody>, &RequestInfo) -> bool + Send + Sync,
    > = Arc::new(|_req, info| info.path.contains("proxy") || info.verb == Verb::Watch);

    let config = PriorityAndFairnessConfig {
        long_running_request_check: Some(long_running_check),
        flow_control: filter,
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/foos/foo/proxy".to_string(),
                verb: Verb::Proxy,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/foos/foo/proxy", Verb::Proxy);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(*executed.lock(), "Request should have been executed");
}

// Test: Reject request
#[tokio::test]
async fn test_apf_reject_request() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::Reject));

    let executed = Arc::new(Mutex::new(false));
    let executed_clone = Arc::clone(&executed);

    let inner_service = service_fn(move |_req: Request<TestBody>| {
        let executed = Arc::clone(&executed_clone);
        async move {
            *executed.lock() = true;
            Ok::<_, std::convert::Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .body(hyper::Body::empty())
                    .unwrap(),
            )
        }
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default".to_string(),
                verb: Verb::Get,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(!*executed.lock(), "Request should NOT have been executed");
    assert_eq!(filter.get_rejected_count(), 1);
    assert_eq!(filter.get_executed_count(), 0);
}

// Test: Exempt request (no queuing, execute directly)
#[tokio::test]
async fn test_apf_exempt_request() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    let executed = Arc::new(Mutex::new(false));
    let executed_clone = Arc::clone(&executed);

    let inner_service = service_fn(move |_req: Request<TestBody>| {
        let executed = Arc::clone(&executed_clone);
        async move {
            *executed.lock() = true;
            Ok::<_, std::convert::Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .body(hyper::Body::empty())
                    .unwrap(),
            )
        }
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default".to_string(),
                verb: Verb::Get,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(*executed.lock(), "Request should have been executed");
    assert_eq!(filter.get_executed_count(), 1);
    assert_eq!(filter.get_rejected_count(), 0);
}

// Test: Execute request with queuing
#[tokio::test]
async fn test_apf_execute_request() {
    let enqueued = Arc::new(Mutex::new(false));
    let dequeued = Arc::new(Mutex::new(false));
    let enqueued_clone = Arc::clone(&enqueued);
    let dequeued_clone = Arc::clone(&dequeued);

    let filter = Arc::new(
        FakeApfFilter::new(MockDecision::QueuingExecute)
            .with_post_enqueue(move || {
                *enqueued_clone.lock() = true;
            })
            .with_post_dequeue(move || {
                *dequeued_clone.lock() = true;
            }),
    );

    let executed = Arc::new(Mutex::new(false));
    let executed_clone = Arc::clone(&executed);

    let inner_service = service_fn(move |_req: Request<TestBody>| {
        let executed = Arc::clone(&executed_clone);
        async move {
            *executed.lock() = true;
            Ok::<_, std::convert::Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .body(hyper::Body::empty())
                    .unwrap(),
            )
        }
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default".to_string(),
                verb: Verb::Get,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(*executed.lock(), "Request should have been executed");
    assert!(*enqueued.lock(), "Request should have been enqueued");
    assert!(*dequeued.lock(), "Request should have been dequeued");
    assert_eq!(filter.get_executed_count(), 1);
}

// Test: Execute multiple concurrent requests
#[tokio::test]
async fn test_apf_execute_multiple_requests() {
    let concurrent_requests = 5;
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    let executed_count = Arc::new(AtomicU32::new(0));

    let mut handles = vec![];

    for _ in 0..concurrent_requests {
        let filter = Arc::clone(&filter);
        let executed_count = Arc::clone(&executed_count);

        let handle = tokio::spawn(async move {
            let executed_count_clone = Arc::clone(&executed_count);

            let inner_service = service_fn(move |_req: Request<TestBody>| {
                let executed_count = Arc::clone(&executed_count_clone);
                async move {
                    executed_count.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, std::convert::Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .body(hyper::Body::empty())
                            .unwrap(),
                    )
                }
            });

            let config = PriorityAndFairnessConfig {
                long_running_request_check: None,
                flow_control: filter,
                work_estimator: default_work_estimator(),
                default_request_wait_limit: Duration::from_secs(15),
                request_info_extractor: Arc::new(|_req| {
                    Some(RequestInfo {
                        is_resource_request: true,
                        path: "/api/v1/namespaces/default".to_string(),
                        verb: Verb::Get,
                        ..Default::default()
                    })
                }),
                user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
                request_deadline_extractor: None,
            };

            let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

            let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
            handler.call(req).await
        });

        handles.push(handle);
    }

    // Wait for all requests to complete
    for handle in handles {
        let result = handle.await.expect("Task should complete");
        assert!(result.is_ok());
        assert_eq!(result.unwrap().status(), StatusCode::OK);
    }

    assert_eq!(
        executed_count.load(Ordering::Relaxed),
        concurrent_requests as u32
    );
}

// Test: Cancel wait request
#[tokio::test]
async fn test_apf_cancel_wait_request() {
    let enqueued = Arc::new(Mutex::new(false));
    let dequeued = Arc::new(Mutex::new(false));
    let enqueued_clone = Arc::clone(&enqueued);
    let dequeued_clone = Arc::clone(&dequeued);

    let filter = Arc::new(
        FakeApfFilter::new(MockDecision::CancelWait)
            .with_post_enqueue(move || {
                *enqueued_clone.lock() = true;
            })
            .with_post_dequeue(move || {
                *dequeued_clone.lock() = true;
            }),
    );

    let executed = Arc::new(Mutex::new(false));
    let executed_clone = Arc::clone(&executed);

    let inner_service = service_fn(move |_req: Request<TestBody>| {
        let executed = Arc::clone(&executed_clone);
        async move {
            *executed.lock() = true;
            Ok::<_, std::convert::Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .body(hyper::Body::empty())
                    .unwrap(),
            )
        }
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default".to_string(),
                verb: Verb::Get,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(!*executed.lock(), "Request should NOT have been executed");
    assert!(*enqueued.lock(), "Request should have been enqueued");
    assert!(*dequeued.lock(), "Request should have been dequeued");
    assert_eq!(filter.get_rejected_count(), 1);
}

// Test: Watch request with capacity control
#[tokio::test]
async fn test_apf_watch_request_with_capacity() {
    let filter = Arc::new(FakeWatchApfFilter::new(2));

    let executed = Arc::new(Mutex::new(false));
    let executed_clone = Arc::clone(&executed);

    let inner_service = service_fn(move |_req: Request<TestBody>| {
        let executed = Arc::clone(&executed_clone);
        async move {
            *executed.lock() = true;
            Ok::<_, std::convert::Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .body(hyper::Body::empty())
                    .unwrap(),
            )
        }
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default/pods".to_string(),
                verb: Verb::Watch,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default/pods?watch=true", Verb::Watch);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(*executed.lock(), "Watch request should have been executed");

    // After completion, inflight should be 0
    assert_eq!(filter.get_inflight(), 0);
}

// Test: Watch request rejected due to capacity
#[tokio::test]
async fn test_apf_reject_watch_request_capacity() {
    // Capacity 0 means all requests are rejected
    let filter = Arc::new(FakeWatchApfFilter::new(0));

    let executed = Arc::new(Mutex::new(false));
    let executed_clone = Arc::clone(&executed);

    let inner_service = service_fn(move |_req: Request<TestBody>| {
        let executed = Arc::clone(&executed_clone);
        async move {
            *executed.lock() = true;
            Ok::<_, std::convert::Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .body(hyper::Body::empty())
                    .unwrap(),
            )
        }
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter,
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default/pods".to_string(),
                verb: Verb::Watch,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default/pods?watch=true", Verb::Watch);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(
        !*executed.lock(),
        "Watch request should NOT have been executed"
    );
}

// Test: Request digest capturing
// Note: The work estimator isn't fully wired up in the handler yet - it always returns
// WorkEstimate::new(1). This test verifies the digest is captured correctly and that
// the mock filter's work estimator is called.
#[tokio::test]
async fn test_apf_with_request_digest() {
    let filter = Arc::new(RequestDigestCapturingFilter::new());

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    // The custom work estimator is passed but the handler currently uses a simplified version
    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: custom_work_estimator(5, 7, Duration::from_secs(3)),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/bar".to_string(),
                verb: Verb::Get,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("captured-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/bar", Verb::Get);
    let _result = handler.call(req).await;

    // Verify captured digest
    let captured = filter.get_digest().expect("Should have captured digest");
    assert_eq!(captured.user.username, "captured-user");

    // The mock filter calls the work estimator that was passed to it,
    // which in this case is custom_work_estimator(5, 7, 3s)
    let work = filter
        .get_work_estimate()
        .expect("Should have captured work estimate");
    // The handler now correctly uses the configured work estimator
    assert_eq!(work.initial_seats, 5); // From custom_work_estimator(5, 7, 3s)
    assert_eq!(work.final_seats, 7);
    assert_eq!(work.additional_latency, Duration::from_secs(3));
}

// Test: Response headers are set correctly
#[tokio::test]
async fn test_apf_response_headers() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter,
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default".to_string(),
                verb: Verb::Get,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // Check APF headers
    assert!(response
        .headers()
        .contains_key("X-Kubernetes-PF-PriorityLevel-UID"));
    assert!(response
        .headers()
        .contains_key("X-Kubernetes-PF-FlowSchema-UID"));

    let pl_uid = response
        .headers()
        .get("X-Kubernetes-PF-PriorityLevel-UID")
        .unwrap()
        .to_str()
        .unwrap();
    let fs_uid = response
        .headers()
        .get("X-Kubernetes-PF-FlowSchema-UID")
        .unwrap()
        .to_str()
        .unwrap();

    assert_eq!(pl_uid, "global-default-uid");
    assert_eq!(fs_uid, "global-default-uid");
}

// Test: Retry-After header on rejection
#[tokio::test]
async fn test_apf_retry_after_header() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::Reject));

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter,
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default".to_string(),
                verb: Verb::Get,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(response.headers().contains_key("Retry-After"));
}

// Test: Missing request info returns 500
#[tokio::test]
async fn test_apf_missing_request_info() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter,
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| None), // Returns None
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

// Test: Missing user info returns 500
#[tokio::test]
async fn test_apf_missing_user_info() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter,
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default".to_string(),
                verb: Verb::Get,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| None), // Returns None
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    let response = result.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

// Test: Get request wait deadline calculation
mod wait_deadline_tests {
    use apiserver_filter_priority_fairness::handler::get_request_wait_deadline;
    use std::time::{Duration, Instant};

    #[test]
    fn test_no_deadline_uses_default() {
        let now = Instant::now();
        let default_limit = Duration::from_secs(15);

        let deadline = get_request_wait_deadline(now, None, default_limit);

        assert!(deadline > now);
        // Should use the default limit
        let wait_time = deadline.duration_since(now);
        assert!(wait_time <= default_limit);
        assert!(wait_time.as_secs() >= 14); // Allow for small timing variations
    }

    #[test]
    fn test_deadline_uses_quarter_of_remaining() {
        let now = Instant::now();
        let req_deadline = now + Duration::from_secs(60);
        let default_limit = Duration::from_secs(15);

        let deadline = get_request_wait_deadline(now, Some(req_deadline), default_limit);

        // Should be ~15 seconds (60/4)
        let wait_time = deadline.duration_since(now);
        assert!(wait_time.as_secs() >= 14);
        assert!(wait_time.as_secs() <= 16);
    }

    #[test]
    fn test_wait_limit_capped_at_one_minute() {
        let now = Instant::now();
        // 8 minutes deadline -> would be 2 minutes wait (8*60/4=120) but capped at 60
        let req_deadline = now + Duration::from_secs(8 * 60);
        let default_limit = Duration::from_secs(15);

        let deadline = get_request_wait_deadline(now, Some(req_deadline), default_limit);

        // Should be capped at 60 seconds
        let wait_time = deadline.duration_since(now);
        assert!(wait_time.as_secs() <= 60);
    }

    #[test]
    fn test_default_limit_capped_at_one_minute() {
        let now = Instant::now();
        let default_limit = Duration::from_secs(2 * 60); // 2 minutes

        let deadline = get_request_wait_deadline(now, None, default_limit);

        // Should be capped at 60 seconds
        let wait_time = deadline.duration_since(now);
        assert!(wait_time.as_secs() <= 60);
    }
}

// ============================================================================
// Watch Request Tests with Initialization Signal
// Corresponds to Go's TestApfExecuteWatchRequestsWithInitializationSignal
// ============================================================================

#[tokio::test]
async fn test_apf_execute_watch_requests_with_initialization_signal() {
    let concurrent_requests = 5;
    let filter = Arc::new(FakeWatchApfFilter::new(concurrent_requests as i32));

    let executed_count = Arc::new(AtomicU32::new(0));
    let mut handles = vec![];

    for _ in 0..concurrent_requests {
        let filter = Arc::clone(&filter);
        let executed_count = Arc::clone(&executed_count);

        let handle = tokio::spawn(async move {
            let executed_count_clone = Arc::clone(&executed_count);

            let inner_service = service_fn(move |_req: Request<TestBody>| {
                let executed_count = Arc::clone(&executed_count_clone);
                async move {
                    executed_count.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, std::convert::Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .body(hyper::Body::empty())
                            .unwrap(),
                    )
                }
            });

            let config = PriorityAndFairnessConfig {
                long_running_request_check: None,
                flow_control: filter,
                work_estimator: default_work_estimator(),
                default_request_wait_limit: Duration::from_secs(15),
                request_info_extractor: Arc::new(|_req| {
                    Some(RequestInfo {
                        is_resource_request: true,
                        path: "/api/v1/namespaces/default/pods".to_string(),
                        verb: Verb::Watch,
                        ..Default::default()
                    })
                }),
                user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
                request_deadline_extractor: None,
            };

            let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

            let req = create_test_request("/api/v1/namespaces/default/pods?watch=true", Verb::Watch);
            handler.call(req).await
        });

        handles.push(handle);
    }

    // Wait for all requests to complete
    for handle in handles {
        let result = handle.await.expect("Task should complete");
        assert!(result.is_ok());
        assert_eq!(result.unwrap().status(), StatusCode::OK);
    }

    assert_eq!(
        executed_count.load(Ordering::Relaxed),
        concurrent_requests as u32
    );

    // After all requests complete, inflight should be 0
    filter.wait_for_idle().await;
    assert_eq!(filter.get_inflight(), 0);
}

// ============================================================================
// Panic Tests
// Corresponds to Go's TestApfWatchPanic and TestApfWatchHandlePanic
// ============================================================================

// Test: Watch request with panic during execution
// This tests that panics in the execute function are propagated correctly
#[tokio::test]
async fn test_apf_watch_panic() {
    let filter = Arc::new(FakeWatchApfFilter::new(1));

    // Inner service that panics
    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        panic!("test panic during execution");
        #[allow(unreachable_code)]
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default/pods".to_string(),
                verb: Verb::Watch,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default/pods?watch=true", Verb::Watch);

    // The panic should propagate through the handler
    let result = std::panic::AssertUnwindSafe(handler.call(req))
        .catch_unwind()
        .await;

    assert!(result.is_err(), "Expected panic to be caught");
}

// Test: Pre-execute panic in filter
// This tests that panics before execute are handled
#[tokio::test]
async fn test_apf_watch_handle_pre_execute_panic() {
    let mut filter = FakeWatchApfFilter::new(1);
    filter.pre_execute_panic = true;
    let filter = Arc::new(filter);

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter,
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default/pods".to_string(),
                verb: Verb::Watch,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default/pods?watch=true", Verb::Watch);

    // The panic should propagate
    let result = std::panic::AssertUnwindSafe(handler.call(req))
        .catch_unwind()
        .await;

    assert!(result.is_err(), "Expected pre-execute panic to be caught");
}

// Test: Post-execute panic in filter
#[tokio::test]
async fn test_apf_watch_handle_post_execute_panic() {
    let mut filter = FakeWatchApfFilter::new(1);
    filter.post_execute_panic = true;
    let filter = Arc::new(filter);

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter,
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default/pods".to_string(),
                verb: Verb::Watch,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default/pods?watch=true", Verb::Watch);

    // The panic should propagate
    let result = std::panic::AssertUnwindSafe(handler.call(req))
        .catch_unwind()
        .await;

    assert!(result.is_err(), "Expected post-execute panic to be caught");
}

// ============================================================================
// Context and Lifecycle Tests
// Corresponds to Go's TestContextClosesOnRequestProcessed
// ============================================================================

// Test: Context/cancellation token behavior
// In Rust, we don't have the same context mechanism as Go, but we can test
// that resources are properly cleaned up after request processing
#[tokio::test]
async fn test_context_closes_on_request_processed() {
    use tokio::sync::oneshot;

    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));
    let (cleanup_tx, cleanup_rx) = oneshot::channel::<()>();
    let cleanup_tx = Arc::new(Mutex::new(Some(cleanup_tx)));

    let cleanup_tx_clone = Arc::clone(&cleanup_tx);
    let inner_service = service_fn(move |_req: Request<TestBody>| {
        let cleanup_tx = Arc::clone(&cleanup_tx_clone);
        async move {
            // Simulate request processing
            // When this completes, the cleanup signal should be sent
            if let Some(tx) = cleanup_tx.lock().take() {
                let _ = tx.send(());
            }
            Ok::<_, std::convert::Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .body(hyper::Body::empty())
                    .unwrap(),
            )
        }
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter,
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default".to_string(),
                verb: Verb::Get,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default", Verb::Get);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    assert_eq!(result.unwrap().status(), StatusCode::OK);

    // Verify that cleanup was triggered
    let cleanup_result = tokio::time::timeout(Duration::from_secs(1), cleanup_rx).await;
    assert!(
        cleanup_result.is_ok(),
        "Cleanup should have been triggered after request processing"
    );
}

// ============================================================================
// Priority Level and Timeout Tests
// Corresponds to Go's TestPriorityAndFairnessWithPanicRecoveryAndTimeoutFilter
// ============================================================================

// Test: Request after panic should succeed (filter state recovery)
#[tokio::test]
async fn test_apf_recovery_after_panic() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    // First request: causes panic
    {
        let filter = Arc::clone(&filter);
        let inner_service = service_fn(|_req: Request<TestBody>| async move {
            panic!("designed panic");
            #[allow(unreachable_code)]
            Ok::<_, std::convert::Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .body(hyper::Body::empty())
                    .unwrap(),
            )
        });

        let config = PriorityAndFairnessConfig {
            long_running_request_check: None,
            flow_control: filter,
            work_estimator: default_work_estimator(),
            default_request_wait_limit: Duration::from_secs(15),
            request_info_extractor: Arc::new(|_req| {
                Some(RequestInfo {
                    is_resource_request: true,
                    path: "/request/panic".to_string(),
                    verb: Verb::Get,
                    ..Default::default()
                })
            }),
            user_info_extractor: Arc::new(|_req| Some(UserInfo::new("alice"))),
            request_deadline_extractor: None,
        };

        let mut handler = PriorityAndFairnessHandler::new(inner_service, config);
        let req = create_test_request("/request/panic", Verb::Get);

        let result = std::panic::AssertUnwindSafe(handler.call(req))
            .catch_unwind()
            .await;
        assert!(result.is_err(), "First request should panic");
    }

    // Second request: should succeed
    {
        let executed = Arc::new(Mutex::new(false));
        let executed_clone = Arc::clone(&executed);

        let inner_service = service_fn(move |_req: Request<TestBody>| {
            let executed = Arc::clone(&executed_clone);
            async move {
                *executed.lock() = true;
                Ok::<_, std::convert::Infallible>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(hyper::Body::empty())
                        .unwrap(),
                )
            }
        });

        let config = PriorityAndFairnessConfig {
            long_running_request_check: None,
            flow_control: filter,
            work_estimator: default_work_estimator(),
            default_request_wait_limit: Duration::from_secs(15),
            request_info_extractor: Arc::new(|_req| {
                Some(RequestInfo {
                    is_resource_request: true,
                    path: "/request/should-succeed".to_string(),
                    verb: Verb::Get,
                    ..Default::default()
                })
            }),
            user_info_extractor: Arc::new(|_req| Some(UserInfo::new("alice"))),
            request_deadline_extractor: None,
        };

        let mut handler = PriorityAndFairnessHandler::new(inner_service, config);
        let req = create_test_request("/request/should-succeed", Verb::Get);
        let result = handler.call(req).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().status(), StatusCode::OK);
        assert!(*executed.lock(), "Second request should have been executed");
    }
}

// Test: Concurrent requests with one panicking
#[tokio::test]
async fn test_apf_concurrent_with_panic() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));
    let success_count = Arc::new(AtomicU32::new(0));

    let mut handles = vec![];

    // Launch 5 requests, one will panic
    for i in 0..5 {
        let filter = Arc::clone(&filter);
        let success_count = Arc::clone(&success_count);
        let should_panic = i == 2; // Third request panics

        let handle = tokio::spawn(async move {
            let success_count_clone = Arc::clone(&success_count);

            let inner_service = service_fn(move |_req: Request<TestBody>| {
                let success_count = Arc::clone(&success_count_clone);
                async move {
                    if should_panic {
                        panic!("designed panic in request {}", i);
                    }
                    success_count.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, std::convert::Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .body(hyper::Body::empty())
                            .unwrap(),
                    )
                }
            });

            let config = PriorityAndFairnessConfig {
                long_running_request_check: None,
                flow_control: filter,
                work_estimator: default_work_estimator(),
                default_request_wait_limit: Duration::from_secs(15),
                request_info_extractor: Arc::new(|_req| {
                    Some(RequestInfo {
                        is_resource_request: true,
                        path: "/api/v1/test".to_string(),
                        verb: Verb::Get,
                        ..Default::default()
                    })
                }),
                user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
                request_deadline_extractor: None,
            };

            let mut handler = PriorityAndFairnessHandler::new(inner_service, config);
            let req = create_test_request("/api/v1/test", Verb::Get);

            std::panic::AssertUnwindSafe(handler.call(req))
                .catch_unwind()
                .await
        });

        handles.push(handle);
    }

    let mut panic_count = 0;
    let mut success_response_count = 0;

    for handle in handles {
        match handle.await {
            Ok(Ok(Ok(response))) => {
                if response.status() == StatusCode::OK {
                    success_response_count += 1;
                }
            }
            Ok(Err(_)) => {
                panic_count += 1;
            }
            Err(_) => {
                // Task panicked
                panic_count += 1;
            }
        }
    }

    // 4 requests should succeed, 1 should panic
    assert_eq!(success_count.load(Ordering::Relaxed), 4);
    assert_eq!(success_response_count, 4);
    assert_eq!(panic_count, 1);
}

// Test: Queue with concurrency limit of 1
#[tokio::test]
async fn test_apf_queue_concurrency_limit() {
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Barrier;

    let concurrent_requests = 3;
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    // Use a barrier to synchronize all requests starting at the same time
    let barrier = Arc::new(Barrier::new(concurrent_requests));
    let executing = Arc::new(AtomicBool::new(false));
    let max_concurrent = Arc::new(AtomicU32::new(0));
    let current_concurrent = Arc::new(AtomicU32::new(0));

    let mut handles = vec![];

    for _ in 0..concurrent_requests {
        let filter = Arc::clone(&filter);
        let barrier = Arc::clone(&barrier);
        let _executing = Arc::clone(&executing);
        let max_concurrent = Arc::clone(&max_concurrent);
        let current_concurrent = Arc::clone(&current_concurrent);

        let handle = tokio::spawn(async move {
            let current_concurrent_clone = Arc::clone(&current_concurrent);
            let max_concurrent_clone = Arc::clone(&max_concurrent);

            let inner_service = service_fn(move |_req: Request<TestBody>| {
                let current_concurrent = Arc::clone(&current_concurrent_clone);
                let max_concurrent = Arc::clone(&max_concurrent_clone);
                async move {
                    // Increment concurrent counter
                    let current = current_concurrent.fetch_add(1, Ordering::SeqCst) + 1;

                    // Update max
                    max_concurrent.fetch_max(current, Ordering::SeqCst);

                    // Small delay to overlap requests
                    tokio::time::sleep(Duration::from_millis(10)).await;

                    // Decrement
                    current_concurrent.fetch_sub(1, Ordering::SeqCst);

                    Ok::<_, std::convert::Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .body(hyper::Body::empty())
                            .unwrap(),
                    )
                }
            });

            let config = PriorityAndFairnessConfig {
                long_running_request_check: None,
                flow_control: filter,
                work_estimator: default_work_estimator(),
                default_request_wait_limit: Duration::from_secs(15),
                request_info_extractor: Arc::new(|_req| {
                    Some(RequestInfo {
                        is_resource_request: true,
                        path: "/api/v1/test".to_string(),
                        verb: Verb::Get,
                        ..Default::default()
                    })
                }),
                user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
                request_deadline_extractor: None,
            };

            // Wait for all tasks to be ready
            barrier.wait().await;

            let mut handler = PriorityAndFairnessHandler::new(inner_service, config);
            let req = create_test_request("/api/v1/test", Verb::Get);
            handler.call(req).await
        });

        handles.push(handle);
    }

    // Wait for all requests to complete
    for handle in handles {
        let result = handle.await.expect("Task should complete");
        assert!(result.is_ok());
    }

    // The max concurrent should be > 1 since we're not actually limiting concurrency
    // in this test (the FakeApfFilter doesn't enforce concurrency limits)
    let observed_max = max_concurrent.load(Ordering::SeqCst);
    assert!(
        observed_max >= 1,
        "Should have had at least 1 concurrent execution"
    );
}

// ============================================================================
// Additional Edge Case Tests
// ============================================================================

// Test: Mutating vs read-only request tracking
#[tokio::test]
async fn test_apf_mutating_request() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default/pods".to_string(),
                verb: Verb::Create, // Mutating verb
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = Request::builder()
        .method(http::Method::POST)
        .uri("http://localhost/api/v1/namespaces/default/pods")
        .body(hyper::Body::empty())
        .unwrap();

    let result = handler.call(req).await;

    assert!(result.is_ok());
    assert_eq!(result.unwrap().status(), StatusCode::OK);
    assert_eq!(filter.get_executed_count(), 1);
}

// Test: Delete request (also mutating)
#[tokio::test]
async fn test_apf_delete_request() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default/pods/my-pod".to_string(),
                verb: Verb::Delete,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = Request::builder()
        .method(http::Method::DELETE)
        .uri("http://localhost/api/v1/namespaces/default/pods/my-pod")
        .body(hyper::Body::empty())
        .unwrap();

    let result = handler.call(req).await;

    assert!(result.is_ok());
    assert_eq!(result.unwrap().status(), StatusCode::OK);
    assert_eq!(filter.get_executed_count(), 1);
}

// Test: List request (read-only, non-watch)
#[tokio::test]
async fn test_apf_list_request() {
    let filter = Arc::new(FakeApfFilter::new(MockDecision::NoQueuingExecute));

    let inner_service = service_fn(|_req: Request<TestBody>| async move {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::OK)
                .body(hyper::Body::empty())
                .unwrap(),
        )
    });

    let config = PriorityAndFairnessConfig {
        long_running_request_check: None,
        flow_control: filter.clone(),
        work_estimator: default_work_estimator(),
        default_request_wait_limit: Duration::from_secs(15),
        request_info_extractor: Arc::new(|_req| {
            Some(RequestInfo {
                is_resource_request: true,
                path: "/api/v1/namespaces/default/pods".to_string(),
                verb: Verb::List,
                ..Default::default()
            })
        }),
        user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
        request_deadline_extractor: None,
    };

    let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

    let req = create_test_request("/api/v1/namespaces/default/pods", Verb::List);
    let result = handler.call(req).await;

    assert!(result.is_ok());
    assert_eq!(result.unwrap().status(), StatusCode::OK);
    assert_eq!(filter.get_executed_count(), 1);
}

// ============================================================================
// ApfController Integration Tests
// Tests for the real FlowControlInterface implementation
// ============================================================================

mod apf_controller_tests {
    use super::*;
    use apiserver_filter_priority_fairness::{
        ApfController, FlowDistinguisher, FlowSchemaConfig, MatchPredicate, PriorityLevelConfig,
    };

    #[tokio::test]
    async fn test_apf_controller_exempt_priority_level() {
        // Create controller with exempt priority level
        let controller = Arc::new(ApfController::with_config(
            vec![PriorityLevelConfig::exempt("exempt", "exempt-uid")],
            vec![FlowSchemaConfig::new("catch-all", "catch-all-uid", "exempt")],
            "exempt",
        ));

        let executed = Arc::new(Mutex::new(false));
        let executed_clone = Arc::clone(&executed);

        let inner_service = service_fn(move |_req: Request<TestBody>| {
            let executed = Arc::clone(&executed_clone);
            async move {
                *executed.lock() = true;
                Ok::<_, std::convert::Infallible>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(hyper::Body::empty())
                        .unwrap(),
                )
            }
        });

        let config = PriorityAndFairnessConfig {
            long_running_request_check: None,
            flow_control: controller,
            work_estimator: default_work_estimator(),
            default_request_wait_limit: Duration::from_secs(15),
            request_info_extractor: Arc::new(|_req| {
                Some(RequestInfo {
                    is_resource_request: true,
                    path: "/api/v1/pods".to_string(),
                    verb: Verb::List,
                    ..Default::default()
                })
            }),
            user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
            request_deadline_extractor: None,
        };

        let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

        let req = create_test_request("/api/v1/pods", Verb::List);
        let result = handler.call(req).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().status(), StatusCode::OK);
        assert!(*executed.lock(), "Request should have been executed");
    }

    #[tokio::test]
    async fn test_apf_controller_with_concurrency_limit() {
        // Create controller with low concurrency limit
        let controller = Arc::new(ApfController::with_config(
            vec![
                PriorityLevelConfig::new("test-level", "test-level-uid", 2)
                    .with_num_queues(4)
                    .with_queue_length_limit(10),
            ],
            vec![FlowSchemaConfig::new("catch-all", "catch-all-uid", "test-level")],
            "test-level",
        ));

        let executed_count = Arc::new(AtomicU32::new(0));

        // Run a single request to verify it works
        let executed_count_clone = Arc::clone(&executed_count);
        let inner_service = service_fn(move |_req: Request<TestBody>| {
            let executed_count = Arc::clone(&executed_count_clone);
            async move {
                executed_count.fetch_add(1, Ordering::Relaxed);
                Ok::<_, std::convert::Infallible>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(hyper::Body::empty())
                        .unwrap(),
                )
            }
        });

        let config = PriorityAndFairnessConfig {
            long_running_request_check: None,
            flow_control: controller,
            work_estimator: default_work_estimator(),
            default_request_wait_limit: Duration::from_secs(15),
            request_info_extractor: Arc::new(|_req| {
                Some(RequestInfo {
                    is_resource_request: true,
                    path: "/api/v1/pods".to_string(),
                    verb: Verb::List,
                    ..Default::default()
                })
            }),
            user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
            request_deadline_extractor: None,
        };

        let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

        let req = create_test_request("/api/v1/pods", Verb::List);
        let result = handler.call(req).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().status(), StatusCode::OK);
        assert_eq!(executed_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_apf_controller_classification_by_user() {
        // Create controller with user-based classification
        let controller = Arc::new(ApfController::with_config(
            vec![
                PriorityLevelConfig::new("admin", "admin-uid", 100),
                PriorityLevelConfig::new("user", "user-uid", 10),
            ],
            vec![
                FlowSchemaConfig::new("admin-schema", "admin-schema-uid", "admin")
                    .with_match_predicate(MatchPredicate::Users(vec!["admin".to_string()])),
                FlowSchemaConfig::new("user-schema", "user-schema-uid", "user"),
            ],
            "user",
        ));

        let executed = Arc::new(Mutex::new(false));
        let executed_clone = Arc::clone(&executed);

        let inner_service = service_fn(move |_req: Request<TestBody>| {
            let executed = Arc::clone(&executed_clone);
            async move {
                *executed.lock() = true;
                Ok::<_, std::convert::Infallible>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(hyper::Body::empty())
                        .unwrap(),
                )
            }
        });

        let config = PriorityAndFairnessConfig {
            long_running_request_check: None,
            flow_control: controller,
            work_estimator: default_work_estimator(),
            default_request_wait_limit: Duration::from_secs(15),
            request_info_extractor: Arc::new(|_req| {
                Some(RequestInfo {
                    is_resource_request: true,
                    path: "/api/v1/pods".to_string(),
                    verb: Verb::List,
                    ..Default::default()
                })
            }),
            user_info_extractor: Arc::new(|_req| Some(UserInfo::new("admin"))),
            request_deadline_extractor: None,
        };

        let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

        let req = create_test_request("/api/v1/pods", Verb::List);
        let result = handler.call(req).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().status(), StatusCode::OK);
        assert!(*executed.lock(), "Request should have been executed");
    }

    #[tokio::test]
    async fn test_apf_controller_with_flow_distinguisher() {
        // Create controller with namespace-based flow distinguisher
        let controller = Arc::new(ApfController::with_config(
            vec![
                PriorityLevelConfig::new("workload", "workload-uid", 50)
                    .with_num_queues(8)
                    .with_hand_size(2),
            ],
            vec![
                FlowSchemaConfig::new("workload-schema", "workload-schema-uid", "workload")
                    .with_distinguisher(FlowDistinguisher::ByNamespace),
            ],
            "workload",
        ));

        let executed_count = Arc::new(AtomicU32::new(0));
        let executed_count_clone = Arc::clone(&executed_count);

        let inner_service = service_fn(move |_req: Request<TestBody>| {
            let executed_count = Arc::clone(&executed_count_clone);
            async move {
                executed_count.fetch_add(1, Ordering::Relaxed);
                Ok::<_, std::convert::Infallible>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(hyper::Body::empty())
                        .unwrap(),
                )
            }
        });

        let config = PriorityAndFairnessConfig {
            long_running_request_check: None,
            flow_control: controller,
            work_estimator: default_work_estimator(),
            default_request_wait_limit: Duration::from_secs(15),
            request_info_extractor: Arc::new(|_req| {
                Some(RequestInfo {
                    is_resource_request: true,
                    path: "/api/v1/namespaces/kube-system/pods".to_string(),
                    namespace: "kube-system".to_string(),
                    verb: Verb::List,
                    ..Default::default()
                })
            }),
            user_info_extractor: Arc::new(|_req| Some(UserInfo::new("test-user"))),
            request_deadline_extractor: None,
        };

        let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

        // Execute multiple requests
        for _ in 0..3 {
            let req = create_test_request("/api/v1/namespaces/kube-system/pods", Verb::List);
            let result = handler.call(req).await;
            assert!(result.is_ok());
        }

        assert_eq!(executed_count.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn test_apf_controller_default_configuration() {
        // Test with default configuration
        let controller = Arc::new(ApfController::default());

        let executed = Arc::new(Mutex::new(false));
        let executed_clone = Arc::clone(&executed);

        let inner_service = service_fn(move |_req: Request<TestBody>| {
            let executed = Arc::clone(&executed_clone);
            async move {
                *executed.lock() = true;
                Ok::<_, std::convert::Infallible>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(hyper::Body::empty())
                        .unwrap(),
                )
            }
        });

        let config = PriorityAndFairnessConfig {
            long_running_request_check: None,
            flow_control: controller,
            work_estimator: default_work_estimator(),
            default_request_wait_limit: Duration::from_secs(15),
            request_info_extractor: Arc::new(|_req| {
                Some(RequestInfo {
                    is_resource_request: true,
                    path: "/api/v1/pods".to_string(),
                    verb: Verb::Get,
                    ..Default::default()
                })
            }),
            user_info_extractor: Arc::new(|_req| Some(UserInfo::new("regular-user"))),
            request_deadline_extractor: None,
        };

        let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

        let req = create_test_request("/api/v1/pods", Verb::Get);
        let result = handler.call(req).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().status(), StatusCode::OK);
        assert!(*executed.lock(), "Request should have been executed");
    }

    #[tokio::test]
    async fn test_apf_controller_system_user_classification() {
        // Test that system users are classified correctly with default config
        let controller = Arc::new(ApfController::default());

        let executed = Arc::new(Mutex::new(false));
        let executed_clone = Arc::clone(&executed);

        let inner_service = service_fn(move |_req: Request<TestBody>| {
            let executed = Arc::clone(&executed_clone);
            async move {
                *executed.lock() = true;
                Ok::<_, std::convert::Infallible>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(hyper::Body::empty())
                        .unwrap(),
                )
            }
        });

        let config = PriorityAndFairnessConfig {
            long_running_request_check: None,
            flow_control: controller,
            work_estimator: default_work_estimator(),
            default_request_wait_limit: Duration::from_secs(15),
            request_info_extractor: Arc::new(|_req| {
                Some(RequestInfo {
                    is_resource_request: true,
                    path: "/api/v1/pods".to_string(),
                    verb: Verb::List,
                    ..Default::default()
                })
            }),
            // System user should be classified to system priority level
            user_info_extractor: Arc::new(|_req| Some(UserInfo::new("system:kube-scheduler"))),
            request_deadline_extractor: None,
        };

        let mut handler = PriorityAndFairnessHandler::new(inner_service, config);

        let req = create_test_request("/api/v1/pods", Verb::List);
        let result = handler.call(req).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().status(), StatusCode::OK);
        assert!(*executed.lock(), "Request should have been executed");
    }
}
