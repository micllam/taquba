use std::str::FromStr;
use std::time::Duration;

use taquba::{JobRecord, LeaseHandle, PermanentFailure, Worker, WorkerError};
use tracing::debug;

use crate::{Error, HEADER_METHOD, HEADER_TIMEOUT_MS, HEADER_URL, HTTP_HEADER_PREFIX};

/// Upper bound on a delivery when neither the job's [`HEADER_TIMEOUT_MS`]
/// header nor [`WebhookWorker::with_default_timeout`] sets one.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// HTTP-based webhook delivery worker. Implements [`taquba::Worker`] so it
/// drops straight into [`taquba::run_worker`] /
/// [`taquba::run_worker_concurrent`].
///
/// Build with [`Self::new`] (or [`Self::with_client`] to share a pre-configured
/// [`reqwest::Client`]) and chain the optional builder methods.
///
/// Every delivery is bounded: the request timeout is the job's
/// [`HEADER_TIMEOUT_MS`] header when present, otherwise the worker's default
/// ([`DEFAULT_TIMEOUT`] unless overridden with [`Self::with_default_timeout`]).
/// The timeout is applied per request and takes precedence over a timeout
/// configured on the [`reqwest::Client`]. Before sending, the worker extends
/// the job's lease to cover the timeout, so a slow receiver does not cause the
/// job to be re-queued mid-delivery.
///
/// A 2xx response acknowledges the job. A 4xx response other than 408 and 429,
/// or an invalid configuration header, dead-letters the job at once. Every
/// other response, a transport error and a timeout fail the attempt, and the
/// queue retries the job with backoff up to its attempt limit.
///
/// By default each request has the header `Webhook-Id` with the
/// [`taquba::JobRecord::id`] of the job. Delivery is at least once, so a
/// receiver must deduplicate on that header.
///
/// The worker sends the job's header entries with the [`HTTP_HEADER_PREFIX`] as
/// HTTP headers. It ignores the entries without a reserved key, which an
/// application can use for its own metadata.
pub struct WebhookWorker {
    client: reqwest::Client,
    delivery_id_header: Option<String>,
    default_timeout: Duration,
}

impl WebhookWorker {
    /// Build a worker with a default [`reqwest::Client`].
    pub fn new() -> Self {
        Self::with_client(reqwest::Client::new())
    }

    /// Build a worker that uses the given [`reqwest::Client`].
    pub fn with_client(client: reqwest::Client) -> Self {
        Self {
            client,
            delivery_id_header: Some("Webhook-Id".to_string()),
            default_timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Override the request timeout applied to jobs that declare no
    /// [`HEADER_TIMEOUT_MS`] header. Defaults to [`DEFAULT_TIMEOUT`].
    #[must_use]
    pub fn with_default_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = timeout;
        self
    }

    /// Override the name of the header that contains [`taquba::JobRecord::id`]
    /// for receiver-side idempotency. Defaults to `Webhook-Id`.
    #[must_use]
    pub fn with_delivery_id_header(mut self, name: impl Into<String>) -> Self {
        self.delivery_id_header = Some(name.into());
        self
    }

    /// Disable the delivery-ID header. Without it, a receiver must deduplicate
    /// retries through its own idempotency mechanism.
    #[must_use]
    pub fn without_delivery_id_header(mut self) -> Self {
        self.delivery_id_header = None;
        self
    }
}

impl Default for WebhookWorker {
    fn default() -> Self {
        Self::new()
    }
}

impl Worker for WebhookWorker {
    async fn process(
        &self,
        job: &JobRecord,
        payload: &[u8],
        lease: &LeaseHandle,
    ) -> std::result::Result<(), WorkerError> {
        match deliver(self, job, payload, lease).await {
            Ok(()) => Ok(()),
            Err(e) if e.is_permanent() => Err(PermanentFailure::new(e.to_string()).into()),
            Err(e) => Err(e.into()),
        }
    }
}

/// The request timeout for a delivery: the job's [`HEADER_TIMEOUT_MS`] header,
/// or `default` when the header is absent.
fn effective_timeout(
    headers: &std::collections::HashMap<String, String>,
    default: Duration,
) -> Result<Duration, Error> {
    match headers.get(HEADER_TIMEOUT_MS) {
        Some(s) => Ok(Duration::from_millis(
            s.parse::<u64>()
                .map_err(|_| Error::InvalidTimeout(s.clone()))?,
        )),
        None => Ok(default),
    }
}

async fn deliver(
    worker: &WebhookWorker,
    job: &JobRecord,
    payload: &[u8],
    lease: &LeaseHandle,
) -> Result<(), Error> {
    let url = job
        .headers
        .get(HEADER_URL)
        .filter(|s| !s.is_empty())
        .ok_or(Error::MissingUrl)?
        .clone();

    let method_str = job
        .headers
        .get(HEADER_METHOD)
        .map(String::as_str)
        .unwrap_or("POST");
    let method = reqwest::Method::from_str(method_str)
        .map_err(|_| Error::InvalidMethod(method_str.to_string()))?;

    let timeout = effective_timeout(&job.headers, worker.default_timeout)?;

    let mut req = worker.client.request(method, &url);

    // Pass through `http.<name>` entries as outgoing HTTP headers.
    for (key, value) in &job.headers {
        if let Some(name) = key.strip_prefix(HTTP_HEADER_PREFIX) {
            req = req.header(name, value);
        }
    }

    // Receiver-side idempotency: tag the request with the job ID.
    if let Some(name) = &worker.delivery_id_header {
        req = req.header(name, job.id.as_str());
    }

    req = req.timeout(timeout);

    // One extension covers the bounded send, which does not signal progress for
    // a renewal.
    lease
        .ensure_at_least(timeout)
        .map_err(|e| Error::Delivery(format!("lease extension failed: {e}")))?;

    let response = req
        .body(payload.to_vec())
        .send()
        .await
        .map_err(|e| Error::Delivery(format!("transport error: {e}")))?;

    let status = response.status();
    if status.is_success() {
        debug!(job_id = %job.id, %status, "webhook delivered");
        return Ok(());
    }

    // Capture a short body preview to help with debugging without bloating
    // logs.
    let body_preview = response
        .text()
        .await
        .ok()
        .map(|s| s.chars().take(200).collect::<String>())
        .unwrap_or_default();
    let message = format!("HTTP {status}: {body_preview}");

    // A 4xx client error is permanent, except 408 Request Timeout and 429 Too
    // Many Requests, which HTTP semantics define as retryable.
    if status.is_client_error()
        && status != reqwest::StatusCode::REQUEST_TIMEOUT
        && status != reqwest::StatusCode::TOO_MANY_REQUESTS
    {
        Err(Error::PermanentDelivery(message))
    } else {
        Err(Error::Delivery(message))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use axum::{Router, extract::Path, http::StatusCode, routing::post};
    use taquba::{Queue, object_store::memory::InMemory};
    use tokio::net::TcpListener;

    use super::*;
    use crate::{WebhookRequest, enqueue_webhook};

    #[test]
    fn effective_timeout_is_the_header_or_the_default() {
        let mut headers = HashMap::new();
        assert_eq!(
            effective_timeout(&headers, DEFAULT_TIMEOUT).unwrap(),
            DEFAULT_TIMEOUT
        );

        headers.insert(HEADER_TIMEOUT_MS.to_string(), "15000".to_string());
        assert_eq!(
            effective_timeout(&headers, DEFAULT_TIMEOUT).unwrap(),
            Duration::from_millis(15_000)
        );

        headers.insert(HEADER_TIMEOUT_MS.to_string(), "soon".to_string());
        assert!(matches!(
            effective_timeout(&headers, DEFAULT_TIMEOUT),
            Err(Error::InvalidTimeout(_))
        ));
    }

    #[test]
    fn a_timeout_of_the_maximum_duration_saturates() {
        let request = crate::webhook_enqueue_request(
            "webhooks",
            WebhookRequest::new("https://example.com").timeout(Duration::MAX),
            Vec::new(),
        );
        assert_eq!(
            effective_timeout(&request.options.headers, DEFAULT_TIMEOUT).unwrap(),
            Duration::from_millis(u64::MAX)
        );
    }

    #[tokio::test]
    async fn deliver_classifies_the_response_status() {
        // The receiver returns the status in the request path.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route(
            "/{status}",
            post(|Path(status): Path<u16>| async move { StatusCode::from_u16(status).unwrap() }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await });

        let queue = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        let worker = WebhookWorker::new();
        for (status, expected) in [
            (200, "delivered"),
            (404, "permanent"),
            (408, "retryable"),
            (429, "retryable"),
            (500, "retryable"),
        ] {
            let request = WebhookRequest::new(format!("http://{addr}/{status}"));
            enqueue_webhook(&queue, "webhooks", request, Vec::new())
                .await
                .unwrap();
            let claim = queue.claim_next("webhooks").await.unwrap().unwrap();
            let lease = queue.lease_handle(&claim);
            let outcome = match deliver(&worker, &claim, &[], &lease).await {
                Ok(()) => "delivered",
                Err(Error::PermanentDelivery(_)) => "permanent",
                Err(Error::Delivery(_)) => "retryable",
                Err(e) => panic!("status {status}: unexpected error {e}"),
            };
            assert_eq!(outcome, expected, "status {status}");
        }
    }
}
