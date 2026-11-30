//! HTTP webhook delivery on a [Taquba] queue. [`enqueue_webhook`] enqueues a
//! [`WebhookRequest`] as a job, and a [`WebhookWorker`] sends it to the
//! receiver. The
//! [README](https://github.com/micllam/taquba/tree/master/taquba-webhooks)
//! states which workloads the crate suits.
//!
//! # Quick start
//!
//! ```no_run
//! use std::sync::Arc;
//! use std::time::Duration;
//! use taquba::{Queue, object_store::memory::InMemory, run_worker};
//! use taquba_webhooks::{WebhookRequest, WebhookWorker, enqueue_webhook};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let queue = Arc::new(Queue::open(Arc::new(InMemory::new()), "demo").await?);
//!
//! // Worker: deliver each request.
//! let worker_queue = queue.clone();
//! tokio::spawn(async move {
//!     let worker = WebhookWorker::new();
//!     run_worker(
//!         &worker_queue,
//!         "webhooks",
//!         &worker,
//!         Duration::from_millis(100),
//!         std::future::pending::<()>(),
//!     )
//!     .await
//! });
//!
//! // Producer: enqueue a delivery.
//! let request = WebhookRequest::new("https://example.com/hook")
//!     .header("Content-Type", "application/json")
//!     .timeout(Duration::from_secs(10));
//! enqueue_webhook(&queue, "webhooks", request, br#"{"event":"ping"}"#.to_vec()).await?;
//! # Ok(()) }
//! ```
//!
//! # Job headers
//!
//! The configuration of a delivery is stored in [`taquba::JobRecord::headers`],
//! under reserved keys. A producer that enqueues a delivery without this
//! crate's API must write them:
//!
//! | Key | Required | Meaning |
//! |---|---|---|
//! | [`HEADER_URL`] (`webhook.url`) | yes | Target URL |
//! | [`HEADER_METHOD`] (`webhook.method`) | no | HTTP method (default `POST`) |
//! | [`HEADER_TIMEOUT_MS`] (`webhook.timeout_ms`) | no | Request timeout in milliseconds (default: the worker's) |
//! | [`HTTP_HEADER_PREFIX`]`<name>` (`http.<name>`) | no | HTTP header to send |
//!
//! # API map
//!
//! - **Producer.** A [`WebhookRequest`] describes a delivery, and
//!   [`enqueue_webhook`] enqueues it. [`webhook_enqueue_request`] builds the
//!   enqueue for [`taquba::SettlementEffects::enqueues`], so the delivery
//!   commits with a settlement.
//! - **Worker.** [`WebhookWorker`] implements [`taquba::Worker`] for
//!   [`taquba::run_worker`]. It maps each response to an acknowledgement, a
//!   retry or a dead letter.
//! - **Errors.** [`Error::is_permanent`] states whether the worker dead-letters
//!   a job on an error.
//!
//! [Taquba]: https://docs.rs/taquba

#![warn(missing_docs)]

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

use std::collections::HashMap;
use std::time::Duration;

use taquba::{EnqueueOptions, EnqueueRequest, Queue};

/// Errors returned by the producer and worker.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The job's headers do not include [`HEADER_URL`], or the value is empty.
    /// Permanent: a misconfigured job will not become valid on retry.
    #[error("missing webhook URL (header `{HEADER_URL}`)")]
    MissingUrl,
    /// The [`HEADER_METHOD`] value is not a recognizable HTTP method.
    /// Permanent: the header value does not change across retries.
    #[error("invalid HTTP method `{0}`")]
    InvalidMethod(String),
    /// The [`HEADER_TIMEOUT_MS`] value is not a non-negative integer.
    /// Permanent: the header value does not change across retries.
    #[error("invalid `{HEADER_TIMEOUT_MS}` `{0}`: not a non-negative integer")]
    InvalidTimeout(String),
    /// HTTP delivery failed transiently (network, TLS, timeout, 5xx, 408, 429).
    /// Retried per the queue's backoff policy.
    #[error("delivery failed: {0}")]
    Delivery(String),
    /// HTTP delivery failed with a permanent client error (4xx other than
    /// 408 Request Timeout and 429 Too Many Requests). Dead-lettered
    /// immediately by the worker via [`taquba::PermanentFailure`].
    #[error("permanent delivery failure: {0}")]
    PermanentDelivery(String),
    /// Underlying error from a Taquba queue operation.
    #[error(transparent)]
    Queue(#[from] taquba::Error),
}

impl Error {
    /// True if the worker dead-letters the job on this error, without a retry.
    /// Permanent errors include configuration mistakes, HTTP client errors and
    /// permanent variants of the underlying Taquba queue error.
    ///
    /// [`Self::Queue`] delegates to [`taquba::Error::is_permanent`].
    pub fn is_permanent(&self) -> bool {
        match self {
            Self::MissingUrl
            | Self::InvalidMethod(_)
            | Self::InvalidTimeout(_)
            | Self::PermanentDelivery(_) => true,
            Self::Delivery(_) => false,
            Self::Queue(e) => e.is_permanent(),
        }
    }
}

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// [`taquba::JobRecord::headers`] key for the target URL. Required.
pub const HEADER_URL: &str = "webhook.url";
/// [`taquba::JobRecord::headers`] key for the HTTP method. Optional, defaults
/// to `POST`.
pub const HEADER_METHOD: &str = "webhook.method";
/// [`taquba::JobRecord::headers`] key for the per-request timeout, in
/// milliseconds. Optional.
pub const HEADER_TIMEOUT_MS: &str = "webhook.timeout_ms";
/// Prefix of a [`taquba::JobRecord::headers`] entry that the worker sends as an
/// outgoing HTTP request header. The entry `http.Content-Type` becomes the
/// header `Content-Type`.
pub const HTTP_HEADER_PREFIX: &str = "http.";

/// A single webhook delivery to enqueue. Build with [`Self::new`] and the
/// chainable setters, then pass to [`enqueue_webhook`].
#[derive(Debug, Clone)]
pub struct WebhookRequest {
    /// Target URL (required).
    pub url: String,
    /// HTTP method. Defaults to `POST`.
    pub method: String,
    /// Outgoing HTTP headers (sent on the wire to the target URL).
    pub headers: HashMap<String, String>,
    /// Optional per-request timeout. `None` leaves the default timeout of the
    /// [`WebhookWorker`].
    pub timeout: Option<Duration>,
}

impl WebhookRequest {
    /// Build a new POST request to `url`, without headers or a timeout.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            method: "POST".to_string(),
            headers: HashMap::new(),
            timeout: None,
        }
    }

    /// Override the HTTP method, such as `"PUT"` or `"PATCH"`.
    #[must_use]
    pub fn method(mut self, method: impl Into<String>) -> Self {
        self.method = method.into();
        self
    }

    /// Add an HTTP header to send on the outgoing request.
    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// Set a per-request timeout. Without it, the default timeout of the
    /// [`WebhookWorker`] applies. The timeout saturates at `u64::MAX`
    /// milliseconds.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

/// Build the [`taquba::EnqueueRequest`] for a webhook delivery without
/// performing the enqueue, for staging into a settlement transaction via
/// [`taquba::SettlementEffects::enqueues`]. [`enqueue_webhook`] is the
/// standalone form.
///
/// `body` becomes the HTTP request body, and `request` is encoded into the
/// job's [`taquba::JobRecord::headers`] with the reserved keys that the crate
/// root documents.
pub fn webhook_enqueue_request(
    target_queue: &str,
    request: WebhookRequest,
    body: Vec<u8>,
) -> EnqueueRequest {
    let WebhookRequest {
        url,
        method,
        headers,
        timeout,
    } = request;

    let mut job_headers = HashMap::new();
    job_headers.insert(HEADER_URL.to_string(), url);
    job_headers.insert(HEADER_METHOD.to_string(), method);
    if let Some(t) = timeout {
        let ms = u64::try_from(t.as_millis()).unwrap_or(u64::MAX);
        job_headers.insert(HEADER_TIMEOUT_MS.to_string(), ms.to_string());
    }
    for (name, value) in headers {
        job_headers.insert(format!("{HTTP_HEADER_PREFIX}{name}"), value);
    }

    EnqueueRequest {
        queue: target_queue.to_string(),
        payload: body,
        options: EnqueueOptions::default().headers(job_headers),
    }
}

/// Enqueue a webhook delivery onto Taquba's `target_queue`. The returned string
/// is the [`taquba::JobRecord::id`] of the new job.
///
/// `body` becomes the HTTP request body, and `request` is encoded into the
/// job's [`taquba::JobRecord::headers`] with the reserved keys that the crate
/// root documents.
///
/// The enqueue does not have a dedup key, and a call that is dropped before it
/// returns can still enqueue the delivery. A caller that retries after a
/// timeout must build the enqueue with [`webhook_enqueue_request`], set
/// [`taquba::EnqueueOptions::dedup_key`] on its options and pass it to
/// [`taquba::Queue::enqueue_with`].
pub async fn enqueue_webhook(
    queue: &Queue,
    target_queue: &str,
    request: WebhookRequest,
    body: Vec<u8>,
) -> Result<String> {
    let req = webhook_enqueue_request(target_queue, request, body);
    Ok(queue
        .enqueue_with(&req.queue, req.payload, req.options)
        .await?)
}

mod worker;
pub use worker::{DEFAULT_TIMEOUT, WebhookWorker};

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use taquba::object_store::memory::InMemory;

    #[tokio::test]
    async fn enqueue_packs_request_into_headers() {
        let q = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        let request = WebhookRequest::new("https://example.com/hook")
            .method("PUT")
            .header("Content-Type", "application/json")
            .header("Custom-Header", "value")
            .timeout(Duration::from_secs(15));

        let id = enqueue_webhook(&q, "webhooks", request, b"body".to_vec())
            .await
            .unwrap();
        let job = q.view().get_job(&id).await.unwrap().expect("job exists");

        assert_eq!(job.queue, "webhooks");
        assert_eq!(job.payload.inline(), Some(&b"body"[..]));
        assert_eq!(
            job.headers.get(HEADER_URL).unwrap(),
            "https://example.com/hook"
        );
        assert_eq!(job.headers.get(HEADER_METHOD).unwrap(), "PUT");
        assert_eq!(job.headers.get(HEADER_TIMEOUT_MS).unwrap(), "15000");
        assert_eq!(
            job.headers.get("http.Content-Type").unwrap(),
            "application/json"
        );
        assert_eq!(job.headers.get("http.Custom-Header").unwrap(), "value");
    }

    #[tokio::test]
    async fn enqueue_defaults_to_post_with_no_timeout() {
        let q = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        let request = WebhookRequest::new("https://example.com");

        let id = enqueue_webhook(&q, "webhooks", request, b"".to_vec())
            .await
            .unwrap();
        let job = q.view().get_job(&id).await.unwrap().unwrap();

        assert_eq!(job.headers.get(HEADER_METHOD).unwrap(), "POST");
        assert!(!job.headers.contains_key(HEADER_TIMEOUT_MS));
    }

    #[test]
    fn is_permanent_classifies_each_arm() {
        assert!(Error::MissingUrl.is_permanent());
        assert!(Error::InvalidMethod("nope".into()).is_permanent());
        assert!(Error::InvalidTimeout("nope".into()).is_permanent());
        assert!(Error::PermanentDelivery("403".into()).is_permanent());
        assert!(!Error::Delivery("connection reset".into()).is_permanent());
        // Queue(_) delegates to taquba::Error.
        assert!(Error::Queue(taquba::Error::JobNotFound("j".into())).is_permanent());
        assert!(Error::Queue(taquba::Error::InvalidState).is_permanent());
    }
}
