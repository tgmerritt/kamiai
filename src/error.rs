use std::error::Error as _;
use std::io;

use crate::client::Usage;
use crate::policy::FallbackQuote;
use thiserror::Error;

/// Why an endpoint could not be talked to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum NetworkKind {
    /// Nothing listens at the address.
    Refused,
    /// No connection, or no whole answer, in the time allowed.
    TimedOut,
    /// The name of the host does not resolve. Known for the client of an `Engine` and of
    /// `client::build_http_client`; another client gives `Other`.
    Dns,
    /// Anything else: a broken connection, a failed TLS handshake, an answer that is not JSON.
    Other,
}

/// Marks a failed name lookup by its type, as the system has no error kind of its own for it.
#[derive(Debug, Error)]
#[error("{0}")]
pub(crate) struct NotResolved(pub(crate) io::Error);

/// Errors returned by `kamiai`.
#[derive(Debug, Error)]
pub enum Error {
    #[error("no endpoint is configured or reachable for this request")]
    NoEndpoint,

    #[error("no free endpoint can serve this request")]
    NoFreeEndpoint,

    #[error("fallback requires user consent before calling paid endpoint {0}")]
    ConsentRequired(FallbackQuote),

    #[error("estimated cost ({estimated_microdollars} microdollars) exceeds remaining budget ({remaining_microdollars} microdollars)")]
    BudgetExceeded {
        estimated_microdollars: u64,
        remaining_microdollars: u64,
    },

    /// A budget cannot be kept for a model whose price is not known, so it was not called.
    #[error("the price of model {model} on endpoint {endpoint} is unknown, so it cannot be used within a budget")]
    PriceUnknown { endpoint: String, model: String },

    #[error("request cancelled by caller")]
    Cancelled,

    #[error("unauthorized for endpoint {endpoint}: {message}")]
    Unauthorized { endpoint: String, message: String },

    #[error("rate limited by endpoint {endpoint}: {message}")]
    RateLimited {
        endpoint: String,
        message: String,
        retry_after_ms: Option<u64>,
    },

    #[error("context too large for endpoint {endpoint} model {model}: {message}")]
    ContextTooLarge {
        endpoint: String,
        model: String,
        message: String,
        max_window: Option<u64>,
    },

    /// `message` holds the words of the server.
    #[error("model {model} not found on endpoint {endpoint}: {message}")]
    ModelNotFound {
        endpoint: String,
        model: String,
        message: String,
    },

    /// `message` holds every cause that is known, and never the path or query of the address or a key.
    #[error("network error talking to {endpoint}: {message}")]
    Network {
        endpoint: String,
        message: String,
        kind: NetworkKind,
    },

    /// The model ended before its answer was whole. `reason` is the provider's own word
    /// (`refusal`, `max_tokens`, `length`, ...), `failed` for an error inside a stream, or
    /// `unfinished` when a stream closed or broke off too soon. `message` holds the error object, if any.
    /// `usage` holds the tokens the service had counted by then, and zeros where it counted none.
    #[error("model on {endpoint} stopped early ({reason}): {message}")]
    Stopped {
        endpoint: String,
        reason: String,
        message: String,
        usage: Usage,
    },

    #[error("invalid model output: {0}")]
    InvalidOutput(String),

    #[error("provider {endpoint} returned status {status}: {message}")]
    Provider {
        endpoint: String,
        status: u16,
        message: String,
    },

    /// Holds the scheme, host and port of the address, and never its path, query or user.
    #[error("refusing to send credential over insecure URL: {0}")]
    UnsafeKeyUrl(String),

    /// A credential backend (such as Postgres, MySQL, Redis, or a keychain) returned an error.
    /// Never includes secret values.
    #[error("secret lookup failed for {service}: {message}")]
    SecretStore { service: String, message: String },
}

impl Error {
    /// An error of the HTTP client. The kind is read from the types of the error and its causes,
    /// never from their words. `during` goes ahead of the message.
    pub(crate) fn network(endpoint: &str, during: &str, error: reqwest::Error) -> Self {
        let error = error.without_url();
        let mut kind = if error.is_timeout() {
            NetworkKind::TimedOut
        } else {
            NetworkKind::Other
        };
        let mut message = format!("{during}{error}");
        let mut next = error.source();
        while let Some(cause) = next {
            if kind == NetworkKind::Other {
                let io_kind = cause.downcast_ref::<io::Error>().map(io::Error::kind);
                if cause.is::<NotResolved>() {
                    kind = NetworkKind::Dns;
                } else if error.is_connect() && io_kind == Some(io::ErrorKind::ConnectionRefused) {
                    kind = NetworkKind::Refused;
                }
            }
            let words = cause.to_string();
            if !message.contains(&words) {
                message = format!("{message}: {words}");
            }
            next = cause.source();
        }
        Self::Network {
            endpoint: endpoint.to_string(),
            message,
            kind,
        }
    }

    /// True when the error should trip an endpoint/model circuit breaker.
    pub fn trips_breaker(&self) -> bool {
        matches!(
            self,
            Self::Network { .. }
                | Self::RateLimited { .. }
                | Self::Unauthorized { .. }
                | Self::Provider {
                    status: 500..=599 | 408 | 429,
                    ..
                }
        )
    }

    /// True when the error is specific to a single prompt size rather than endpoint health.
    pub fn is_size_refusal(&self) -> bool {
        matches!(self, Self::ContextTooLarge { .. })
    }
}
