//! When and how long to wait before retrying a failed download.

use crate::lock::AlreadyRunning;
use reqwest::header::{HeaderMap, RETRY_AFTER};
use reqwest::StatusCode;
use std::time::{Duration, SystemTime};

/// A request answered with an error status. Kept as a typed error in the `anyhow` chain so that
/// the retry loop can tell a permanent refusal (404) from a transient one (503).
#[derive(Debug, thiserror::Error)]
#[error("{request} failed with status {status}")]
pub(crate) struct HttpStatusError {
    /// Which request failed ("GET request", "Chunk download", ...).
    pub request: &'static str,
    pub status: StatusCode,
    /// The server's `Retry-After`, when it sent one.
    pub retry_after: Option<Duration>,
}

impl HttpStatusError {
    pub fn new(request: &'static str, status: StatusCode, headers: &HeaderMap) -> Self {
        Self {
            request,
            status,
            retry_after: parse_retry_after(headers, SystemTime::now()),
        }
    }

    /// Whether asking again cannot help: client errors (404, 410, 403, ...), except 408
    /// (Request Timeout) and 429 (Too Many Requests), which say "later"; and redirects, which
    /// only get here when they are not followed.
    pub fn is_permanent(&self) -> bool {
        is_permanent_status(self.status)
    }
}

/// See [`HttpStatusError::is_permanent`].
pub(crate) fn is_permanent_status(status: StatusCode) -> bool {
    status.is_redirection()
        || status.is_client_error()
            && status != StatusCode::REQUEST_TIMEOUT
            && status != StatusCode::TOO_MANY_REQUESTS
}

/// Whether trying again cannot help: a permanent HTTP status, a disk that refuses the write, or
/// another download of the same file (it may take hours).
///
/// Errors of the HTTP stack are left out of the second case: a firewall can also answer
/// "permission denied" to a connection. So is Windows, where a file held open for a moment by
/// another program (an antivirus) gives the same error.
pub(crate) fn is_permanent(error: &anyhow::Error) -> bool {
    use std::io::ErrorKind::{PermissionDenied, ReadOnlyFilesystem};
    if let Some(status_error) = http_status_error(error) {
        return status_error.is_permanent();
    }
    if error.is::<AlreadyRunning>() {
        return true;
    }
    cfg!(not(windows))
        && !error.chain().any(|e| e.is::<reqwest::Error>())
        && error
            .chain()
            .filter_map(|e| e.downcast_ref::<std::io::Error>())
            .any(|e| matches!(e.kind(), PermissionDenied | ReadOnlyFilesystem))
}

/// The file failed a check (length or verifier). Downloading it
/// again may help once (corrupted in transit), not more: the server likely holds a bad file.
#[derive(Debug, thiserror::Error)]
#[error("{check} verification failed: {reason}")]
pub(crate) struct VerificationFailed {
    /// "Length" or "Custom".
    pub check: &'static str,
    pub reason: String,
}

/// Whether the failure is a file that failed its checks.
pub(crate) fn is_verification_failure(error: &anyhow::Error) -> bool {
    error.chain().any(|e| e.is::<VerificationFailed>())
}

/// The HTTP status error in an error's chain, if the failure was one.
pub(crate) fn http_status_error(error: &anyhow::Error) -> Option<&HttpStatusError> {
    error
        .chain()
        .find_map(|e| e.downcast_ref::<HttpStatusError>())
}

/// `Retry-After` as a delay from `now`: either a number of seconds or an HTTP date. A date in
/// the past gives zero; an unreadable value is ignored.
pub(crate) fn parse_retry_after(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let date = httpdate::parse_http_date(value).ok()?;
    Some(date.duration_since(now).unwrap_or(Duration::ZERO))
}

/// How long to wait between attempts.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RetryPolicy {
    /// Wait before the first retry; doubled at each further failure in a row.
    pub retry_wait: Duration,
    /// Upper bound on any wait, `Retry-After` included, so that a server cannot hold a job
    /// for hours.
    pub max_retry_wait: Duration,
}

impl RetryPolicy {
    /// The wait before retry number `failures` (1 for the first retry after a failure), at
    /// least the server's `Retry-After` when it sent one, and at most `max_retry_wait`.
    pub fn delay(&self, failures: u32, retry_after: Option<Duration>) -> Duration {
        let factor = 1u32
            .checked_shl(failures.saturating_sub(1))
            .unwrap_or(u32::MAX);
        let backoff = self.retry_wait.saturating_mul(factor);
        backoff
            .max(retry_after.unwrap_or(Duration::ZERO))
            .min(self.max_retry_wait)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    fn headers(retry_after: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(RETRY_AFTER, HeaderValue::from_str(retry_after).unwrap());
        h
    }

    #[test]
    fn retry_after_seconds_and_date() {
        let now = httpdate::parse_http_date("Sun, 06 Nov 1994 08:49:37 GMT").unwrap();
        assert_eq!(
            parse_retry_after(&headers("120"), now),
            Some(Duration::from_secs(120))
        );
        assert_eq!(
            parse_retry_after(&headers("Sun, 06 Nov 1994 08:50:07 GMT"), now),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            parse_retry_after(&headers("Sun, 06 Nov 1994 08:00:00 GMT"), now),
            Some(Duration::ZERO)
        );
        assert_eq!(parse_retry_after(&headers("soon"), now), None);
        assert_eq!(parse_retry_after(&HeaderMap::new(), now), None);
    }

    #[test]
    fn delay_doubles_up_to_the_cap_and_honours_retry_after() {
        let policy = RetryPolicy {
            retry_wait: Duration::from_secs(10),
            max_retry_wait: Duration::from_secs(300),
        };
        let secs = |n, ra: Option<u64>| policy.delay(n, ra.map(Duration::from_secs)).as_secs();
        assert_eq!(secs(1, None), 10);
        assert_eq!(secs(2, None), 20);
        assert_eq!(secs(5, None), 160);
        assert_eq!(secs(6, None), 300);
        assert_eq!(secs(100, None), 300);
        assert_eq!(secs(1, Some(60)), 60);
        assert_eq!(secs(1, Some(3600)), 300);
    }

    #[test]
    fn permanent_statuses() {
        for code in [302, 400, 401, 403, 404, 410, 416] {
            assert!(is_permanent_status(StatusCode::from_u16(code).unwrap()));
        }
        for code in [408, 429, 500, 502, 503, 504] {
            assert!(!is_permanent_status(StatusCode::from_u16(code).unwrap()));
        }
    }
}
