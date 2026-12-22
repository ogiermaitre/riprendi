//! Which URL the chunk requests of a download go to: the job's URL, or the one it redirects to.
//!
//! An API that redirects every `GET` to a signed URL would otherwise get one call per chunk.
//! The signed URL is reused until the storage host refuses it.

use reqwest::header::{HeaderMap, AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION, WWW_AUTHENTICATE};
use reqwest::{StatusCode, Url};
use std::sync::Arc;
use tokio::sync::watch;

/// The URL a redirect led to, and the job's headers that may be sent there. The URL can be a
/// credential (signed): it stays in memory, and has no `Debug` so as not to reach a log.
pub(crate) struct RedirectTarget {
    pub url: Url,
    pub headers: HeaderMap,
}

#[derive(Clone)]
enum Route {
    /// Nothing known yet, or the kept URL was refused: a chunk has to ask the job's URL.
    Unknown,
    /// A chunk is asking the job's URL; the others wait for what it finds.
    Asking,
    /// The job's URL serves the file itself.
    Direct,
    Redirected(Arc<RedirectTarget>),
}

/// What a chunk has to do for its next request.
pub(crate) enum Step {
    /// Request the job's URL, then report the answer with [`ChunkRoute::answered`].
    Ask,
    /// Another chunk is asking: call [`ChunkRoute::wait`], then look again.
    Wait,
    /// Request the job's URL: it does not redirect.
    Direct,
    /// Request this URL, and report a refusal with [`ChunkRoute::refused`].
    Redirected(Arc<RedirectTarget>),
}

/// The route shared by the chunks of one attempt. A retry starts with a new one, so a signed
/// URL is not kept after a failure.
pub(crate) struct ChunkRoute {
    route: watch::Sender<Route>,
}

impl ChunkRoute {
    pub fn new() -> Self {
        Self {
            route: watch::Sender::new(Route::Unknown),
        }
    }

    /// The next step for a chunk that is ready to send its request. [`Step::Ask`] goes to one
    /// chunk at a time. If its request fails, the attempt ends and the waiting chunks with it.
    pub fn next(&self) -> Step {
        let mut step = Step::Wait;
        self.route.send_if_modified(|route| {
            step = match route {
                Route::Unknown => {
                    *route = Route::Asking;
                    Step::Ask
                }
                Route::Asking => Step::Wait,
                Route::Direct => Step::Direct,
                Route::Redirected(target) => Step::Redirected(target.clone()),
            };
            false // Nothing to wake the waiting chunks for.
        });
        step
    }

    /// Waits until no chunk is asking the job's URL.
    pub async fn wait(&self) {
        // Cannot fail: the sender lives as long as `self`.
        let _ = self
            .route
            .subscribe()
            .wait_for(|route| !matches!(route, Route::Asking))
            .await;
    }

    /// The job's URL served a chunk, from `final_url` once redirects were followed.
    pub fn answered(&self, job_url: &str, headers: &HeaderMap, final_url: &Url) {
        let route = match Url::parse(job_url) {
            Ok(job_url) if !same_resource(&job_url, final_url) => {
                Route::Redirected(Arc::new(RedirectTarget {
                    headers: headers_for(&job_url, final_url, headers),
                    url: final_url.clone(),
                }))
            }
            _ => Route::Direct,
        };
        self.route.send_replace(route);
    }

    /// `target` was refused: forget it, unless another chunk already did.
    pub fn refused(&self, target: &Arc<RedirectTarget>) {
        self.route.send_if_modified(|route| {
            let current = matches!(route, Route::Redirected(kept) if Arc::ptr_eq(kept, target));
            if current {
                *route = Route::Unknown;
            }
            current
        });
    }
}

/// Whether a storage host answers so when a signed URL has expired: a new one may work.
pub(crate) fn is_refusal(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND | StatusCode::GONE
    )
}

/// Same URL, fragments aside: they are never sent.
fn same_resource(a: &Url, b: &Url) -> bool {
    let (mut a, mut b) = (a.clone(), b.clone());
    a.set_fragment(None);
    b.set_fragment(None);
    a == b
}

/// The headers to send to `target`: without the credentials if it is another host or port than
/// `job_url`, as `reqwest` does when it follows a redirect.
fn headers_for(job_url: &Url, target: &Url, headers: &HeaderMap) -> HeaderMap {
    let mut headers = headers.clone();
    let same_host = job_url.host_str() == target.host_str()
        && job_url.port_or_known_default() == target.port_or_known_default();
    if !same_host {
        for name in [AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION, WWW_AUTHENTICATE] {
            headers.remove(name);
        }
        headers.remove("cookie2");
    }
    headers
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    fn url(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    #[test]
    fn credentials_stay_on_the_job_host() {
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer t"));
        headers.insert(COOKIE, HeaderValue::from_static("a=b"));
        headers.insert("x-other", HeaderValue::from_static("1"));
        let job = url("https://api.example/file");

        let same = headers_for(&job, &url("https://api.example:443/other"), &headers);
        assert_eq!(same.len(), 3);
        for other in ["https://storage.example/f", "https://api.example:8443/f"] {
            let sent = headers_for(&job, &url(other), &headers);
            assert_eq!(sent.len(), 1, "{other}");
            assert!(sent.contains_key("x-other"));
        }
    }

    #[test]
    fn one_chunk_asks_and_a_late_refusal_keeps_the_new_url() {
        let route = ChunkRoute::new();
        let job = "https://api.example/file";
        let kept = |route: &ChunkRoute| match route.next() {
            Step::Redirected(target) => target,
            _ => panic!("expected a kept URL"),
        };
        assert!(matches!(route.next(), Step::Ask));
        assert!(matches!(route.next(), Step::Wait));
        route.answered(job, &HeaderMap::new(), &url("https://s.example/f?sig=1"));
        let first = kept(&route);

        route.refused(&first);
        assert!(matches!(route.next(), Step::Ask));
        route.answered(job, &HeaderMap::new(), &url("https://s.example/f?sig=2"));
        // A second chunk had used the first URL, and is refused after the renewal.
        route.refused(&first);
        assert_eq!(kept(&route).url.query(), Some("sig=2"));
    }

    #[test]
    fn no_redirect_is_direct() {
        let route = ChunkRoute::new();
        assert!(matches!(route.next(), Step::Ask));
        route.answered(
            "https://api.example/file#part",
            &HeaderMap::new(),
            &url("https://api.example/file"),
        );
        assert!(matches!(route.next(), Step::Direct));
    }
}
