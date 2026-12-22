//! Downloads through an authenticated API that redirects every GET to a short-lived signed URL
//! on another host, as the Wikimedia Enterprise API does (issue #19): the token is sent to the
//! API only, every chunk gets a fresh signed URL, and an expired token fails cleanly.

use riprendi::{DownloadJobBuilder, DownloadStatus, SessionBuilder};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// 45 bytes: with 10-byte chunks, the download is split into 5 segments.
const BODY: &[u8] = b"0123456789abcdefghijABCDEFGHIJklmnopqrst!@#$%";
const ETAG: &str = "\"45bf2d30-28\"";

/// The API: answers HEAD itself (size, ETag, ranges) and redirects every GET to a new signed
/// URL on the storage host, `?sig=<n>`. Requires `Authorization: Bearer <token>` for one of
/// `tokens`, and answers 401 once it has redirected `valid_gets` GETs (the token expired).
struct Api {
    storage: String,
    tokens: Vec<&'static str>,
    valid_gets: usize,
    gets: AtomicUsize,
    signatures: Arc<AtomicUsize>,
}

impl Respond for Api {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let authorized = request
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| self.tokens.iter().any(|t| v == format!("Bearer {t}")));
        if !authorized {
            return ResponseTemplate::new(401);
        }
        if request.method.as_str() == "HEAD" {
            return ResponseTemplate::new(200)
                .insert_header("Content-Length", BODY.len().to_string())
                .insert_header("Accept-Ranges", "bytes")
                .insert_header("ETag", ETAG)
                // Not a valid HTTP date ("UTC"), as the Enterprise API sends it.
                .insert_header("Last-Modified", "Tue, 22 Dec 2026 03:45:27 UTC");
        }
        if self.gets.fetch_add(1, Ordering::SeqCst) >= self.valid_gets {
            return ResponseTemplate::new(401);
        }
        let sig = self.signatures.fetch_add(1, Ordering::SeqCst);
        ResponseTemplate::new(307)
            .insert_header("Location", format!("{}/file.bin?sig={sig}", self.storage))
    }
}

/// What the storage host saw of one request.
#[derive(Debug, Clone)]
struct Seen {
    authorization: bool,
    range: Option<String>,
    if_range: Option<String>,
}

/// The storage host: serves ranges of `BODY`; a signed URL works once (a second use gets 403,
/// like an expired one); a request carrying `Authorization` gets 400, as S3 answers when both
/// auth mechanisms are present.
#[derive(Clone, Default)]
struct Storage {
    used: Arc<Mutex<Vec<String>>>,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Respond for Storage {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let header = |name: &str| {
            request
                .headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        self.seen.lock().unwrap().push(Seen {
            authorization: header("authorization").is_some(),
            range: header("range"),
            if_range: header("if-range"),
        });
        if header("authorization").is_some() {
            return ResponseTemplate::new(400);
        }
        let sig = request.url.query().unwrap_or_default().to_string();
        {
            let mut used = self.used.lock().unwrap();
            if used.contains(&sig) {
                return ResponseTemplate::new(403);
            }
            used.push(sig);
        }
        let response = |status: u16, body: &[u8]| {
            ResponseTemplate::new(status)
                .insert_header("Accept-Ranges", "bytes")
                .insert_header("ETag", ETAG)
                .insert_header("Content-Length", body.len().to_string())
                .set_body_bytes(body.to_vec())
        };
        let range = header("range");
        let applies = header("if-range").is_none_or(|v| v == ETAG);
        match range.as_deref().and_then(|r| r.strip_prefix("bytes=")) {
            Some(r) if applies => {
                let (start, end) = r.split_once('-').unwrap();
                let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
                response(206, &BODY[start..=end])
            }
            _ => response(200, BODY),
        }
    }
}

/// An API and its storage host. Returns (api, storage, the storage's record).
async fn servers(
    tokens: Vec<&'static str>,
    valid_gets: usize,
) -> (MockServer, MockServer, Storage) {
    let storage_server = MockServer::start().await;
    let storage = Storage::default();
    Mock::given(wiremock::matchers::any())
        .respond_with(storage.clone())
        .mount(&storage_server)
        .await;
    let api = MockServer::start().await;
    Mock::given(wiremock::matchers::path(
        "/v2/snapshots/simplewiki/download",
    ))
    .respond_with(Api {
        storage: storage_server.uri(),
        tokens,
        valid_gets,
        gets: AtomicUsize::new(0),
        signatures: Arc::new(AtomicUsize::new(0)),
    })
    .mount(&api)
    .await;
    (api, storage_server, storage)
}

async fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_redirect_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir
}

fn state_path(output: &Path) -> PathBuf {
    PathBuf::from(format!("{}.riprendi", output.display()))
}

fn job(api: &MockServer, output: &Path, token: &str) -> riprendi::DownloadJob {
    DownloadJobBuilder::new(format!("{}/v2/snapshots/simplewiki/download", api.uri()))
        .output_path(output)
        .header("Authorization", format!("Bearer {token}"))
        .build()
}

fn session() -> riprendi::Session {
    SessionBuilder::new()
        .chunk_size(10)
        .global_max_connections(2)
        .retries(5)
        .retry_wait(Duration::from_secs(10))
        .save_state_interval(Duration::from_secs(3600))
        .build()
        .unwrap()
}

#[tokio::test]
async fn test_segmented_download_through_redirects_to_one_shot_urls() {
    let (api, _storage_server, storage) = servers(vec!["good"], usize::MAX).await;
    let dir = temp_dir("segmented").await;
    let output = dir.join("file.bin");

    let summary = session().execute(job(&api, &output, "good")).await.unwrap();

    assert_eq!(
        summary.status,
        DownloadStatus::Downloaded,
        "{:?}",
        summary.error
    );
    assert_eq!(summary.retries, 0);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    let seen = storage.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 5, "one storage request per chunk: {seen:?}");
    for s in &seen {
        assert!(
            !s.authorization,
            "the token must not follow the redirect: {s:?}"
        );
        assert!(s.range.is_some(), "Range must follow the redirect: {s:?}");
        assert_eq!(
            s.if_range.as_deref(),
            Some(ETAG),
            "If-Range must follow: {s:?}"
        );
    }
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_expired_token_fails_at_once_and_a_new_token_resumes() {
    // The token stops working after two chunks.
    let (api, _storage_server, _storage) = servers(vec!["old", "new"], 2).await;
    let dir = temp_dir("expired_token").await;
    let output = dir.join("file.bin");

    let start = Instant::now();
    let failed = SessionBuilder::new()
        .chunk_size(10)
        .global_max_connections(1)
        .retries(5)
        .retry_wait(Duration::from_secs(10))
        .save_state_interval(Duration::from_secs(3600))
        .build()
        .unwrap()
        .execute(job(&api, &output, "old"))
        .await
        .unwrap();

    assert_eq!(failed.status, DownloadStatus::Failed);
    assert_eq!(failed.retries, 0, "401 is not retried");
    assert!(
        failed.error.as_deref().unwrap().contains("401"),
        "{failed:?}"
    );
    assert!(start.elapsed() < Duration::from_secs(5));
    assert!(
        state_path(&output).exists(),
        "the state is kept for the next run"
    );

    // A new run with a fresh token (and a fresh API session) resumes.
    let (api2, _storage2, storage2) = servers(vec!["new"], usize::MAX).await;
    let resumed = session()
        .execute(
            DownloadJobBuilder::new(format!("{}/v2/snapshots/simplewiki/download", api2.uri()))
                .output_path(&output)
                .header("Authorization", "Bearer new")
                .build(),
        )
        .await
        .unwrap();
    // Another port is another origin: resumed as from a mirror, on size and Last-Modified.
    assert_eq!(
        resumed.status,
        DownloadStatus::Resumed,
        "{:?}",
        resumed.error
    );
    assert_eq!(resumed.resumed_bytes, 20);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    assert_eq!(
        storage2.seen.lock().unwrap().len(),
        3,
        "only the missing chunks"
    );
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_invalid_header_fails_without_any_request() {
    let (api, _storage_server, storage) = servers(vec!["good"], usize::MAX).await;
    let dir = temp_dir("invalid_header").await;
    let output = dir.join("file.bin");
    let job = DownloadJobBuilder::new(format!("{}/v2/snapshots/simplewiki/download", api.uri()))
        .output_path(&output)
        .header("Authorization", "Bearer line\nbreak")
        .build();

    let summary = session().execute(job).await.unwrap();

    assert_eq!(summary.status, DownloadStatus::Failed);
    let error = summary.error.unwrap();
    assert!(error.contains("Authorization"), "{error}");
    assert!(
        !error.contains("line"),
        "the value must not be shown: {error}"
    );
    assert!(api.received_requests().await.unwrap().is_empty());
    assert!(storage.seen.lock().unwrap().is_empty());
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[test]
fn test_job_debug_hides_header_values() {
    let job = DownloadJobBuilder::new("https://api.example/download")
        .header("Authorization", "Bearer s3cr3t")
        .build();
    let debug = format!("{job:?}");
    assert!(debug.contains("Authorization"), "{debug}");
    assert!(!debug.contains("s3cr3t"), "{debug}");
}

#[tokio::test]
async fn test_errors_do_not_show_the_signed_url() {
    // The storage host keeps redirecting to new signed URLs: reqwest gives up ("too many
    // redirects") with an error that carries the last signed URL. That URL holds a temporary
    // credential and must not reach the summary (nor the logs).
    let storage = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(307).insert_header(
            "Location",
            format!("{}/file.bin?X-Amz-Signature=SECRETSIG", storage.uri()),
        ))
        .mount(&storage)
        .await;
    let api = MockServer::start().await;
    Mock::given(wiremock::matchers::method("GET"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("Location", format!("{}/file.bin", storage.uri())),
        )
        .mount(&api)
        .await;
    let dir = temp_dir("signed_url_in_error").await;
    let output = dir.join("file.bin");
    let session = SessionBuilder::new().retries(0).build().unwrap();

    let summary = session
        .execute(
            DownloadJobBuilder::new(format!("{}/download", api.uri()))
                .output_path(&output)
                .build(),
        )
        .await
        .unwrap();

    assert_eq!(summary.status, DownloadStatus::Failed);
    let error = summary.error.unwrap();
    assert!(error.contains("redirect"), "{error}");
    assert!(!error.contains("SECRETSIG"), "{error}");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}
