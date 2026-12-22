//! Downloads through an authenticated API that redirects every GET to a short-lived signed URL
//! on another host, as the Wikimedia Enterprise API does (issues #19 and #24): the token is sent
//! to the API only, the chunks share a signed URL until it is refused, and an expired token fails
//! cleanly.

use riprendi::{DownloadJobBuilder, DownloadStatus, SessionBuilder};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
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
    /// Time taken to answer a GET.
    delay: Duration,
    gets: Arc<AtomicUsize>,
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
            .set_delay(self.delay)
    }
}

/// What the storage host saw of one request.
#[derive(Debug, Clone)]
struct Seen {
    authorization: bool,
    range: Option<String>,
    if_range: Option<String>,
    status: u16,
}

/// The storage host: serves ranges of `BODY`; a signed URL works `max_uses` times (then it gets
/// `refusal`, like an expired one); a request carrying `Authorization` gets 400, as S3 answers when both
/// auth mechanisms are present.
#[derive(Clone)]
struct Storage {
    max_uses: usize,
    refusal: u16,
    used: Arc<Mutex<Vec<String>>>,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Storage {
    fn new(max_uses: usize, refusal: u16) -> Self {
        Self {
            max_uses,
            refusal,
            used: Arc::default(),
            seen: Arc::default(),
        }
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// The number of requests answered with a chunk.
    fn served(&self) -> usize {
        self.seen().iter().filter(|s| s.status == 206).count()
    }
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
        let (authorization, range, if_range) = (
            header("authorization").is_some(),
            header("range"),
            header("if-range"),
        );
        let sig = request.url.query().unwrap_or_default().to_string();
        let refused = {
            let mut used = self.used.lock().unwrap();
            used.push(sig.clone());
            used.iter().filter(|u| **u == sig).count() > self.max_uses
        };
        let applies = if_range.as_deref().is_none_or(|v| v == ETAG);
        let (status, body) = match range.as_deref().and_then(|r| r.strip_prefix("bytes=")) {
            _ if authorization => (400, &b""[..]),
            _ if refused => (self.refusal, &b""[..]),
            Some(r) if applies => {
                let (start, end) = r.split_once('-').unwrap();
                let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
                (206, &BODY[start..=end])
            }
            _ => (200, BODY),
        };
        self.seen.lock().unwrap().push(Seen {
            authorization,
            range,
            if_range,
            status,
        });
        ResponseTemplate::new(status)
            .insert_header("Accept-Ranges", "bytes")
            .insert_header("ETag", ETAG)
            .insert_header("Content-Length", body.len().to_string())
            .set_body_bytes(body.to_vec())
    }
}

/// An API and its storage host.
struct Servers {
    api: MockServer,
    _storage_server: MockServer,
    storage: Storage,
    /// The number of GETs the API received with a valid token.
    api_gets: Arc<AtomicUsize>,
}

async fn servers(
    tokens: Vec<&'static str>,
    valid_gets: usize,
    delay: Duration,
    storage: Storage,
) -> Servers {
    let storage_server = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(storage.clone())
        .mount(&storage_server)
        .await;
    let api = MockServer::start().await;
    let api_gets = Arc::new(AtomicUsize::new(0));
    Mock::given(wiremock::matchers::path(
        "/v2/snapshots/simplewiki/download",
    ))
    .respond_with(Api {
        storage: storage_server.uri(),
        tokens,
        valid_gets,
        delay,
        gets: api_gets.clone(),
        signatures: Arc::new(AtomicUsize::new(0)),
    })
    .mount(&api)
    .await;
    Servers {
        api,
        _storage_server: storage_server,
        storage,
        api_gets,
    }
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

/// Downloads through `servers` with `connections`, and checks what every case has in common.
async fn download_ok(servers: &Servers, name: &str, connections: usize) {
    let dir = temp_dir(name).await;
    let output = dir.join("file.bin");
    let session = SessionBuilder::new()
        .chunk_size(10)
        .global_max_connections(connections)
        .retries(0)
        .build()
        .unwrap();

    let summary = session
        .execute(job(&servers.api, &output, "good"))
        .await
        .unwrap();

    assert_eq!(
        summary.status,
        DownloadStatus::Downloaded,
        "{:?}",
        summary.error
    );
    assert_eq!(summary.retries, 0);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    assert_eq!(servers.storage.served(), 5, "each chunk once");
    for s in &servers.storage.seen() {
        assert!(
            !s.authorization,
            "the token must not reach the storage host: {s:?}"
        );
        assert!(s.range.is_some(), "Range must be sent: {s:?}");
        assert_eq!(
            s.if_range.as_deref(),
            Some(ETAG),
            "If-Range must be sent: {s:?}"
        );
    }
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_one_api_call_when_the_signed_url_stays_valid() {
    // The API is slow enough for every connection to be ready before its first answer.
    let delay = Duration::from_millis(100);
    for connections in [1, 5] {
        let storage = Storage::new(usize::MAX, 403);
        let servers = servers(vec!["good"], usize::MAX, delay, storage).await;
        download_ok(&servers, &format!("valid_url_{connections}"), connections).await;
        assert_eq!(servers.api_gets.load(Ordering::SeqCst), 1);
        assert_eq!(servers.storage.seen().len(), 5);
    }
}

#[tokio::test]
async fn test_refused_signed_url_is_renewed_without_a_retry() {
    for refusal in [401, 403, 404, 410] {
        // One connection: 2 chunks, a refusal, 2 chunks, a refusal, 1 chunk.
        let storage = Storage::new(2, refusal);
        let servers = servers(vec!["good"], usize::MAX, Duration::ZERO, storage).await;
        download_ok(&servers, &format!("renewed_{refusal}"), 1).await;
        assert_eq!(servers.api_gets.load(Ordering::SeqCst), 3);
        assert_eq!(servers.storage.seen().len(), 7);
    }
}

#[tokio::test]
async fn test_one_shot_signed_urls_with_several_connections() {
    let storage = Storage::new(1, 403);
    let servers = servers(vec!["good"], usize::MAX, Duration::ZERO, storage).await;
    download_ok(&servers, "one_shot", 5).await;
    assert_eq!(servers.api_gets.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn test_waiting_for_the_signed_url_leaves_the_connections_to_other_downloads() {
    let delay = Duration::from_secs(2);
    let storage = Storage::new(usize::MAX, 403);
    let slow = servers(vec!["good"], usize::MAX, delay, storage).await;
    let storage = Storage::new(usize::MAX, 403);
    let fast = servers(vec!["good"], usize::MAX, Duration::ZERO, storage).await;
    let dir = temp_dir("free_connections").await;
    let session = session(); // 2 connections

    let first = session.execute(job(&slow.api, &dir.join("slow.bin"), "good"));
    let second = async {
        // Once the first download is waiting for its API.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let start = Instant::now();
        let summary = session
            .execute(job(&fast.api, &dir.join("fast.bin"), "good"))
            .await;
        (summary, start.elapsed())
    };
    let (first, (second, elapsed)) = tokio::join!(first, second);

    assert_eq!(first.unwrap().status, DownloadStatus::Downloaded);
    assert_eq!(second.unwrap().status, DownloadStatus::Downloaded);
    assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// Reads one request (without body) and returns its head, or `None` once the client is gone.
async fn read_request(socket: &mut TcpStream) -> Option<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(socket.read_u8().await.ok()?);
    }
    Some(String::from_utf8(head).unwrap())
}

#[tokio::test]
async fn test_other_chunks_start_before_the_first_one_is_complete() {
    // Two chunks. The server sends the headers of each at once, and the bodies only when both
    // have been requested: waiting for the first body before the second request would block.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let both_requested = Arc::new(tokio::sync::Barrier::new(2));
    let api_gets = Arc::new(AtomicUsize::new(0));
    let gets = api_gets.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (both_requested, gets) = (both_requested.clone(), gets.clone());
            tokio::spawn(async move {
                while let Some(head) = read_request(&mut socket).await {
                    let (response, body) = if head.starts_with("HEAD") {
                        ("200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: 20", "")
                    } else if head.starts_with("GET /api") {
                        gets.fetch_add(1, Ordering::SeqCst);
                        (
                            "307 Temporary Redirect\r\nLocation: /signed\r\nContent-Length: 0",
                            "",
                        )
                    } else {
                        ("206 Partial Content\r\nContent-Length: 10", "0123456789")
                    };
                    let response = format!("HTTP/1.1 {response}\r\n\r\n");
                    socket.write_all(response.as_bytes()).await.unwrap();
                    if !body.is_empty() {
                        both_requested.wait().await;
                        socket.write_all(body.as_bytes()).await.unwrap();
                    }
                }
            });
        }
    });
    let dir = temp_dir("early_start").await;
    let output = dir.join("file.bin");
    let job = DownloadJobBuilder::new(format!("http://{address}/api"))
        .output_path(&output)
        .build();

    let summary = tokio::time::timeout(Duration::from_secs(5), session().execute(job))
        .await
        .expect("the second chunk waits for the first one to complete")
        .unwrap();

    assert_eq!(
        summary.status,
        DownloadStatus::Downloaded,
        "{:?}",
        summary.error
    );
    assert_eq!(
        tokio::fs::read(&output).await.unwrap(),
        b"01234567890123456789"
    );
    assert_eq!(api_gets.load(Ordering::SeqCst), 1);
    server.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_expired_token_fails_at_once_and_a_new_token_resumes() {
    // A signed URL serves one chunk, and the token stops working after two signed URLs.
    let old = servers(vec!["old"], 2, Duration::ZERO, Storage::new(1, 403)).await;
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
        .execute(job(&old.api, &output, "old"))
        .await
        .unwrap();

    assert_eq!(failed.status, DownloadStatus::Failed);
    assert_eq!(failed.retries, 0, "401 is not retried");
    assert!(
        failed.error.as_deref().unwrap().contains("401"),
        "{failed:?}"
    );
    assert!(start.elapsed() < Duration::from_secs(5));
    assert!(!failed.error.as_deref().unwrap().contains("sig="));
    let state = tokio::fs::read(state_path(&output))
        .await
        .expect("the state is kept for the next run");
    assert!(
        !String::from_utf8_lossy(&state).contains("sig="),
        "the signed URL must not be saved"
    );

    // A new run with a fresh token (and a fresh API session) resumes.
    let new = servers(
        vec!["new"],
        usize::MAX,
        Duration::ZERO,
        Storage::new(usize::MAX, 403),
    )
    .await;
    let resumed = session()
        .execute(job(&new.api, &output, "new"))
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
    assert_eq!(new.storage.seen().len(), 3, "only the missing chunks");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_invalid_header_fails_without_any_request() {
    let storage = Storage::new(usize::MAX, 403);
    let servers = servers(vec!["good"], usize::MAX, Duration::ZERO, storage).await;
    let api = &servers.api;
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
    assert!(servers.storage.seen().is_empty());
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
