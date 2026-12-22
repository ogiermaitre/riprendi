//! Failures of an unattended batch against flaky mirrors (issues #17 and #18): a stalled
//! connection fails the attempt instead of hanging, transient errors are retried after a wait
//! (`Retry-After` honoured), permanent ones are not, and completed chunks survive every retry.

use riprendi::{DownloadStatus, DownloadSummary, SessionBuilder};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// 45 bytes: with 10-byte chunks, the download is split into 5 segments.
const BODY: &[u8] = b"0123456789abcdefghijABCDEFGHIJklmnopqrst!@#$%";
const ROUTE: &str = "/file.bin";
/// md5 of `BODY`.
const BODY_MD5: &str = "md5:22fab5254f0d4ea6136668523a927fdd";

/// Serves `BODY` like a static file server: HEAD with size, GET with `Range` answered by 206.
struct FileServer;

impl Respond for FileServer {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let response = |status: u16, body: &[u8]| {
            ResponseTemplate::new(status)
                .insert_header("Accept-Ranges", "bytes")
                .insert_header("ETag", "\"v1\"")
                .insert_header("Content-Length", body.len().to_string())
                .set_body_bytes(body.to_vec())
        };
        if request.method.as_str() == "HEAD" {
            return response(200, &[]).insert_header("Content-Length", BODY.len().to_string());
        }
        let range = request
            .headers
            .get("range")
            .and_then(|v| v.to_str().ok())
            .and_then(|r| r.strip_prefix("bytes="));
        match range {
            Some(range) => {
                let (start, end) = range.split_once('-').unwrap();
                let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
                response(206, &BODY[start..=end])
            }
            None => response(200, BODY),
        }
    }
}

/// Mounts the file server for HEAD and GET, below any failure mounted with a higher priority.
async fn mount_file(mock: &MockServer) {
    Mock::given(path(ROUTE))
        .respond_with(FileServer)
        .with_priority(10)
        .mount(mock)
        .await;
}

/// Mounts `response` for the next `times` GETs of `range` ("bytes=10-19").
async fn fail_range(mock: &MockServer, range: &str, response: ResponseTemplate, times: u64) {
    Mock::given(method("GET"))
        .and(path(ROUTE))
        .and(header("range", range))
        .respond_with(response)
        .up_to_n_times(times)
        .with_priority(1)
        .mount(mock)
        .await;
}

/// A fresh, empty directory under the system temp dir, unique to `name`.
async fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_retry_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir
}

/// A session with 10-byte chunks, one connection (segments run in order) and short waits.
fn session() -> SessionBuilder {
    SessionBuilder::new()
        .chunk_size(10)
        .global_max_connections(1)
        .retry_wait(Duration::from_millis(10))
        .read_timeout(Duration::from_millis(500))
}

async fn assert_downloaded(summary: &DownloadSummary, output: &Path) {
    assert_eq!(summary.status, DownloadStatus::Downloaded, "{summary:?}");
    assert_eq!(tokio::fs::read(output).await.unwrap(), BODY);
    assert!(!state_path(output).exists(), "state removed on success");
}

fn state_path(output: &Path) -> PathBuf {
    PathBuf::from(format!("{}.riprendi", output.display()))
}

/// How many GETs asked for `range`.
async fn requests_for(mock: &MockServer, range: &str) -> usize {
    mock.received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.headers.get("range").is_some_and(|v| v == range))
        .count()
}

#[tokio::test]
async fn test_503_then_success_is_retried() {
    let mock = MockServer::start().await;
    fail_range(&mock, "bytes=20-29", ResponseTemplate::new(503), 1).await;
    mount_file(&mock).await;
    let dir = temp_dir("503").await;
    let output = dir.join("file.bin");

    let summary = session()
        .retries(1)
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_downloaded(&summary, &output).await;
    assert_eq!(summary.retries, 1);
    // The chunks before the failure were not downloaded again.
    assert_eq!(requests_for(&mock, "bytes=0-9").await, 1);
    assert_eq!(requests_for(&mock, "bytes=10-19").await, 1);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_429_retry_after_is_honoured() {
    let mock = MockServer::start().await;
    fail_range(
        &mock,
        "bytes=0-9",
        ResponseTemplate::new(429).insert_header("Retry-After", "1"),
        1,
    )
    .await;
    mount_file(&mock).await;
    let dir = temp_dir("429").await;
    let output = dir.join("file.bin");

    let start = Instant::now();
    let summary = session()
        .retries(1)
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_downloaded(&summary, &output).await;
    assert_eq!(summary.retries, 1);
    assert!(
        start.elapsed() >= Duration::from_secs(1),
        "waited {:?}, Retry-After asked 1 s",
        start.elapsed()
    );
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_retry_after_is_capped() {
    let mock = MockServer::start().await;
    fail_range(
        &mock,
        "bytes=0-9",
        ResponseTemplate::new(503).insert_header("Retry-After", "3600"),
        1,
    )
    .await;
    mount_file(&mock).await;
    let dir = temp_dir("retry_after_cap").await;
    let output = dir.join("file.bin");

    let start = Instant::now();
    let summary = session()
        .retries(1)
        .max_retry_wait(Duration::from_millis(50))
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_downloaded(&summary, &output).await;
    assert!(start.elapsed() < Duration::from_secs(5));
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_404_is_not_retried() {
    let mock = MockServer::start().await;
    Mock::given(path(ROUTE))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock)
        .await;
    let dir = temp_dir("404").await;
    let output = dir.join("file.bin");

    let start = Instant::now();
    let summary = session()
        .retries(5)
        .retry_wait(Duration::from_secs(10))
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_eq!(summary.status, DownloadStatus::Failed);
    assert_eq!(summary.retries, 0);
    assert!(summary.error.unwrap().contains("404"));
    assert!(start.elapsed() < Duration::from_secs(5), "no wait on 404");
    assert!(!output.exists());
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_404_on_a_chunk_is_not_retried() {
    let mock = MockServer::start().await;
    fail_range(&mock, "bytes=10-19", ResponseTemplate::new(404), 100).await;
    mount_file(&mock).await;
    let dir = temp_dir("404_chunk").await;
    let output = dir.join("file.bin");

    let summary = session()
        .retries(5)
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_eq!(summary.status, DownloadStatus::Failed);
    assert_eq!(summary.retries, 0);
    assert_eq!(requests_for(&mock, "bytes=10-19").await, 1);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_retries_are_exhausted_on_a_persistent_503() {
    let mock = MockServer::start().await;
    Mock::given(path(ROUTE))
        .respond_with(ResponseTemplate::new(503))
        .mount(&mock)
        .await;
    let dir = temp_dir("503_persistent").await;
    let output = dir.join("file.bin");

    let summary = session()
        .retries(3)
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_eq!(summary.status, DownloadStatus::Failed);
    assert_eq!(summary.retries, 3);
    assert!(summary.error.unwrap().contains("503"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_head_503_is_retried_and_keeps_the_segmented_download() {
    let mock = MockServer::start().await;
    Mock::given(method("HEAD"))
        .and(path(ROUTE))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&mock)
        .await;
    mount_file(&mock).await;
    let dir = temp_dir("head_503").await;
    let output = dir.join("file.bin");

    let summary = session()
        .retries(1)
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_downloaded(&summary, &output).await;
    assert_eq!(summary.retries, 1);
    // Not a single-stream fallback: every GET asked for a range.
    let whole_file_gets = mock
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method.as_str() == "GET" && r.headers.get("range").is_none())
        .count();
    assert_eq!(whole_file_gets, 0);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_an_attempt_that_makes_progress_resets_the_retry_count() {
    // Every chunk after the first fails once: 4 failures, with 1 retry allowed in a row.
    let mock = MockServer::start().await;
    for range in ["bytes=10-19", "bytes=20-29", "bytes=30-39", "bytes=40-44"] {
        fail_range(&mock, range, ResponseTemplate::new(500), 1).await;
    }
    mount_file(&mock).await;
    let dir = temp_dir("progress_resets").await;
    let output = dir.join("file.bin");

    let summary = session()
        .retries(1)
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_downloaded(&summary, &output).await;
    assert_eq!(summary.retries, 4);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_state_is_saved_when_an_attempt_fails() {
    let mock = MockServer::start().await;
    fail_range(&mock, "bytes=20-29", ResponseTemplate::new(500), 1).await;
    mount_file(&mock).await;
    let dir = temp_dir("state_on_failure").await;
    let output = dir.join("file.bin");
    let url = format!("{}{}", mock.uri(), ROUTE);

    // No periodic save: only the save on failure can record the first two chunks.
    let failed = session()
        .retries(0)
        .save_state_interval(Duration::from_secs(3600))
        .build()
        .unwrap()
        .download(url.clone(), Some(output.clone()))
        .await
        .unwrap();
    assert_eq!(failed.status, DownloadStatus::Failed);
    assert!(state_path(&output).exists());

    let resumed = session()
        .build()
        .unwrap()
        .download(url, Some(output.clone()))
        .await
        .unwrap();
    assert_eq!(resumed.status, DownloadStatus::Resumed);
    assert_eq!(resumed.resumed_bytes, 20);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    assert_eq!(requests_for(&mock, "bytes=0-9").await, 1);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_a_response_that_never_comes_is_retried() {
    // The server accepts the request for a chunk, then sends nothing for 30 s.
    let mock = MockServer::start().await;
    fail_range(
        &mock,
        "bytes=10-19",
        ResponseTemplate::new(206).set_delay(Duration::from_secs(30)),
        1,
    )
    .await;
    mount_file(&mock).await;
    let dir = temp_dir("stall_headers").await;
    let output = dir.join("file.bin");

    let start = Instant::now();
    let summary = session()
        .retries(1)
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_downloaded(&summary, &output).await;
    assert_eq!(summary.retries, 1);
    assert!(start.elapsed() < Duration::from_secs(10));
    assert_eq!(requests_for(&mock, "bytes=0-9").await, 1);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_a_stalled_head_is_retried() {
    let mock = MockServer::start().await;
    Mock::given(method("HEAD"))
        .and(path(ROUTE))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&mock)
        .await;
    mount_file(&mock).await;
    let dir = temp_dir("stall_head").await;
    let output = dir.join("file.bin");

    let summary = session()
        .retries(1)
        .build()
        .unwrap()
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_downloaded(&summary, &output).await;
    assert_eq!(summary.retries, 1);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// A raw HTTP server serving `BODY`. The first GET that `stalls` selects gets its headers and
/// half its body, then nothing more (the connection stays open): a stall in the middle of a
/// transfer, which wiremock cannot produce. Returns the base URL.
async fn stalling_server(ranges: bool, stalls: fn(Option<(usize, usize)>) -> bool) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stalled = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let stalled = stalled.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = socket.read(&mut buf).await.unwrap();
                    if n == 0 {
                        return;
                    }
                    request.extend_from_slice(&buf[..n]);
                }
                let request = String::from_utf8_lossy(&request).to_lowercase();
                let range = request
                    .lines()
                    .find_map(|l| l.strip_prefix("range: bytes="))
                    .and_then(|r| r.trim().split_once('-'))
                    .map(|(s, e)| (s.parse().unwrap(), e.parse().unwrap()));
                let accept = if ranges {
                    "Accept-Ranges: bytes\r\n"
                } else {
                    ""
                };
                if request.starts_with("head") {
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n{accept}Connection: close\r\n\r\n",
                        BODY.len()
                    );
                    let _ = socket.write_all(head.as_bytes()).await;
                    return;
                }
                let (status, body) = match range {
                    Some((s, e)) => ("206 Partial Content", &BODY[s..=e]),
                    None => ("200 OK", BODY),
                };
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{accept}Connection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                if stalls(range) && stalled.fetch_add(1, Ordering::SeqCst) == 0 {
                    socket.write_all(&body[..body.len() / 2]).await.unwrap();
                    socket.flush().await.unwrap();
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    return;
                }
                let _ = socket.write_all(body).await;
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn test_a_stall_in_the_middle_of_a_chunk_is_retried() {
    let base = stalling_server(true, |range| range == Some((20, 29))).await;
    let dir = temp_dir("stall_chunk_body").await;
    let output = dir.join("file.bin");

    let start = Instant::now();
    let summary = session()
        .retries(1)
        .build()
        .unwrap()
        .download(format!("{base}{ROUTE}"), Some(output.clone()))
        .await
        .unwrap();

    assert_downloaded(&summary, &output).await;
    assert_eq!(summary.retries, 1);
    assert!(start.elapsed() < Duration::from_secs(10));
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_a_stall_in_a_single_stream_download_is_retried() {
    let base = stalling_server(false, |range| range.is_none()).await;
    let dir = temp_dir("stall_single").await;
    let output = dir.join("file.bin");

    let start = Instant::now();
    let summary = session()
        .retries(1)
        .build()
        .unwrap()
        .download(format!("{base}{ROUTE}"), Some(output.clone()))
        .await
        .unwrap();

    assert_eq!(summary.status, DownloadStatus::Downloaded, "{summary:?}");
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    assert_eq!(summary.retries, 1);
    assert!(start.elapsed() < Duration::from_secs(10));
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_head_requests_respect_the_connection_limit() {
    // A server that answers every request slowly and records how many it handles at once.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let (current, max) = (in_flight.clone(), max_in_flight.clone());
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (current, max) = (current.clone(), max.clone());
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let mut request = Vec::new();
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }
                let now = current.fetch_add(1, Ordering::SeqCst) + 1;
                max.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(100)).await;
                current.fetch_sub(1, Ordering::SeqCst);
                let head = request.starts_with(b"HEAD");
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\n{}",
                    if head { "" } else { "abc" }
                );
                let _ = socket.write_all(response.as_bytes()).await;
            });
        }
    });
    let dir = temp_dir("connection_limit").await;
    let session = session().global_max_connections(2).build().unwrap();
    let jobs = (0..10)
        .map(|i| {
            (
                format!("http://{addr}/f{i}"),
                Some(dir.join(format!("f{i}"))),
            )
        })
        .collect();

    for result in session.download_all(jobs).await {
        assert_eq!(result.unwrap().status, DownloadStatus::Downloaded);
    }
    assert_eq!(max_in_flight.load(Ordering::SeqCst), 2);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// Serves `BODY` like `FileServer`, except that the n-th GET of a range (counted from 0) gets
/// what `script` says: a corrupted range, or an error status.
struct ScriptedFile {
    script: Vec<(&'static str, usize, Scripted)>,
    counts: std::sync::Mutex<std::collections::HashMap<String, usize>>,
}

#[derive(Clone, Copy)]
enum Scripted {
    Corrupt,
    Status(u16),
}

impl Respond for ScriptedFile {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let range = request
            .headers
            .get("range")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let n = {
            let mut counts = self.counts.lock().unwrap();
            let n = counts.entry(range.clone()).or_insert(0);
            *n += 1;
            *n - 1
        };
        let normal = FileServer.respond(request);
        match self
            .script
            .iter()
            .find(|(r, nth, _)| *r == range && *nth == n)
        {
            Some((_, _, Scripted::Status(status))) => ResponseTemplate::new(*status),
            Some((_, _, Scripted::Corrupt)) => {
                let (start, end) = range
                    .strip_prefix("bytes=")
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
                let mut body = BODY[start..=end].to_vec();
                body[0] ^= 0xFF;
                ResponseTemplate::new(206)
                    .insert_header("Accept-Ranges", "bytes")
                    .insert_header("ETag", "\"v1\"")
                    .set_body_bytes(body)
            }
            None => normal,
        }
    }
}

#[tokio::test]
async fn test_progress_after_a_failed_check_still_resets_the_retry_count() {
    // First pass: chunk 0 corrupted, so the complete file fails its md5 and is downloaded
    // again. Second pass: chunk 1 fails once. With 1 retry in a row allowed, the second pass
    // must count its new chunks as progress, or the download fails although it advances.
    let mock = MockServer::start().await;
    Mock::given(path(ROUTE))
        .respond_with(ScriptedFile {
            script: vec![
                ("bytes=0-9", 0, Scripted::Corrupt),
                ("bytes=10-19", 1, Scripted::Status(500)),
            ],
            counts: Default::default(),
        })
        .mount(&mock)
        .await;
    let dir = temp_dir("progress_after_check").await;
    let output = dir.join("file.bin");
    let session = session().retries(1).build().unwrap();
    let mut job = session.job(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()));
    job.verifiers
        .push(Arc::new(riprendi::HashVerifier::parse(BODY_MD5).unwrap()));

    let summary = session.execute(job).await.unwrap();

    assert_downloaded(&summary, &output).await;
    assert_eq!(summary.retries, 2, "md5 mismatch, then the 500");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// Nothing to wait for when the job itself is wrong, or the disk refuses the file (issue #30).
#[tokio::test]
async fn test_errors_that_cannot_go_away_are_not_retried() {
    let mock = MockServer::start().await;
    mount_file(&mock).await;
    Mock::given(path("/moved.bin"))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", ROUTE))
        .mount(&mock)
        .await;
    let dir = temp_dir("permanent").await;
    let file = dir.join("file.bin");
    tokio::fs::write(&file, b"a file").await.unwrap();
    let good_url = format!("{}{ROUTE}", mock.uri());
    let moved = format!("{}/moved.bin", mock.uri());
    let output = dir.join("out.bin");

    let session = session().follow_redirects(false).build().unwrap();
    for (url, output, expected) in [
        ("not-a-url", &output, "invalid URL"),
        ("ftp://host/file", &output, "only http:// and https://"),
        (&good_url, &dir.join("missing/out.bin"), "does not exist"),
        (&good_url, &file.join("out.bin"), "not a directory"),
        (&good_url, &dir, "is a directory"),
        (&moved, &output, "302"),
    ] {
        let summary = session
            .download(url.to_string(), Some(output.clone()))
            .await
            .unwrap();
        assert_eq!(summary.status, DownloadStatus::Failed, "{url}");
        let error = summary.error.unwrap();
        assert!(error.contains(expected), "{error}");
        assert_eq!(summary.retries, 0, "{error}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn test_a_read_only_directory_is_not_retried() {
    use std::os::unix::fs::PermissionsExt;
    let mock = MockServer::start().await;
    mount_file(&mock).await;
    let dir = temp_dir("read_only").await;
    let mode = |mode| std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode));
    mode(0o555).unwrap();
    // root writes anywhere: nothing to test then.
    let refused = std::fs::write(dir.join("probe"), b"").is_err();
    let summary = session()
        .build()
        .unwrap()
        .download(format!("{}{ROUTE}", mock.uri()), Some(dir.join("out.bin")))
        .await
        .unwrap();
    mode(0o755).unwrap();
    if refused {
        assert_eq!(summary.status, DownloadStatus::Failed);
        assert_eq!(summary.retries, 0, "{summary:?}");
    }
}

/// The duration covers every attempt and the waits between them, not the last attempt only
/// (issue #31).
#[tokio::test]
async fn test_duration_includes_the_attempts_before_the_last() {
    let mock = MockServer::start().await;
    mount_file(&mock).await;
    fail_range(&mock, "bytes=20-29", ResponseTemplate::new(503), 1).await;
    let output = temp_dir("duration").await.join("file.bin");
    let wait = Duration::from_millis(300);

    let started = Instant::now();
    let summary = session()
        .retry_wait(wait)
        .build()
        .unwrap()
        .download(format!("{}{ROUTE}", mock.uri()), Some(output.clone()))
        .await
        .unwrap();
    let elapsed = started.elapsed();

    assert_downloaded(&summary, &output).await;
    assert_eq!(summary.retries, 1);
    assert!(
        wait <= summary.duration && summary.duration <= elapsed,
        "{:?} out of {elapsed:?}",
        summary.duration
    );
}
