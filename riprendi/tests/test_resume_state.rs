//! A saved `.riprendi` state is only trusted for the exact download it describes, and a
//! complete file is recognised by its size and modification time (issue #4). The summary
//! tells a resume from a previous run apart from a fresh download or a retry (issue #15).

use riprendi::{DownloadStatus, DownloadSummary, SessionBuilder};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// 45 bytes: with 10-byte chunks, the download is split into 5 segments.
const BODY: &[u8] = b"0123456789abcdefghijABCDEFGHIJklmnopqrst!@#$%";
/// Another version of the remote file, same size.
const BODY_V2: &[u8] = b"9876543210jihgfedcbaJIHGFEDCBAtsrqponmlk%$#@!";
const ROUTE: &str = "/file.bin";
const LAST_MODIFIED: &str = "Wed, 21 Oct 2015 07:28:00 GMT";
/// `LAST_MODIFIED` as seconds since the epoch.
const LAST_MODIFIED_SECS: u64 = 1_445_412_480;

/// Serves `body` like a static file server: HEAD with size and validators, GET with
/// `Range` answered by 206, and `If-Range` honoured (a stale validator gets 200 and the
/// whole file).
struct FileServer {
    body: &'static [u8],
    etag: Option<&'static str>,
    last_modified: Option<&'static str>,
}

impl FileServer {
    fn validator_matches(&self, if_range: &str) -> bool {
        Some(if_range) == self.etag || Some(if_range) == self.last_modified
    }
}

impl Respond for FileServer {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        // A response with this file's headers and the given status and body.
        let response = |status: u16, body: &[u8]| {
            let mut template = ResponseTemplate::new(status)
                .insert_header("Accept-Ranges", "bytes")
                .insert_header("Content-Length", body.len().to_string());
            if let Some(etag) = self.etag {
                template = template.insert_header("ETag", etag);
            }
            if let Some(lm) = self.last_modified {
                template = template.insert_header("Last-Modified", lm);
            }
            template.set_body_bytes(body.to_vec())
        };
        if request.method.as_str() == "HEAD" {
            // Same headers as a GET of the whole file, no body.
            return response(200, &[]).insert_header("Content-Length", self.body.len().to_string());
        }

        let header = |name: &str| request.headers.get(name).and_then(|v| v.to_str().ok());
        let range = header("range").and_then(|r| r.strip_prefix("bytes="));
        let range_applies = header("if-range").is_none_or(|v| self.validator_matches(v));
        match range {
            Some(range) if range_applies => {
                let (start, end) = range.split_once('-').unwrap();
                let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
                response(206, &self.body[start..=end])
            }
            _ => response(200, self.body),
        }
    }
}

/// Mounts `server` for both HEAD and GET.
async fn mount(mock: &MockServer, server: FileServer) {
    Mock::given(path(ROUTE))
        .respond_with(server)
        .mount(mock)
        .await;
}

/// A fresh, empty directory under the system temp dir, unique to `name`.
async fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_resume_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir
}

/// Downloads the test file into `output` with 10-byte chunks and no retries.
async fn download(mock: &MockServer, output: &Path) -> DownloadSummary {
    let session = SessionBuilder::new()
        .chunk_size(10)
        .retries(0)
        .build()
        .expect("Failed to build session");
    let summary = session
        .download(
            format!("{}{}", mock.uri(), ROUTE),
            Some(output.to_path_buf()),
        )
        .await
        .expect("execute should return a summary");
    summary
}

/// Writes a `.riprendi` state next to `output`. The JSON also carries `downloaded_size`,
/// a field of the previous format, so that the code before this fix can read it too.
async fn write_state(output: &Path, chunk_size: u64, etag: &str, completed: &[bool]) {
    let state = serde_json::json!({
        "version": 1,
        "total_size": BODY.len(),
        "downloaded_size": 0,
        "chunk_size": chunk_size,
        "remote": { "etag": etag, "last_modified": null },
        "chunks_completed": completed,
    });
    tokio::fs::write(state_path(output), state.to_string())
        .await
        .unwrap();
}

fn state_path(output: &Path) -> PathBuf {
    let mut name = output.file_name().unwrap().to_os_string();
    name.push(".riprendi");
    output.with_file_name(name)
}

/// Asserts the download succeeded, produced `expected`, and left no state behind.
async fn assert_downloaded(summary: &DownloadSummary, output: &Path, expected: &[u8]) {
    assert_eq!(
        summary.status,
        DownloadStatus::Downloaded,
        "{:?}",
        summary.error
    );
    assert_eq!(tokio::fs::read(output).await.unwrap(), expected);
    assert!(!state_path(output).exists(), "state file should be removed");
}

/// Asserts the summary keeps why the saved state was discarded, and reports no resume.
fn assert_discarded(summary: &DownloadSummary, reason: &str) {
    let found = summary.discarded_state.as_deref().unwrap_or_default();
    assert!(found.contains(reason), "expected {reason:?}, got {found:?}");
    assert_eq!(summary.resumed_bytes, 0);
}

fn mtime_secs(output: &Path) -> u64 {
    std::fs::metadata(output)
        .unwrap()
        .modified()
        .unwrap()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

#[tokio::test]
async fn test_state_with_other_chunk_size_is_discarded() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: Some("\"v1\""),
            last_modified: None,
        },
    )
    .await;
    let dir = temp_dir("chunk_size").await;
    let output = dir.join("file.bin");
    // Partial file from a run with 20-byte chunks, first chunk marked done but not written.
    tokio::fs::write(&output, [b'X'; 45]).await.unwrap();
    write_state(&output, 20, "\"v1\"", &[true, false, false]).await;

    let summary = download(&mock, &output).await;
    assert_downloaded(&summary, &output, BODY).await;
    assert_discarded(&summary, "does not match");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// A run killed before its first save of a completed chunk leaves a state that marks nothing as
/// done: nothing is reused, so the next run is not a resume (issue #16).
#[tokio::test]
async fn test_state_with_no_completed_chunk_is_not_a_resume() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: Some("\"v1\""),
            last_modified: None,
        },
    )
    .await;
    let dir = temp_dir("no_chunk_done").await;
    let output = dir.join("file.bin");
    tokio::fs::write(&output, [0u8; 45]).await.unwrap();
    write_state(&output, 10, "\"v1\"", &[false; 5]).await;

    let summary = download(&mock, &output).await;
    assert_downloaded(&summary, &output, BODY).await;
    assert_eq!(summary.resumed_bytes, 0);
    assert_eq!(summary.discarded_state, None);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_state_without_partial_file_is_discarded() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: Some("\"v1\""),
            last_modified: None,
        },
    )
    .await;
    let dir = temp_dir("no_file").await;
    let output = dir.join("file.bin");
    // The partial file was deleted, its state was left behind.
    write_state(&output, 10, "\"v1\"", &[true, true, false, false, false]).await;

    let summary = download(&mock, &output).await;
    assert_downloaded(&summary, &output, BODY).await;
    assert_discarded(&summary, "missing or truncated");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_state_for_changed_remote_file_is_discarded() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY_V2,
            etag: Some("\"v2\""),
            last_modified: None,
        },
    )
    .await;
    let dir = temp_dir("remote_changed").await;
    let output = dir.join("file.bin");
    // First two chunks of version 1 on disk, the server now has version 2 (same size).
    tokio::fs::write(&output, BODY).await.unwrap();
    write_state(&output, 10, "\"v1\"", &[true, true, false, false, false]).await;

    let summary = download(&mock, &output).await;
    assert_downloaded(&summary, &output, BODY_V2).await;
    assert_discarded(&summary, "does not match");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_unreadable_state_is_discarded() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: None,
            last_modified: None,
        },
    )
    .await;
    let dir = temp_dir("unreadable").await;
    let output = dir.join("file.bin");
    tokio::fs::write(&output, [b'X'; 45]).await.unwrap();
    tokio::fs::write(state_path(&output), "{\"version\": 1, \"total_si")
        .await
        .unwrap();

    let summary = download(&mock, &output).await;
    assert_downloaded(&summary, &output, BODY).await;
    assert_discarded(&summary, "unreadable");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_file_changing_during_download_is_fetched_whole() {
    let mock = MockServer::start().await;
    // HEAD still describes version 1, GET already serves version 2.
    Mock::given(method("HEAD"))
        .and(path(ROUTE))
        .respond_with(FileServer {
            body: BODY,
            etag: Some("\"v1\""),
            last_modified: None,
        })
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path(ROUTE))
        .respond_with(FileServer {
            body: BODY_V2,
            etag: Some("\"v2\""),
            last_modified: None,
        })
        .mount(&mock)
        .await;
    let dir = temp_dir("if_range").await;
    let output = dir.join("file.bin");

    let summary = download(&mock, &output).await;
    assert_downloaded(&summary, &output, BODY_V2).await;
    let requests = mock.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .any(|r| r.headers.get("if-range").is_some_and(|v| v == "\"v1\"")),
        "segment requests should carry If-Range"
    );
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_downloaded_file_gets_server_time_and_is_skipped_next_time() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: None,
            last_modified: Some(LAST_MODIFIED),
        },
    )
    .await;
    let dir = temp_dir("mtime_skip").await;
    let output = dir.join("file.bin");

    let first = download(&mock, &output).await;
    assert_downloaded(&first, &output, BODY).await;
    assert_eq!(mtime_secs(&output), LAST_MODIFIED_SECS);

    let gets_before = count_gets(&mock).await;
    let second = download(&mock, &output).await;
    assert_eq!(second.status, DownloadStatus::Skipped, "{:?}", second.error);
    assert_eq!(count_gets(&mock).await, gets_before, "no GET when skipped");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_same_size_file_with_other_time_is_downloaded_again() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: None,
            last_modified: Some(LAST_MODIFIED),
        },
    )
    .await;
    let dir = temp_dir("mtime_differs").await;
    let output = dir.join("file.bin");
    // Same size, but written at another time than the server's Last-Modified.
    tokio::fs::write(&output, [b'X'; 45]).await.unwrap();
    std::fs::File::options()
        .write(true)
        .open(&output)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_secs(LAST_MODIFIED_SECS + 3600))
        .unwrap();

    let summary = download(&mock, &output).await;
    assert_downloaded(&summary, &output, BODY).await;
    assert_eq!(mtime_secs(&output), LAST_MODIFIED_SECS);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_without_last_modified_size_alone_decides() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: None,
            last_modified: None,
        },
    )
    .await;
    let dir = temp_dir("size_only").await;
    let output = dir.join("file.bin");
    tokio::fs::write(&output, [b'X'; 45]).await.unwrap();
    let before = SystemTime::now();

    let summary = download(&mock, &output).await;
    // Documented limit: without Last-Modified, a same-size file is taken as downloaded.
    assert_eq!(summary.status, DownloadStatus::Skipped);
    assert!(std::fs::metadata(&output).unwrap().modified().unwrap() <= before);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

async fn count_gets(mock: &MockServer) -> usize {
    mock.received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method.as_str() == "GET")
        .count()
}

#[tokio::test]
async fn test_resume_from_previous_run_is_reported() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: Some("\"v1\""),
            last_modified: None,
        },
    )
    .await;
    let dir = temp_dir("report_resumed").await;
    let output = dir.join("file.bin");
    // A previous run wrote the first two chunks, then stopped.
    let mut partial = BODY[..20].to_vec();
    partial.resize(BODY.len(), b'X');
    tokio::fs::write(&output, &partial).await.unwrap();
    write_state(&output, 10, "\"v1\"", &[true, true, false, false, false]).await;

    let summary = download(&mock, &output).await;

    assert_eq!(
        summary.status,
        DownloadStatus::Resumed,
        "{:?}",
        summary.error
    );
    assert_eq!(summary.resumed_bytes, 20);
    assert_eq!(summary.discarded_state, None);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    assert!(
        !state_path(&output).exists(),
        "state file should be removed"
    );
    // Only the three missing chunks were requested.
    let ranges = mock
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.headers.get("range").is_some())
        .count();
    assert_eq!(ranges, 3);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_other_last_modified_restarts_and_reports_why() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: None,
            last_modified: Some(LAST_MODIFIED),
        },
    )
    .await;
    let dir = temp_dir("report_discarded").await;
    let output = dir.join("file.bin");
    tokio::fs::write(&output, BODY).await.unwrap();
    // State saved when the remote file had another date.
    let state = serde_json::json!({
        "version": 1,
        "total_size": BODY.len(),
        "chunk_size": 10,
        "remote": { "etag": null, "last_modified": "Tue, 20 Oct 2015 07:28:00 GMT" },
        "chunks_completed": [true, true, false, false, false],
    });
    tokio::fs::write(state_path(&output), state.to_string())
        .await
        .unwrap();

    let summary = download(&mock, &output).await;

    assert_downloaded(&summary, &output, BODY).await;
    assert_discarded(&summary, "does not match");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_retry_within_a_session_is_not_a_resume() {
    let mock = MockServer::start().await;
    // The third chunk fails once: the first attempt stops, the retry reloads the state the
    // first attempt saved.
    Mock::given(method("GET"))
        .and(path(ROUTE))
        .and(header("range", "bytes=20-29"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&mock)
        .await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: Some("\"v1\""),
            last_modified: None,
        },
    )
    .await;
    let dir = temp_dir("report_retry").await;
    let output = dir.join("file.bin");

    let session = SessionBuilder::new()
        .chunk_size(10)
        .retries(1)
        .retry_wait(Duration::ZERO)
        // Save after every chunk, so the retry finds chunks marked as done.
        .save_state_interval(Duration::ZERO)
        .build()
        .unwrap();
    let summary = session
        .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
        .await
        .unwrap();

    assert_downloaded(&summary, &output, BODY).await;
    assert_eq!(summary.retries, 1);
    assert_eq!(summary.resumed_bytes, 0);
    assert_eq!(summary.discarded_state, None);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[test]
fn test_speed_counts_only_downloaded_bytes_and_old_json_still_reads() {
    let mib = 1024 * 1024;
    let summary = DownloadSummary {
        url: "http://example.com/file.bin".to_string(),
        file_path: PathBuf::from("file.bin"),
        total_size: Some(100 * mib),
        duration: Duration::from_secs(1),
        status: DownloadStatus::Resumed,
        verified: false,
        retries: 0,
        resumed_bytes: 50 * mib,
        discarded_state: None,
        error: None,
    };
    let report = summary.to_string();
    assert!(report.contains("Speed:  50.00 MiB/s"), "{report}");

    // A summary written before these fields existed.
    let old = r#"{"file_path":"f","size":3,"duration_ms":5,"status":"Downloaded","verified":false,"retries":0}"#;
    let parsed: DownloadSummary = serde_json::from_str(old).unwrap();
    assert_eq!(parsed.resumed_bytes, 0);
    assert_eq!(parsed.discarded_state, None);
    assert_eq!(parsed.url, "");
}

/// Starts a download from `first`, which fails on the third chunk (the first two are saved),
/// then runs it again from `second`, another server, and returns that second summary.
async fn fail_on_first_then_download_from(
    first: &MockServer,
    second: &MockServer,
    output: &Path,
) -> DownloadSummary {
    let session = |retries| {
        SessionBuilder::new()
            .chunk_size(10)
            .global_max_connections(1)
            .retries(retries)
            .save_state_interval(Duration::from_secs(3600))
            .build()
            .unwrap()
    };
    let failed = session(0)
        .download(
            format!("{}{}", first.uri(), ROUTE),
            Some(output.to_path_buf()),
        )
        .await
        .unwrap();
    assert_eq!(failed.status, DownloadStatus::Failed);
    assert!(state_path(output).exists());
    session(0)
        .download(
            format!("{}{}", second.uri(), ROUTE),
            Some(output.to_path_buf()),
        )
        .await
        .unwrap()
}

/// Mounts the file on `mock` with a 500 on its third chunk.
async fn mount_failing_third_chunk(mock: &MockServer, server: FileServer) {
    Mock::given(method("GET"))
        .and(path(ROUTE))
        .and(header("range", "bytes=20-29"))
        .respond_with(ResponseTemplate::new(500))
        .with_priority(1)
        .mount(mock)
        .await;
    mount(mock, server).await;
}

#[tokio::test]
async fn test_resume_on_a_mirror_with_the_same_last_modified() {
    // The same file on two servers: one sends an ETag, the other none, as dumps.wikimedia.org
    // and its mirrors do. Same size and Last-Modified: the second resumes the first's chunks,
    // with its own validator in If-Range (the file server answers 200 to a foreign one).
    let first = MockServer::start().await;
    mount_failing_third_chunk(
        &first,
        FileServer {
            body: BODY,
            etag: Some("\"6b105896-2d\""),
            last_modified: Some(LAST_MODIFIED),
        },
    )
    .await;
    let second = MockServer::start().await;
    mount(
        &second,
        FileServer {
            body: BODY,
            etag: None,
            last_modified: Some(LAST_MODIFIED),
        },
    )
    .await;
    let dir = temp_dir("mirror_same_time").await;
    let output = dir.join("file.bin");

    let summary = fail_on_first_then_download_from(&first, &second, &output).await;

    assert_eq!(
        summary.status,
        DownloadStatus::Resumed,
        "{:?}",
        summary.error
    );
    assert_eq!(summary.resumed_bytes, 20);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    assert!(!state_path(&output).exists());
    let requested: Vec<String> = second
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter_map(|r| {
            r.headers
                .get("range")
                .map(|v| v.to_str().unwrap().to_string())
        })
        .collect();
    assert!(
        !requested.contains(&"bytes=0-9".to_string()),
        "{requested:?}"
    );
    assert!(
        !requested.contains(&"bytes=10-19".to_string()),
        "{requested:?}"
    );
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_no_resume_on_a_mirror_with_another_last_modified() {
    let first = MockServer::start().await;
    mount_failing_third_chunk(
        &first,
        FileServer {
            body: BODY,
            etag: None,
            last_modified: Some(LAST_MODIFIED),
        },
    )
    .await;
    let second = MockServer::start().await;
    mount(
        &second,
        FileServer {
            body: BODY_V2,
            etag: None,
            last_modified: Some("Thu, 22 Oct 2015 07:28:00 GMT"),
        },
    )
    .await;
    let dir = temp_dir("mirror_other_time").await;
    let output = dir.join("file.bin");

    let summary = fail_on_first_then_download_from(&first, &second, &output).await;

    assert_downloaded(&summary, &output, BODY_V2).await;
    assert_discarded(&summary, "does not match");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_no_resume_on_a_mirror_without_last_modified() {
    let first = MockServer::start().await;
    mount_failing_third_chunk(
        &first,
        FileServer {
            body: BODY,
            etag: Some("\"v1\""),
            last_modified: None,
        },
    )
    .await;
    let second = MockServer::start().await;
    mount(
        &second,
        FileServer {
            body: BODY_V2,
            etag: Some("\"v1\""),
            last_modified: None,
        },
    )
    .await;
    let dir = temp_dir("mirror_no_time").await;
    let output = dir.join("file.bin");

    // Even an identical ETag says nothing on another server.
    let summary = fail_on_first_then_download_from(&first, &second, &output).await;

    assert_downloaded(&summary, &output, BODY_V2).await;
    assert_discarded(&summary, "does not match");
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// A process killed while it saves its state leaves the temporary file of the save (issue #37).
#[tokio::test]
async fn test_temporary_file_of_a_killed_save_is_removed() {
    let mock = MockServer::start().await;
    mount(
        &mock,
        FileServer {
            body: BODY,
            etag: None,
            last_modified: None,
        },
    )
    .await;
    // Segmented, then in a single stream: neither leaves anything but the file.
    for chunk_size in [10, 1000] {
        let dir = temp_dir("killed_save").await;
        let output = dir.join("file.bin");
        std::fs::write(dir.join("file.bin.riprendi.tmp"), "{\"vers").unwrap();
        let summary = SessionBuilder::new()
            .chunk_size(chunk_size)
            .retries(0)
            .build()
            .unwrap()
            .download(format!("{}{}", mock.uri(), ROUTE), Some(output.clone()))
            .await
            .unwrap();
        assert_downloaded(&summary, &output, BODY).await;
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, ["file.bin"], "chunk size {chunk_size}");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
