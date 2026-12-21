//! `max_concurrent_downloads`: the downloads of a batch run a few at a time, in order, instead
//! of all progressing together.

use riprendi::{DownloadStatus, SessionBuilder};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// 45 bytes: with 10-byte chunks, each file is split into 5 segments.
const BODY: &[u8] = b"0123456789abcdefghijABCDEFGHIJklmnopqrst!@#$%";

/// Serves `BODY` at any path, with ranges, and records when each GET of each path arrived.
/// The first GET of `fail_once`, if set, gets a 500.
#[derive(Clone, Default)]
struct RecordingServer {
    gets: Arc<Mutex<Vec<(String, Instant)>>>,
    fail_once: Option<&'static str>,
}

impl Respond for RecordingServer {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let response = |status: u16, body: &[u8]| {
            ResponseTemplate::new(status)
                .insert_header("Accept-Ranges", "bytes")
                .insert_header("Content-Length", body.len().to_string())
                .set_body_bytes(body.to_vec())
                .set_delay(Duration::from_millis(5))
        };
        if request.method.as_str() == "HEAD" {
            return response(200, &[]).insert_header("Content-Length", BODY.len().to_string());
        }
        let path = request.url.path().to_string();
        let first = {
            let mut gets = self.gets.lock().unwrap();
            let first = !gets.iter().any(|(p, _)| *p == path);
            gets.push((path.clone(), Instant::now()));
            first
        };
        if first && self.fail_once == Some(path.as_str()) {
            return ResponseTemplate::new(500);
        }
        let range = request
            .headers
            .get("range")
            .and_then(|v| v.to_str().ok())
            .and_then(|r| r.strip_prefix("bytes="))
            .unwrap();
        let (start, end) = range.split_once('-').unwrap();
        let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
        response(206, &BODY[start..=end])
    }
}

/// Downloads 4 files with 2 connections and the given limit, and returns, per file in the
/// order of the batch, the time of its first and last GET.
async fn first_and_last_gets(
    max_concurrent_downloads: usize,
    fail_once: Option<&'static str>,
) -> Vec<(Instant, Instant)> {
    let mock = MockServer::start().await;
    let server = RecordingServer {
        fail_once,
        ..Default::default()
    };
    Mock::given(wiremock::matchers::any())
        .respond_with(server.clone())
        .mount(&mock)
        .await;
    let dir = std::env::temp_dir().join(format!(
        "riprendi_concurrent_{max_concurrent_downloads}_{}",
        fail_once.is_some()
    ));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let session = SessionBuilder::new()
        .chunk_size(10)
        .global_max_connections(2)
        .max_concurrent_downloads(max_concurrent_downloads)
        .retry_wait(Duration::from_millis(100))
        .build()
        .unwrap();
    let names = ["a", "b", "c", "d"];
    let jobs: Vec<(String, Option<PathBuf>)> = names
        .iter()
        .map(|n| (format!("{}/{n}.bin", mock.uri()), Some(dir.join(n))))
        .collect();

    for result in session.download_all(jobs).await {
        assert_eq!(result.unwrap().status, DownloadStatus::Downloaded);
    }
    let gets = server.gets.lock().unwrap().clone();
    let _ = tokio::fs::remove_dir_all(&dir).await;
    names
        .iter()
        .map(|n| {
            let times: Vec<Instant> = gets
                .iter()
                .filter(|(p, _)| *p == format!("/{n}.bin"))
                .map(|(_, t)| *t)
                .collect();
            (*times.iter().min().unwrap(), *times.iter().max().unwrap())
        })
        .collect()
}

#[tokio::test]
async fn test_one_download_at_a_time_completes_files_in_order() {
    let spans = first_and_last_gets(1, None).await;
    for pair in spans.windows(2) {
        assert!(
            pair[0].1 <= pair[1].0,
            "a file started before the previous one ended: {spans:?}"
        );
    }
}

#[tokio::test]
async fn test_without_a_limit_files_progress_together() {
    let spans = first_and_last_gets(0, None).await;
    let overlapping = spans.windows(2).any(|pair| pair[1].0 < pair[0].1);
    assert!(overlapping, "{spans:?}");
}

#[tokio::test]
async fn test_a_download_keeps_its_place_while_it_waits_to_retry() {
    // The first file fails once: during its wait, the next file must not start, or a batch
    // with failures would leave more partial files than the limit.
    let spans = first_and_last_gets(1, Some("/a.bin")).await;
    for pair in spans.windows(2) {
        assert!(
            pair[0].1 <= pair[1].0,
            "a file started before the previous one ended: {spans:?}"
        );
    }
}
