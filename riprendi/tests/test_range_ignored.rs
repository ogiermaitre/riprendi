//! Segment responses must be 206 with exactly the requested bytes (issue #3).

use riprendi::{DownloadStatus, DownloadSummary, SessionBuilder};
use std::path::{Path, PathBuf};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// 45 bytes: with 10-byte chunks, the download is split into 5 segments.
const BODY: &str = "0123456789abcdefghijABCDEFGHIJklmnopqrst!@#$%";

/// A fresh, empty directory under the system temp dir, unique to `name`.
async fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_range_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir
}

/// Downloads `url` into `output` with 10-byte chunks and no retries.
async fn download(url: String, output: &Path) -> DownloadSummary {
    let session = SessionBuilder::new()
        .chunk_size(10)
        .retries(0)
        .build()
        .expect("Failed to build session");
    let (summary, _) = session
        .download(url, Some(output.to_path_buf()))
        .await
        .expect("execute should return a summary");
    summary
}

/// HEAD advertises the size and range support, so the segmented strategy is chosen.
async fn mount_head(server: &MockServer, route: &str) {
    Mock::given(method("HEAD"))
        .and(path(route))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Length", BODY.len().to_string())
                .insert_header("Accept-Ranges", "bytes"),
        )
        .mount(server)
        .await;
}

#[tokio::test]
async fn test_server_ignoring_range_falls_back_to_single_stream() {
    let server = MockServer::start().await;
    mount_head(&server, "/file.bin").await;
    // Every GET, ranged or not, gets the whole file with 200.
    Mock::given(method("GET"))
        .and(path("/file.bin"))
        .respond_with(ResponseTemplate::new(200).set_body_string(BODY))
        .mount(&server)
        .await;

    let dir = temp_dir("ignored").await;
    let output = dir.join("file.bin");
    let summary = download(format!("{}/file.bin", server.uri()), &output).await;

    assert_eq!(
        summary.status,
        DownloadStatus::Downloaded,
        "{:?}",
        summary.error
    );
    let content = tokio::fs::read_to_string(&output).await.unwrap();
    assert_eq!(content, BODY);
    assert!(
        !dir.join("file.bin.riprendi").exists(),
        "state file should be removed"
    );

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_short_segment_fails() {
    let server = MockServer::start().await;
    mount_head(&server, "/short.bin").await;
    // Segments answer correctly, except the second one which is 3 bytes short.
    for i in 0..5 {
        let start = i * 10;
        let end = (start + 9).min(BODY.len() - 1);
        let body = if i == 1 {
            &BODY[start..end - 2]
        } else {
            &BODY[start..=end]
        };
        Mock::given(method("GET"))
            .and(path("/short.bin"))
            .and(header("Range", format!("bytes={start}-{end}").as_str()))
            .respond_with(ResponseTemplate::new(206).set_body_string(body))
            .mount(&server)
            .await;
    }

    let dir = temp_dir("short").await;
    let output = dir.join("short.bin");
    let summary = download(format!("{}/short.bin", server.uri()), &output).await;

    assert_eq!(summary.status, DownloadStatus::Failed);
    let err = summary.error.unwrap();
    assert!(err.contains("Segment 1 incomplete"), "{err}");

    let _ = tokio::fs::remove_dir_all(&dir).await;
}
