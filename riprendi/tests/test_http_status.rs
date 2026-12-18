//! HTTP error statuses must fail the job and leave the disk untouched (issue #2).

use riprendi::{DownloadStatus, DownloadSummary, SessionBuilder};
use std::path::{Path, PathBuf};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ERROR_PAGE: &str = "<html><body>404 Not Found</body></html>";

/// A fresh, empty directory under the system temp dir, unique to `name`.
async fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_http_status_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir
}

/// Downloads `url` into `output` with no retries, and returns the summary.
async fn download(url: String, output: &Path) -> DownloadSummary {
    let session = SessionBuilder::new()
        .retries(0)
        .build()
        .expect("Failed to build session");
    let (summary, _) = session
        .download(url, Some(output.to_path_buf()))
        .await
        .expect("execute should return a summary");
    summary
}

/// Mounts `status` with the error page as body (and its Content-Length) for `verb` on `route`.
async fn mount_error(server: &MockServer, verb: &str, route: &str, status: u16) {
    Mock::given(method(verb))
        .and(path(route))
        .respond_with(
            ResponseTemplate::new(status)
                .insert_header("Content-Length", ERROR_PAGE.len().to_string())
                .set_body_string(ERROR_PAGE),
        )
        .mount(server)
        .await;
}

#[tokio::test]
async fn test_404_on_head_and_get_fails_without_creating_file() {
    let server = MockServer::start().await;
    mount_error(&server, "HEAD", "/missing.bin", 404).await;
    mount_error(&server, "GET", "/missing.bin", 404).await;

    let dir = temp_dir("404_both").await;
    let output = dir.join("missing.bin");
    let summary = download(format!("{}/missing.bin", server.uri()), &output).await;

    assert_eq!(summary.status, DownloadStatus::Failed);
    assert!(summary.error.unwrap().contains("404"));
    assert!(!output.exists(), "no file should be created on 404");

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_404_on_get_only_fails() {
    let server = MockServer::start().await;
    // HEAD claims success with a size, GET then fails.
    Mock::given(method("HEAD"))
        .and(path("/flaky.bin"))
        .respond_with(ResponseTemplate::new(200).insert_header("Content-Length", "10"))
        .mount(&server)
        .await;
    mount_error(&server, "GET", "/flaky.bin", 404).await;

    let dir = temp_dir("404_get").await;
    let output = dir.join("flaky.bin");
    let summary = download(format!("{}/flaky.bin", server.uri()), &output).await;

    assert_eq!(summary.status, DownloadStatus::Failed);
    assert!(summary.error.unwrap().contains("404"));
    assert!(!output.exists(), "no file should be created on 404");

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_404_keeps_existing_file() {
    let server = MockServer::start().await;
    mount_error(&server, "HEAD", "/gone.bin", 404).await;
    mount_error(&server, "GET", "/gone.bin", 404).await;

    let dir = temp_dir("404_existing").await;
    let output = dir.join("gone.bin");
    tokio::fs::write(&output, b"previous content")
        .await
        .unwrap();

    let summary = download(format!("{}/gone.bin", server.uri()), &output).await;

    assert_eq!(summary.status, DownloadStatus::Failed);
    let content = tokio::fs::read(&output).await.unwrap();
    assert_eq!(
        content, b"previous content",
        "existing file must not be truncated"
    );

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_head_not_allowed_falls_back_to_get() {
    let server = MockServer::start().await;
    let body = "actual file content";
    mount_error(&server, "HEAD", "/nohead.txt", 405).await;
    Mock::given(method("GET"))
        .and(path("/nohead.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(&server)
        .await;

    let dir = temp_dir("head_405").await;
    let output = dir.join("nohead.txt");
    let summary = download(format!("{}/nohead.txt", server.uri()), &output).await;

    assert_eq!(summary.status, DownloadStatus::Downloaded);
    // The error page's Content-Length from HEAD must not be used for the length check.
    assert_eq!(summary.total_size, None);
    let content = tokio::fs::read_to_string(&output).await.unwrap();
    assert_eq!(content, body);

    let _ = tokio::fs::remove_dir_all(&dir).await;
}
