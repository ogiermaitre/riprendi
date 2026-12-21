//! Jobs of one batch that write to the same file must not run concurrently (issue #7).

use riprendi::{DownloadJobBuilder, DownloadStatus, DownloadSummary, SessionBuilder};
use std::path::PathBuf;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// A fresh, empty directory under the system temp dir, unique to `name`.
async fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_batch_collisions_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir
}

/// Serves `body` on `route` (HEAD and GET), expecting exactly `calls` GET requests.
async fn serve(server: &MockServer, route: &str, body: &str, calls: u64) {
    Mock::given(method("HEAD"))
        .and(path(route))
        .respond_with(
            ResponseTemplate::new(200).insert_header("Content-Length", body.len().to_string()),
        )
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path(route))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .expect(calls)
        .mount(server)
        .await;
}

fn summaries(results: Vec<anyhow::Result<DownloadSummary>>) -> Vec<DownloadSummary> {
    results
        .into_iter()
        .map(|r| r.expect("execute_all should return a summary"))
        .collect()
}

#[tokio::test]
async fn test_same_file_name_on_two_mirrors_runs_only_the_first() {
    let server = MockServer::start().await;
    serve(&server, "/mirror1/data.bin", "from mirror 1", 1).await;
    // The second mirror must never be asked for the body.
    serve(&server, "/mirror2/data.bin", "from mirror 2", 0).await;

    let dir = temp_dir("mirrors").await;
    let first_url = format!("{}/mirror1/data.bin", server.uri());
    let jobs = vec![
        DownloadJobBuilder::new(&first_url).output_dir(&dir).build(),
        DownloadJobBuilder::new(format!("{}/mirror2/data.bin", server.uri()))
            .output_dir(&dir)
            .build(),
    ];

    let session = SessionBuilder::new().retries(0).build().unwrap();
    let results = summaries(session.execute_all(jobs).await);

    assert_eq!(results[0].status, DownloadStatus::Downloaded);
    assert_eq!(results[1].status, DownloadStatus::Failed);
    assert_eq!(results[1].file_path, dir.join("data.bin"));
    let error = results[1].error.as_deref().unwrap();
    assert!(error.contains("already used by"), "{error}");
    assert!(error.contains(&first_url), "{error}");
    assert_eq!(
        tokio::fs::read_to_string(dir.join("data.bin"))
            .await
            .unwrap(),
        "from mirror 1"
    );

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_download_all_detects_paths_written_differently() {
    let server = MockServer::start().await;
    serve(&server, "/a.bin", "aaa", 1).await;
    serve(&server, "/b.bin", "bbb", 1).await;

    let dir = temp_dir("paths").await;
    let url_a = format!("{}/a.bin", server.uri());
    let url_b = format!("{}/b.bin", server.uri());
    let jobs = vec![
        (url_a.clone(), Some(dir.join("out.bin"))),
        // Same file as the first one, written with a `.` component.
        (url_b.clone(), Some(dir.join(".").join("out.bin"))),
        // The same URL twice is a collision too.
        (url_a.clone(), Some(dir.join("out.bin"))),
        // A different path runs normally.
        (url_b, Some(dir.join("other.bin"))),
    ];

    let session = SessionBuilder::new().retries(0).build().unwrap();
    let results = summaries(session.download_all(jobs).await);

    let statuses: Vec<_> = results.iter().map(|s| s.status.clone()).collect();
    assert_eq!(
        statuses,
        vec![
            DownloadStatus::Downloaded,
            DownloadStatus::Failed,
            DownloadStatus::Failed,
            DownloadStatus::Downloaded,
        ]
    );
    for failed in &results[1..3] {
        assert!(failed.error.as_deref().unwrap().contains(&url_a));
    }
    assert_eq!(
        tokio::fs::read_to_string(dir.join("out.bin"))
            .await
            .unwrap(),
        "aaa"
    );
    assert_eq!(
        tokio::fs::read_to_string(dir.join("other.bin"))
            .await
            .unwrap(),
        "bbb"
    );

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_download_stream_checks_collisions_and_names_each_url() {
    use futures::StreamExt;

    let server = MockServer::start().await;
    serve(&server, "/mirror1/data.bin", "from mirror 1", 1).await;
    serve(&server, "/mirror2/data.bin", "from mirror 2", 0).await;
    serve(&server, "/other.bin", "other", 1).await;

    let dir = temp_dir("stream").await;
    let first_url = format!("{}/mirror1/data.bin", server.uri());
    let second_url = format!("{}/mirror2/data.bin", server.uri());
    let other_url = format!("{}/other.bin", server.uri());
    let jobs = vec![
        (first_url.clone(), Some(dir.join("data.bin"))),
        (second_url.clone(), Some(dir.join("data.bin"))),
        (other_url.clone(), Some(dir.join("other.bin"))),
    ];

    let session = SessionBuilder::new().retries(0).build().unwrap();
    let results: Vec<_> = session.download_stream(jobs).collect().await;
    let mut results = summaries(results);
    results.sort_by(|a, b| a.url.cmp(&b.url));

    let urls: Vec<&str> = results.iter().map(|s| s.url.as_str()).collect();
    assert_eq!(urls, [&first_url, &second_url, &other_url]);
    assert_eq!(results[0].status, DownloadStatus::Downloaded);
    assert_eq!(results[1].status, DownloadStatus::Failed);
    let error = results[1].error.as_deref().unwrap();
    assert!(error.contains(&first_url), "{error}");
    assert_eq!(results[2].status, DownloadStatus::Downloaded);

    let _ = tokio::fs::remove_dir_all(&dir).await;
}
