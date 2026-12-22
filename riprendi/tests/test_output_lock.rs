//! Two downloads of the same file at the same time (issue #38). The lock belongs to the open
//! file, not to the process, so two sessions stand for two processes here.

use riprendi::{DownloadStatus, Session, SessionBuilder};
use std::path::PathBuf;
use std::time::Duration;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const BODY: &str = "0123456789";

async fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_output_lock_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir
}

fn session() -> Session {
    SessionBuilder::new()
        .retries(1)
        .retry_wait(Duration::from_millis(300))
        .build()
        .unwrap()
}

fn files(dir: &PathBuf) -> Vec<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// The first download fails once: the second one comes during its wait, when no request is in
/// flight, and must still be refused.
#[tokio::test]
async fn test_a_second_download_of_the_same_file_fails_at_once() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/f"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(path("/f"))
        .respond_with(ResponseTemplate::new(200).set_body_string(BODY))
        .mount(&server)
        .await;
    let dir = temp_dir("second").await;
    let (url, output) = (format!("{}/f", server.uri()), dir.join("f"));

    let (first, second) = (session(), session());
    let (first, second) = tokio::join!(first.download(url.clone(), Some(output.clone())), async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        second.download(url.clone(), Some(output.clone())).await
    });
    let (first, second) = (first.unwrap(), second.unwrap());

    assert_eq!(second.status, DownloadStatus::Failed);
    assert_eq!(second.retries, 0);
    let error = second.error.unwrap();
    assert!(error.contains("another download"), "{error}");
    assert_eq!(
        first.status,
        DownloadStatus::Downloaded,
        "{:?}",
        first.error
    );
    assert_eq!(first.retries, 1);
    assert_eq!(std::fs::read_to_string(&output).unwrap(), BODY);
    assert_eq!(files(&dir), ["f"], "no lock file is left");

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_a_lock_file_left_by_a_killed_process_is_removed() {
    let server = MockServer::start().await;
    Mock::given(path("/f"))
        .respond_with(ResponseTemplate::new(200).set_body_string(BODY))
        .mount(&server)
        .await;
    let dir = temp_dir("left").await;
    std::fs::write(dir.join("f.riprendi.lock"), "").unwrap();

    let summary = session()
        .download(format!("{}/f", server.uri()), Some(dir.join("f")))
        .await
        .unwrap();

    assert_eq!(summary.status, DownloadStatus::Downloaded);
    assert_eq!(files(&dir), ["f"]);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}
