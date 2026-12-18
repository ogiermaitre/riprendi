//! Output file names come from the URL path, not its query string (issue #7).

use riprendi::{DownloadJobBuilder, DownloadStatus, SessionBuilder};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const BODY: &str = "some data";

#[tokio::test]
async fn test_query_string_is_not_part_of_the_file_name() {
    let server = MockServer::start().await;
    Mock::given(method("HEAD"))
        .and(path("/data.bin"))
        .respond_with(
            ResponseTemplate::new(200).insert_header("Content-Length", BODY.len().to_string()),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/data.bin"))
        .respond_with(ResponseTemplate::new(200).set_body_string(BODY))
        .mount(&server)
        .await;

    let dir = std::env::temp_dir().join("riprendi_file_names_query");
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();

    let job = DownloadJobBuilder::new(format!("{}/data.bin?token=secret#frag", server.uri()))
        .output_dir(&dir)
        .build();
    assert_eq!(
        job.output_path.as_deref(),
        Some(dir.join("data.bin").as_path())
    );

    let session = SessionBuilder::new()
        .retries(0)
        .build()
        .expect("Failed to build session");
    let (summary, _) = session
        .execute(job)
        .await
        .expect("execute should return a summary");

    assert_eq!(
        summary.status,
        DownloadStatus::Downloaded,
        "{:?}",
        summary.error
    );
    assert_eq!(summary.file_path, dir.join("data.bin"));
    assert_eq!(
        tokio::fs::read_to_string(dir.join("data.bin"))
            .await
            .unwrap(),
        BODY
    );

    let _ = tokio::fs::remove_dir_all(&dir).await;
}
