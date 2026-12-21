use async_compression::tokio::write::BzEncoder;
use riprendi::{Bz2Verifier, DownloadJobBuilder, DownloadSummary, SessionBuilder};
// use serde::Serialize;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn compress_bz2(data: &[u8]) -> Vec<u8> {
    let mut encoder = BzEncoder::new(Vec::new());
    encoder.write_all(data).await.unwrap();
    encoder.shutdown().await.unwrap();
    encoder.into_inner()
}

#[tokio::test]
async fn test_multiple_jobs_custom_output_bz2_json_log_with_failure() {
    // 1. Setup Mock Server
    let mock_server = MockServer::start().await;

    let content1 = "File 1 content: This should be compressed with bzip2.";
    let content2 = "File 2 content: Another file compressed with bzip2.";
    let content3 = "File 3 content: INVALID BZIP2 CONTENT!!!";

    let bz2_content1 = compress_bz2(content1.as_bytes()).await;
    let bz2_content2 = compress_bz2(content2.as_bytes()).await;
    let raw_content3 = content3.as_bytes().to_vec();

    // Mock File 1
    Mock::given(method("GET"))
        .and(path("/file1.bz2"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(bz2_content1.clone()))
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path("/file1.bz2"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Length", bz2_content1.len().to_string()),
        )
        .mount(&mock_server)
        .await;

    // Mock File 2
    Mock::given(method("GET"))
        .and(path("/file2.bz2"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(bz2_content2.clone()))
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path("/file2.bz2"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Length", bz2_content2.len().to_string()),
        )
        .mount(&mock_server)
        .await;

    // Mock File 3 (Corrupted)
    Mock::given(method("GET"))
        .and(path("/file3.bz2"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(raw_content3.clone()))
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path("/file3.bz2"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Length", raw_content3.len().to_string()),
        )
        .mount(&mock_server)
        .await;

    // 2. Setup Session
    let session = SessionBuilder::new()
        .global_max_connections(3)
        .retries(2)
        .retry_wait(std::time::Duration::ZERO)
        .build()
        .expect("Failed to build session");

    // 3. Prepare Jobs with Custom Output Paths
    let output_dir = std::env::temp_dir().join("riprendi_json_test");
    if output_dir.exists() {
        tokio::fs::remove_dir_all(&output_dir).await.unwrap();
    }
    tokio::fs::create_dir_all(&output_dir).await.unwrap();

    let output1 = output_dir.join("custom_out_1.bz2");
    let output2 = output_dir.join("custom_out_2.bz2");
    let output3 = output_dir.join("custom_out_3.bz2");

    let url1 = format!("{}/file1.bz2", mock_server.uri());
    let url2 = format!("{}/file2.bz2", mock_server.uri());
    let url3 = format!("{}/file3.bz2", mock_server.uri());

    let jobs = vec![
        DownloadJobBuilder::new(url1)
            .output_path(output1.clone())
            .add_verifier(Arc::new(Bz2Verifier::new()))
            .build(),
        DownloadJobBuilder::new(url2)
            .output_path(output2.clone())
            .add_verifier(Arc::new(Bz2Verifier::new()))
            .build(),
        DownloadJobBuilder::new(url3)
            .output_path(output3.clone())
            .add_verifier(Arc::new(Bz2Verifier::new()))
            .build(),
    ];

    // 4. Execute
    let results = session.execute_all(jobs).await;

    // 5. Construct JSON Log AND Verify Failure
    let mut summaries: Vec<DownloadSummary> = Vec::new();

    for result in results {
        let summary = result.expect("Should not fail thanks to retry catching");
        summaries.push(summary);
    }

    assert_eq!(
        summaries.len(),
        3,
        "Should have 3 results (2 successes, 1 failure)"
    );

    let failed_job = summaries
        .iter()
        .find(|s| s.status == riprendi::DownloadStatus::Failed)
        .expect("Should have one failed job");
    assert!(
        failed_job
            .error
            .as_ref()
            .unwrap()
            .contains("Custom verification"),
        "Error message should mention verification failure"
    );
    // A file that fails its checks is downloaded again once, whatever `retries` allows.
    assert_eq!(
        failed_job.retries, 1,
        "a verification failure is retried once"
    );

    let successful_jobs: Vec<&DownloadSummary> = summaries
        .iter()
        .filter(|s| s.status == riprendi::DownloadStatus::Downloaded)
        .collect();
    assert_eq!(
        successful_jobs.len(),
        2,
        "Should have 2 successful downloads"
    );

    assert_eq!(
        successful_jobs.len(),
        2,
        "Should have 2 successful downloads"
    );

    // Assert retries are 0 for the successful ones in this test (no transient failure simulated here)
    for s in successful_jobs {
        assert_eq!(s.retries, 0);
    }

    let session_log = riprendi::SessionLog::new(summaries);

    // 6. Output JSON to file and verify
    let log_path = output_dir.join("session_log.json");
    session_log
        .save_to_file(&log_path)
        .await
        .expect("Failed to save log file");

    assert!(log_path.exists());
    let saved_content = tokio::fs::read_to_string(&log_path).await.unwrap();
    println!("Saved Session Log JSON:\n{}", saved_content);

    // Verify it parses back
    let _parsed: riprendi::SessionLog =
        serde_json::from_str(&saved_content).expect("Failed to parse saved log");

    // Cleanup
    tokio::fs::remove_dir_all(&output_dir).await.unwrap();
}
