use async_compression::tokio::write::GzipEncoder;
use reprise::{DownloadJobBuilder, DownloadStatus, GzVerifier, SessionBuilder, Verifier};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn test_verify_valid_gz() {
    let dir = std::env::temp_dir().join("reprise_verify_tests_valid");
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let file_path = dir.join("valid.gz");

    // Create a valid gzip file
    let file = tokio::fs::File::create(&file_path).await.unwrap();
    let mut encoder = GzipEncoder::new(file);
    encoder.write_all(b"Hello world").await.unwrap();
    encoder.shutdown().await.unwrap();

    let verifier = GzVerifier::new();
    let result = verifier.verify(&file_path, None).await;

    assert!(result.is_ok());
    assert!(result.unwrap());

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_verify_invalid_gz() {
    let dir = std::env::temp_dir().join("reprise_verify_tests_invalid");
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let file_path = dir.join("invalid.gz");

    // Create an invalid gzip file (just random text)
    let mut file = tokio::fs::File::create(&file_path).await.unwrap();
    file.write_all(b"This is not a gzip file").await.unwrap();

    let verifier = GzVerifier::new();
    let result = verifier.verify(&file_path, None).await;

    // Result should be Ok(false) because it's a verification failure, not a system error
    assert!(result.is_ok());
    assert!(!result.unwrap());

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_download_dummy_gz_valid() {
    // 1. Setup Mock Server
    let mock_server = MockServer::start().await;
    let file_path = "/valid.gz";

    // Create valid gzip content manually
    let mut gz_encoder = GzipEncoder::new(Vec::new());
    gz_encoder.write_all(b"Hello from Mock").await.unwrap();
    gz_encoder.shutdown().await.unwrap();
    let valid_gz_bytes = gz_encoder.into_inner();

    Mock::given(method("GET"))
        .and(path(file_path))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(valid_gz_bytes))
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path(file_path))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock_server)
        .await;

    // 2. Setup Session
    let session = SessionBuilder::new()
        .build()
        .expect("Failed to build session");

    // 3. Setup Job with Verifier
    let output_dir = std::env::temp_dir().join("reprise_verify_integration_valid");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let output_file = output_dir.join("valid.gz");

    let job = DownloadJobBuilder::new(format!("{}{}", mock_server.uri(), file_path))
        .output_path(output_file.clone())
        .add_verifier(Arc::new(GzVerifier::new()))
        .build();

    // 4. Execute
    let result = session.execute(job).await;

    assert!(result.is_ok());

    // Cleanup
    let _ = tokio::fs::remove_dir_all(&output_dir).await;
}

#[tokio::test]
async fn test_download_dummy_gz_invalid() {
    // 1. Setup Mock Server
    let mock_server = MockServer::start().await;
    let file_path = "/invalid.gz";

    Mock::given(method("GET"))
        .and(path(file_path))
        .respond_with(ResponseTemplate::new(200).set_body_string("Not a gzip file"))
        .mount(&mock_server)
        .await;

    Mock::given(method("HEAD"))
        .and(path(file_path))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock_server)
        .await;

    // 2. Setup Session
    let session = SessionBuilder::new()
        .build()
        .expect("Failed to build session");

    // 3. Setup Job with Verifier
    let output_dir = std::env::temp_dir().join("reprise_verify_integration_invalid");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let output_file = output_dir.join("invalid.gz");

    let job = DownloadJobBuilder::new(format!("{}{}", mock_server.uri(), file_path))
        .output_path(output_file.clone())
        .add_verifier(Arc::new(GzVerifier::new()))
        .build();

    // 4. Execute
    let result = session.execute(job).await;

    // A final failure is reported as Ok with status Failed, carrying the error.
    let (summary, _) = result.expect("execute should return a summary");
    assert_eq!(summary.status, DownloadStatus::Failed);
    let err = summary
        .error
        .expect("failed summary should carry the error");
    assert!(err.contains("Custom verification failed"), "{err}");

    // Cleanup
    let _ = tokio::fs::remove_dir_all(&output_dir).await;
}
