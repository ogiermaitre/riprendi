use async_compression::tokio::write::{BzEncoder, GzipEncoder};
use riprendi::{
    Bz2Verifier, DownloadJobBuilder, DownloadStatus, GzVerifier, HashAlgorithm, HashVerifier,
    Progress, SessionBuilder, Verifier, VerifyOutcome,
};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn test_verify_valid_gz() {
    let dir = std::env::temp_dir().join("riprendi_verify_tests_valid");
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let file_path = dir.join("valid.gz");

    // Create a valid gzip file
    let file = tokio::fs::File::create(&file_path).await.unwrap();
    let mut encoder = GzipEncoder::new(file);
    encoder.write_all(b"Hello world").await.unwrap();
    encoder.shutdown().await.unwrap();

    let verifier = GzVerifier::new();
    let result = verifier.verify(&file_path, &Progress::hidden()).await;

    assert_eq!(result.unwrap(), VerifyOutcome::Valid);

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_verify_invalid_gz() {
    let dir = std::env::temp_dir().join("riprendi_verify_tests_invalid");
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let file_path = dir.join("invalid.gz");

    // Create an invalid gzip file (just random text)
    let mut file = tokio::fs::File::create(&file_path).await.unwrap();
    file.write_all(b"This is not a gzip file").await.unwrap();

    let verifier = GzVerifier::new();
    let result = verifier.verify(&file_path, &Progress::hidden()).await;

    // Ok(Invalid) because it's a verification failure, not a system error
    assert!(matches!(result.unwrap(), VerifyOutcome::Invalid(_)));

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
    let output_dir = std::env::temp_dir().join("riprendi_verify_integration_valid");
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
        .retry_wait(std::time::Duration::ZERO)
        .build()
        .expect("Failed to build session");

    // 3. Setup Job with Verifier
    let output_dir = std::env::temp_dir().join("riprendi_verify_integration_invalid");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let output_file = output_dir.join("invalid.gz");

    let job = DownloadJobBuilder::new(format!("{}{}", mock_server.uri(), file_path))
        .output_path(output_file.clone())
        .add_verifier(Arc::new(GzVerifier::new()))
        .build();

    // 4. Execute
    let result = session.execute(job).await;

    // A final failure is reported as Ok with status Failed, carrying the error.
    let summary = result.expect("execute should return a summary");
    assert_eq!(summary.status, DownloadStatus::Failed);
    let err = summary
        .error
        .expect("failed summary should carry the error");
    assert!(err.contains("Custom verification failed"), "{err}");

    // Cleanup
    let _ = tokio::fs::remove_dir_all(&output_dir).await;
}

// --- Multi-member / multi-stream files (issue #5) ---

/// About 20 kB of text, so that each compressed member has a payload worth corrupting.
fn sample_text(seed: &str) -> Vec<u8> {
    (0..1000)
        .map(|i| format!("{seed} line {i}\n"))
        .collect::<String>()
        .into_bytes()
}

async fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = GzipEncoder::new(Vec::new());
    encoder.write_all(data).await.unwrap();
    encoder.shutdown().await.unwrap();
    encoder.into_inner()
}

async fn bzip2(data: &[u8]) -> Vec<u8> {
    let mut encoder = BzEncoder::new(Vec::new());
    encoder.write_all(data).await.unwrap();
    encoder.shutdown().await.unwrap();
    encoder.into_inner()
}

/// Two members of the given format, concatenated, as written by `cat a.gz b.gz`.
async fn two_members(format: &str) -> (Vec<u8>, usize) {
    let (first, second) = if format == "gz" {
        (
            gzip(&sample_text("first")).await,
            gzip(&sample_text("second")).await,
        )
    } else {
        (
            bzip2(&sample_text("first")).await,
            bzip2(&sample_text("second")).await,
        )
    };
    let first_len = first.len();
    ([first, second].concat(), first_len)
}

/// Writes `bytes` to a fresh file named `name` and runs the verifier for `format` on it.
async fn verify_bytes(format: &str, name: &str, bytes: &[u8]) -> VerifyOutcome {
    let dir: PathBuf = std::env::temp_dir().join(format!("riprendi_verify_multi_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let path = dir.join(format!("{name}.{format}"));
    tokio::fs::write(&path, bytes).await.unwrap();
    let outcome = if format == "gz" {
        GzVerifier::new().verify(&path, &Progress::hidden()).await
    } else {
        Bz2Verifier::new().verify(&path, &Progress::hidden()).await
    };
    let _ = tokio::fs::remove_dir_all(&dir).await;
    outcome.expect("the check should be carried out")
}

#[tokio::test]
async fn test_multi_member_files_are_valid() {
    for format in ["gz", "bz2"] {
        let (bytes, _) = two_members(format).await;
        let outcome = verify_bytes(format, &format!("valid_{format}"), &bytes).await;
        assert_eq!(outcome, VerifyOutcome::Valid, "{format}");
    }
}

#[tokio::test]
async fn test_corrupted_second_member_is_invalid() {
    for format in ["gz", "bz2"] {
        let (mut bytes, first_len) = two_members(format).await;
        // Flip a byte in the middle of the second member's compressed data.
        let target = first_len + (bytes.len() - first_len) / 2;
        bytes[target] ^= 0xFF;
        let outcome = verify_bytes(format, &format!("corrupt_{format}"), &bytes).await;
        assert!(
            matches!(&outcome, VerifyOutcome::Invalid(reason) if reason.contains("invalid")),
            "{format}: {outcome:?}"
        );
    }
}

#[tokio::test]
async fn test_trailing_data_is_invalid() {
    for format in ["gz", "bz2"] {
        let (mut bytes, _) = two_members(format).await;
        bytes.extend_from_slice(b"TRAILING GARBAGE");
        let outcome = verify_bytes(format, &format!("trailing_{format}"), &bytes).await;
        assert!(
            matches!(outcome, VerifyOutcome::Invalid(_)),
            "{format}: {outcome:?}"
        );
    }
}

/// Writes `content` to a fresh file named `name` under the temp dir.
async fn temp_file(name: &str, content: &[u8]) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("riprendi_hash_{name}"));
    tokio::fs::write(&path, content).await.unwrap();
    path
}

#[tokio::test]
async fn test_hash_verifier_known_digests() {
    let path = temp_file("hello", b"hello").await;
    for spec in [
        "md5:5d41402abc4b2a76b9719d911017c592",
        "MD5:5D41402ABC4B2A76B9719D911017C592",
        "sha1:aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d",
        "sha256:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
    ] {
        let outcome = HashVerifier::parse(spec)
            .unwrap()
            .verify(&path, &Progress::hidden())
            .await
            .unwrap();
        assert_eq!(outcome, VerifyOutcome::Valid, "{spec}");
    }
    let outcome = HashVerifier::new(HashAlgorithm::Md5, "00000000000000000000000000000000")
        .unwrap()
        .verify(&path, &Progress::hidden())
        .await
        .unwrap();
    match outcome {
        VerifyOutcome::Invalid(reason) => assert!(
            reason.contains("md5 mismatch") && reason.contains("5d41402abc4b2a76b9719d911017c592"),
            "{reason}"
        ),
        VerifyOutcome::Valid => panic!("a wrong md5 must not pass"),
    }
    let _ = tokio::fs::remove_file(&path).await;
}

#[test]
fn test_hash_verifier_rejects_malformed_specs() {
    for spec in [
        "5d41402abc4b2a76b9719d911017c592",
        "md4:5d41402abc4b2a76b9719d911017c592",
        "md5:5d41402abc4b2a76",
        "sha1:5d41402abc4b2a76b9719d911017c592",
        "md5:zz41402abc4b2a76b9719d911017c592",
    ] {
        assert!(HashVerifier::parse(spec).is_err(), "{spec}");
    }
}

#[tokio::test]
async fn test_download_with_a_wrong_hash_fails_and_deletes_the_file() {
    let mock_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/data.bin"))
        .respond_with(ResponseTemplate::new(200).set_body_string("hello"))
        .mount(&mock_server)
        .await;
    let output = std::env::temp_dir().join("riprendi_hash_download.bin");
    let session = SessionBuilder::new()
        .retry_wait(std::time::Duration::ZERO)
        .build()
        .unwrap();

    let good = DownloadJobBuilder::new(format!("{}/data.bin", mock_server.uri()))
        .output_path(output.clone())
        .add_verifier(Arc::new(
            HashVerifier::parse("md5:5d41402abc4b2a76b9719d911017c592").unwrap(),
        ))
        .build();
    let summary = session.execute(good).await.unwrap();
    assert_eq!(summary.status, DownloadStatus::Downloaded);
    assert!(summary.verified);

    // A download that fails keeps the file it was to replace: start without one.
    std::fs::remove_file(&output).unwrap();
    let bad = DownloadJobBuilder::new(format!("{}/data.bin", mock_server.uri()))
        .output_path(output.clone())
        .add_verifier(Arc::new(
            HashVerifier::parse("md5:00000000000000000000000000000000").unwrap(),
        ))
        .build();
    let summary = session.execute(bad).await.unwrap();
    assert_eq!(summary.status, DownloadStatus::Failed);
    assert!(summary.error.unwrap().contains("md5 mismatch"));
    // Downloaded again once, then given up.
    assert_eq!(summary.retries, 1);
    assert!(!output.exists());
}

/// A file that cannot be read is not a corrupt file: the check fails to run, and the file is
/// not deleted (issue #27). Reading a directory gives such an error on every system.
#[tokio::test]
async fn test_read_error_is_not_an_invalid_file() {
    let dir = std::env::temp_dir();
    let hidden = Progress::hidden();
    assert!(GzVerifier::new().verify(&dir, &hidden).await.is_err());
    assert!(Bz2Verifier::new().verify(&dir, &hidden).await.is_err());
}

/// An empty file holds no stream at all.
#[tokio::test]
async fn test_empty_file_is_invalid() {
    for format in ["gz", "bz2"] {
        let outcome = verify_bytes(format, "empty", b"").await;
        assert!(!outcome.is_valid(), "{format}");
    }
}

/// Decoding does not run on the async workers: on a runtime with a single thread, other tasks go
/// on during a check (issue #32).
#[tokio::test]
async fn test_a_check_does_not_block_the_runtime() {
    let path = temp_file(
        "riprendi_verify_blocking.bz2",
        &bzip2(&vec![7; 50 << 20]).await,
    )
    .await;
    let verifier = Bz2Verifier::new();
    let progress = Progress::hidden();
    let mut check = verifier.verify(&path, &progress);
    let mut ticks = 0;
    let outcome = loop {
        tokio::select! {
            biased;
            outcome = &mut check => break outcome.unwrap(),
            _ = tokio::time::sleep(std::time::Duration::from_millis(1)) => ticks += 1,
        }
    };
    let _ = tokio::fs::remove_file(&path).await;
    assert!(outcome.is_valid());
    assert!(ticks > 1, "{ticks} ticks during the check");
}
