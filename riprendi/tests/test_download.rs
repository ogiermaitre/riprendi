use riprendi::{Bz2Verifier, DownloadJobBuilder, GzVerifier, SessionBuilder};
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn test_segmented_download() {
    // 1. Setup Mock Server
    let mock_server = MockServer::start().await;
    let file_path = "/test_file";
    let full_content = "012345678901234567890123456789"; // 30 bytes
    let chunk_size = 10;

    // Mock HEAD request
    Mock::given(method("HEAD"))
        .and(path(file_path))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Length", "30")
                .insert_header("Accept-Ranges", "bytes"),
        )
        .mount(&mock_server)
        .await;

    // Mock Chunk 1: bytes=0-9
    Mock::given(method("GET"))
        .and(path(file_path))
        .and(header("Range", "bytes=0-9"))
        .respond_with(ResponseTemplate::new(206).set_body_string(&full_content[0..10]))
        .mount(&mock_server)
        .await;

    // Mock Chunk 2: bytes=10-19
    Mock::given(method("GET"))
        .and(path(file_path))
        .and(header("Range", "bytes=10-19"))
        .respond_with(ResponseTemplate::new(206).set_body_string(&full_content[10..20]))
        .mount(&mock_server)
        .await;

    // Mock Chunk 3: bytes=20-29
    Mock::given(method("GET"))
        .and(path(file_path))
        .and(header("Range", "bytes=20-29"))
        .respond_with(ResponseTemplate::new(206).set_body_string(&full_content[20..30]))
        .mount(&mock_server)
        .await;

    // 2. Setup Session
    let session = SessionBuilder::new()
        .chunk_size(chunk_size)
        .global_max_connections(5)
        .build()
        .expect("Failed to build session");

    // 3. Start Download
    let output_dir = std::env::temp_dir().join("riprendi_tests");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let output_file = output_dir.join("downloaded_file.txt");

    // Clean up previous run
    if output_file.exists() {
        tokio::fs::remove_file(&output_file).await.unwrap();
    }

    let url = format!("{}{}", mock_server.uri(), file_path);
    let _summary = session
        .download(url, Some(output_file.clone()))
        .await
        .expect("Download failed");

    // 4. Verify Content
    let mut file = tokio::fs::File::open(&output_file)
        .await
        .expect("File not created");
    let mut content = String::new();
    file.read_to_string(&mut content).await.unwrap();

    assert_eq!(content, full_content);
    println!("output file: {}", output_file.display());

    // Cleanup
    let _ = tokio::fs::remove_file(&output_file).await;
}

/// Downloads real files over the network, from the URLs in `RIPRENDI_TEST_URLS` (separated by
/// spaces), into a temporary directory. `.gz` and `.bz2` files are verified.
///
/// Ignored by default. Run it with, for example:
///
/// ```text
/// RIPRENDI_TEST_URLS="https://dumps.wikimedia.org/other/.../file.bz2" \
/// RIPRENDI_TEST_USER_AGENT="my-test/1.0 (me@example.org)" \
///     cargo test -p riprendi --test test_download -- --ignored --nocapture
/// ```
///
/// Some servers, Wikimedia's among them, require a User-Agent with a contact.
#[tokio::test]
#[ignore]
async fn test_real_downloads() {
    let urls: Vec<String> = std::env::var("RIPRENDI_TEST_URLS")
        .expect("set RIPRENDI_TEST_URLS to the URLs to download, separated by spaces")
        .split_whitespace()
        .map(str::to_string)
        .collect();
    assert!(!urls.is_empty(), "RIPRENDI_TEST_URLS holds no URL");

    let mut builder = SessionBuilder::new()
        .global_max_connections(2)
        .chunk_size(10 * 1024 * 1024)
        .show_progress(true)
        .show_summary(true);
    if let Ok(user_agent) = std::env::var("RIPRENDI_TEST_USER_AGENT") {
        builder = builder.user_agent(user_agent);
    }
    let session = builder.build().expect("Failed to build session");

    let output_dir = std::env::temp_dir().join("riprendi_real_downloads");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    println!("Downloading into {}", output_dir.display());

    let jobs = urls
        .iter()
        .map(|url| {
            let mut job = DownloadJobBuilder::new(url.clone()).output_dir(&output_dir);
            let name = riprendi::file_name_from_url(url);
            if name.ends_with(".gz") {
                job = job.add_verifier(Arc::new(GzVerifier::new()));
            } else if name.ends_with(".bz2") {
                job = job.add_verifier(Arc::new(Bz2Verifier::new()));
            }
            job.build()
        })
        .collect();

    for (url, result) in urls.iter().zip(session.execute_all(jobs).await) {
        let summary = result.expect("execute_all should return a summary");
        assert_ne!(
            summary.status,
            riprendi::DownloadStatus::Failed,
            "{url}: {:?}",
            summary.error
        );
        let name = riprendi::file_name_from_url(url);
        if name.ends_with(".gz") || name.ends_with(".bz2") {
            assert!(summary.verified, "{url} should have been verified");
        }
    }
}

#[tokio::test]
async fn test_download_with_output_dir() {
    // 1. Setup Mock Server
    let mock_server = MockServer::start().await;
    let file_name = "autonamed_file.txt";
    let file_path = format!("/{}", file_name);
    let full_content = "content content content";

    Mock::given(method("HEAD"))
        .and(path(&file_path))
        .respond_with(ResponseTemplate::new(200).insert_header("Content-Length", "23"))
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path(&file_path))
        .respond_with(ResponseTemplate::new(200).set_body_string(full_content))
        .mount(&mock_server)
        .await;

    // 2. Setup Session
    let session = SessionBuilder::new()
        .build()
        .expect("Failed to build session");

    // 3. Test output_dir logic
    let temp_dir = std::env::temp_dir().join("riprendi_output_dir_test");
    tokio::fs::create_dir_all(&temp_dir).await.unwrap();

    let url = format!("{}{}", mock_server.uri(), file_path);

    // Build job with output_dir
    let job = DownloadJobBuilder::new(&url)
        .output_dir(temp_dir.clone())
        .build();

    // The job should now have output_path populated with temp_dir/autonamed_file.txt
    let expected_path = temp_dir.join(file_name);
    assert_eq!(job.output_path, Some(expected_path.clone()));

    // Execute
    let summary = session.execute(job).await.expect("Download failed");

    assert_eq!(summary.status, riprendi::DownloadStatus::Downloaded);
    assert_eq!(summary.file_path, expected_path);
    assert!(expected_path.exists());

    let saved_content = tokio::fs::read_to_string(&expected_path).await.unwrap();
    assert_eq!(saved_content, full_content);

    // Cleanup
    let _ = tokio::fs::remove_dir_all(&temp_dir).await;
}
