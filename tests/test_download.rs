use std::path::PathBuf;

use reprise::{DownloadJobBuilder, GzVerifier, SessionBuilder};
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
    let output_dir = std::env::temp_dir().join("reprise_tests");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let output_file = output_dir.join("downloaded_file.txt");

    // Clean up previous run
    if output_file.exists() {
        tokio::fs::remove_file(&output_file).await.unwrap();
    }

    let url = format!("{}{}", mock_server.uri(), file_path);
    let (_summary, _) = session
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

#[tokio::test]
#[ignore]
async fn test_wikimedia_download() {
    // This test is ignored by default and must be run explicitly.
    // Use `cargo test -- --ignored` or `cargo test --test test_download -- --ignored`
    println!("Running explicit large download test...");

    let url = "https://mirror.accum.se/mirror/wikimedia.org/dumps/frwiki/20260101/frwiki-20260101-all-titles-in-ns0.gz";
    // let url = "https://mirror.accum.se/mirror/wikimedia.org/dumps/frwiki/20260101/frwiki-20260101-categorylinks.sql.gz";

    // Setup Session
    // Wikimedia requires a descriptive User-Agent.
    let session = SessionBuilder::new()
        .user_agent(
            "reprise-test-bot/0.1.0 (https://github.com/example/reprise; bogus@example.com)",
        )
        .global_max_connections(2) // Single connection to avoid 503
        .chunk_size(10 * 1024 * 1024) // 10MB chunks
        .show_progress(false)
        .show_summary(true)
        .build()
        .expect("Failed to build session");

    // Output path
    let output_dir = PathBuf::from("./tmp/").join("reprise_real_tests");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    // Extract valid filename
    let file_name = url.split('/').last().expect("Invalid URL");
    let output_file = output_dir.join(file_name);

    println!("Downloading to: {}", output_file.display());

    let job = DownloadJobBuilder::new(url)
        .output_path(output_file.clone())
        .add_verifier(Arc::new(GzVerifier::new()))
        .build();

    let start = std::time::Instant::now();
    let (summary, _) = session.execute(job).await.expect("Download failed");
    println!("Returned Summary: {:?}", summary);
    let duration = start.elapsed();

    println!("Download completed in {:.2?}", duration);

    // Verify existence and size
    let metadata = tokio::fs::metadata(&output_file)
        .await
        .expect("File should exist");
    assert!(metadata.len() > 0, "File should not be empty");
    println!("File size: {} bytes", metadata.len());

    // Optional: Cleanup (commented out to inspect)
    // let _ = tokio::fs::remove_file(&output_file).await;
}

#[tokio::test]
#[ignore]
async fn test_multiple_wikimedia_downloads() {
    println!("Running explicit multiple download test...");

    let urls = vec![
        "https://mirror.accum.se/mirror/wikimedia.org/dumps/frwiki/20260101/frwiki-20260101-all-titles-in-ns0.gz",
        "https://mirror.accum.se/mirror/wikimedia.org/dumps/frwiki/20260101/frwiki-20260101-category.sql.gz",
    ];

    // Setup Session
    let session = SessionBuilder::new()
        .user_agent(
            "reprise-test-bot/0.1.0 (https://github.com/example/reprise; bogus@example.com)",
        )
        .global_max_connections(2)
        .chunk_size(10 * 1024 * 1024)
        .show_progress(true)
        .show_summary(true)
        .build()
        .expect("Failed to build session");

    let output_dir = PathBuf::from("./tmp/").join("reprise_multiple_tests");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();

    let jobs = urls
        .into_iter()
        .map(|url| {
            let file_name = url.split('/').last().expect("Invalid URL");
            let output_file = output_dir.join(file_name);
            println!("Queueing {} to: {}", file_name, output_file.display());
            DownloadJobBuilder::new(url.to_string())
                .output_path(output_file)
                .add_verifier(Arc::new(GzVerifier::new()))
                .build()
        })
        .collect();

    let start = std::time::Instant::now();
    let results = session.execute_all(jobs).await;
    let duration = start.elapsed();

    println!("Total Batch Download Duration: {:.2?}", duration);

    for result in results {
        let (summary, _pb) = result.expect("One of the downloads failed");
        println!("Summary: {:?}", summary);

        // Verify existence
        let metadata = tokio::fs::metadata(&summary.file_path)
            .await
            .expect("File should exist");
        assert!(metadata.len() > 0, "File should not be empty");
    }
}
