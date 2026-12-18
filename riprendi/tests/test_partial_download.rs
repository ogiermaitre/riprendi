use riprendi::SessionBuilder;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn test_partial_download_resume() {
    // 1. Setup Mock Server
    let mock_server = MockServer::start().await;
    let file_path = "/partial_file";
    let full_content = "000000000011111111112222222222"; // 30 bytes
                                                         // Chunks: 0-9 (0s), 10-19 (1s), 20-29 (2s)
    let chunk_size = 10;

    // Mock HEAD
    Mock::given(method("HEAD"))
        .and(path(file_path))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Length", "30")
                .insert_header("Accept-Ranges", "bytes"),
        )
        .mount(&mock_server)
        .await;

    // Mock Chunk 0 (Should NOT be called if logic works)
    let mock_chunk_0 = Mock::given(method("GET"))
        .and(path(file_path))
        .and(header("Range", "bytes=0-9"))
        .respond_with(ResponseTemplate::new(206).set_body_string(&full_content[0..10]));

    // We expect 0 calls to this
    mock_server.register(mock_chunk_0.expect(0)).await;

    // Mock Chunk 1
    Mock::given(method("GET"))
        .and(path(file_path))
        .and(header("Range", "bytes=10-19"))
        .respond_with(ResponseTemplate::new(206).set_body_string(&full_content[10..20]))
        .mount(&mock_server)
        .await;

    // Mock Chunk 2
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

    // 3. Prepare Partial File
    let output_dir = std::env::temp_dir().join("riprendi_partial_tests");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let output_file = output_dir.join("resumed_file.txt");

    // Write first 10 bytes (0s)
    let mut file = tokio::fs::File::create(&output_file).await.unwrap();
    file.write_all(&full_content[0..10].as_bytes())
        .await
        .unwrap();
    file.sync_all().await.unwrap();
    file.sync_all().await.unwrap();
    drop(file); // Ensure closed

    // Create State File to enable resume
    let mut state = riprendi::DownloadState::new(30, 10, riprendi::RemoteIdentity::default());
    state.chunks_completed[0] = true;
    // logic matches: output_path.with_extension(format!("{}{}", ext, ".riprendi"))
    // file is .txt, so .txt.riprendi
    let state_path = output_dir.join("resumed_file.txt.riprendi");
    state.save_to_file(&state_path).await.unwrap();

    // 4. Start Download
    let url = format!("{}{}", mock_server.uri(), file_path);
    session
        .download(url, Some(output_file.clone()))
        .await
        .expect("Download failed");

    // 5. Verify Content
    let mut file = tokio::fs::File::open(&output_file)
        .await
        .expect("File not found");
    let mut content = String::new();
    file.read_to_string(&mut content).await.unwrap();

    assert_eq!(content, full_content, "Content mismatch after resume");

    // Cleanup
    let _ = tokio::fs::remove_file(&output_file).await;
}
