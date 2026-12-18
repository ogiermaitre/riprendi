//! Files are written as the server sends them, never decompressed on the fly (issue #7).

use riprendi::{DownloadStatus, SessionBuilder};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// `gzip.compress(b"served bytes, not decompressed\n", mtime=0)`.
const GZIP_BODY: [u8; 51] = [
    0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0xff, 0x2b, 0x4e, 0x2d, 0x2a, 0x4b, 0x4d,
    0x51, 0x48, 0xaa, 0x2c, 0x49, 0x2d, 0xd6, 0x51, 0xc8, 0xcb, 0x2f, 0x51, 0x48, 0x49, 0x4d, 0xce,
    0xcf, 0x2d, 0x28, 0x4a, 0x2d, 0x2e, 0x4e, 0x4d, 0xe1, 0x02, 0x00, 0x0a, 0x31, 0xa0, 0xea, 0x1f,
    0x00, 0x00, 0x00,
];

#[tokio::test]
async fn test_content_encoding_gzip_is_written_as_served() {
    let server = MockServer::start().await;
    // A server that compresses on the fly: HEAD and GET both announce the compressed size.
    Mock::given(method("HEAD"))
        .and(path("/page.html"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Length", GZIP_BODY.len().to_string())
                .insert_header("Content-Encoding", "gzip"),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/page.html"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Content-Encoding", "gzip")
                .set_body_bytes(GZIP_BODY.to_vec()),
        )
        .mount(&server)
        .await;

    let dir = std::env::temp_dir().join("riprendi_content_encoding");
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let output = dir.join("page.html");

    let session = SessionBuilder::new()
        .retries(0)
        .build()
        .expect("Failed to build session");
    let (summary, _) = session
        .download(format!("{}/page.html", server.uri()), Some(output.clone()))
        .await
        .expect("execute should return a summary");

    assert_eq!(
        summary.status,
        DownloadStatus::Downloaded,
        "{:?}",
        summary.error
    );
    let written = tokio::fs::read(&output).await.unwrap();
    assert_eq!(written, GZIP_BODY, "the file must hold the bytes as served");

    let _ = tokio::fs::remove_dir_all(&dir).await;
}
