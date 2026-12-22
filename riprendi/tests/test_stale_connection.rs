//! A server may close a keep-alive connection just as the client sends a request on it. Such a
//! request is sent again at once, without failing the attempt (issue #21).

use riprendi::{DownloadStatus, DownloadSummary, SessionBuilder};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// 45 bytes: with 10-byte chunks, the download is split into 5 segments.
const BODY: &[u8] = b"0123456789abcdefghijABCDEFGHIJklmnopqrst!@#$%";

/// Reads one request; `None` when the client closed the connection.
async fn read_request(socket: &mut TcpStream) -> Option<String> {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(socket.read_u8().await.ok()?);
    }
    Some(String::from_utf8(request).unwrap().to_lowercase())
}

/// The response to `request`, on a connection the server says nothing about closing.
fn response(request: &str, ranges: bool) -> Vec<u8> {
    let accept = if ranges {
        "Accept-Ranges: bytes\r\n"
    } else {
        ""
    };
    let range = request
        .lines()
        .find_map(|line| line.strip_prefix("range: bytes="))
        .and_then(|range| range.split_once('-'))
        .map(|(start, end)| (start.parse().unwrap(), end.parse().unwrap()));
    let (status, body): (_, &[u8]) = match range {
        Some((start, end)) => ("206 Partial Content", &BODY[start..=end]),
        None => ("200 OK", BODY),
    };
    let mut response = format!(
        "HTTP/1.1 {status}\r\n{accept}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    if !request.starts_with("head") {
        response.extend_from_slice(body);
    }
    response
}

/// Serves `BODY`, answering the first request of each connection, and closing the connection
/// without a word when a second one arrives. With `refuse_gets`, no `GET` is ever answered.
/// Returns the URL of the file and the number of `GET` requests received.
async fn closing_server(ranges: bool, refuse_gets: bool) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file.bin", listener.local_addr().unwrap());
    let gets = Arc::new(AtomicUsize::new(0));
    let counter = gets.clone();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let gets = counter.clone();
            tokio::spawn(async move {
                let mut first = true;
                while let Some(request) = read_request(&mut socket).await {
                    let is_get = request.starts_with("get");
                    if is_get {
                        gets.fetch_add(1, Ordering::SeqCst);
                    }
                    if !first || (is_get && refuse_gets) {
                        return;
                    }
                    first = false;
                    let _ = socket.write_all(&response(&request, ranges)).await;
                }
            });
        }
    });
    (url, gets)
}

/// Downloads `url` with 10-byte chunks, one connection and no retries.
async fn download(url: String, output: &Path) -> DownloadSummary {
    let session = SessionBuilder::new()
        .chunk_size(10)
        .global_max_connections(1)
        .retries(0)
        .build()
        .unwrap();
    session
        .download(url, Some(output.to_path_buf()))
        .await
        .unwrap()
}

/// A fresh, empty directory under the system temp dir, unique to `name`.
async fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_stale_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir
}

#[tokio::test]
async fn test_request_on_a_closing_connection_is_sent_again() {
    for ranges in [true, false] {
        let (url, _) = closing_server(ranges, false).await;
        let dir = temp_dir(&format!("resend_{ranges}")).await;
        let output = dir.join("file.bin");

        let summary = download(url, &output).await;

        assert_eq!(summary.status, DownloadStatus::Downloaded, "{summary:?}");
        assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}

#[tokio::test]
async fn test_request_is_sent_again_only_once() {
    let (url, gets) = closing_server(false, true).await;
    let dir = temp_dir("once").await;

    let summary = download(url, &dir.join("file.bin")).await;

    assert_eq!(summary.status, DownloadStatus::Failed);
    assert_eq!(gets.load(Ordering::SeqCst), 2);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}
