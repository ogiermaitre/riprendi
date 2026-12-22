//! An interrupted or failed download goes on inside its unfinished chunks (issue #25).

use riprendi::{DownloadStatus, DownloadSummary, SessionBuilder};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// What the server does with one range request, once it has sent the headers.
#[derive(Clone, Copy)]
enum Answer {
    /// Sends everything.
    Full,
    /// Sends this many bytes, then closes the connection.
    Cut(usize),
    /// The same, half a second later.
    CutLater(usize),
    /// Sends this many bytes, then nothing, with the connection open.
    Stall(usize),
}

type Ranges = Arc<Mutex<Vec<(usize, usize)>>>;

/// `len` bytes that differ from one offset to the next, and between chunks.
fn body(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// Reads one request head, or `None` once the client is gone.
async fn read_head(socket: &mut TcpStream) -> Option<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(socket.read_u8().await.ok()?);
    }
    Some(String::from_utf8(head).unwrap().to_ascii_lowercase())
}

/// Serves `body`, each range request (start, end) as `answer` tells. Returns the URL and the
/// ranges requested.
async fn serve(
    body: Vec<u8>,
    answer: impl Fn(usize, usize) -> Answer + Send + Sync + 'static,
) -> (String, Ranges) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file.bin", listener.local_addr().unwrap());
    let ranges = Ranges::default();
    let (seen, body, answer) = (ranges.clone(), Arc::new(body), Arc::new(answer));
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (seen, body, answer) = (seen.clone(), body.clone(), answer.clone());
            tokio::spawn(async move {
                while let Some(head) = read_head(&mut socket).await {
                    // The same date on every server: one can take over from another.
                    let common = "Accept-Ranges: bytes\r\n\
                                  Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n";
                    if head.starts_with("head") {
                        let head = format!(
                            "HTTP/1.1 200 OK\r\n{common}Content-Length: {}\r\n\r\n",
                            body.len()
                        );
                        socket.write_all(head.as_bytes()).await.unwrap();
                        continue;
                    }
                    let range = head.split("range: bytes=").nth(1).expect("a range");
                    let (start, end) = range.lines().next().unwrap().split_once('-').unwrap();
                    let (start, end) = (start.parse().unwrap(), end.parse().unwrap());
                    seen.lock().unwrap().push((start, end));
                    let data = &body[start..=end];
                    let head = format!(
                        "HTTP/1.1 206 Partial Content\r\n{common}Content-Length: {}\r\n\r\n",
                        data.len()
                    );
                    let _ = socket.write_all(head.as_bytes()).await;
                    let sent = match answer(start, end) {
                        Answer::Full => data.len(),
                        Answer::Cut(n) | Answer::CutLater(n) | Answer::Stall(n) => {
                            n.min(data.len())
                        }
                    };
                    let _ = socket.write_all(&data[..sent]).await;
                    match answer(start, end) {
                        Answer::Full => {}
                        Answer::Cut(_) => return,
                        Answer::CutLater(_) => {
                            tokio::time::sleep(Duration::from_millis(500)).await;
                            return;
                        }
                        Answer::Stall(_) => {
                            // Until the client gives up.
                            let _ = socket.read_u8().await;
                            return;
                        }
                    }
                }
            });
        }
    });
    (url, ranges)
}

async fn temp_file(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_partial_chunks_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir.join("file.bin")
}

fn state_path(output: &Path) -> PathBuf {
    output.with_file_name("file.bin.riprendi")
}

/// The unfinished chunks in the saved state: (index, bytes received).
async fn saved_partial(output: &Path) -> Vec<(usize, u64)> {
    let content = tokio::fs::read(state_path(output)).await.unwrap();
    let state: serde_json::Value = serde_json::from_slice(&content).unwrap();
    let Some(partial) = state["chunks_partial"].as_object() else {
        return Vec::new();
    };
    partial
        .iter()
        .map(|(i, n)| (i.parse().unwrap(), n.as_u64().unwrap()))
        .collect()
}

/// A session that records and saves the state each time data arrives.
fn session(chunk_size: u64, connections: usize, retries: u32) -> riprendi::Session {
    SessionBuilder::new()
        .chunk_size(chunk_size)
        .global_max_connections(connections)
        .retries(retries)
        .retry_wait(Duration::from_millis(1))
        .save_state_interval(Duration::ZERO)
        .build()
        .unwrap()
}

async fn download(session: &riprendi::Session, url: &str, output: &Path) -> DownloadSummary {
    session
        .download(url.to_string(), Some(output.to_path_buf()))
        .await
        .unwrap()
}

/// Starts a download, and drops it once `unfinished` chunks are in the saved state.
async fn interrupt(url: &str, output: &Path, unfinished: usize) {
    let session = session(1000, 2, 0);
    let watch = async {
        loop {
            if state_path(output).exists() && saved_partial(output).await.len() == unfinished {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            summary = download(&session, url, output) => panic!("ended: {summary:?}"),
            () = watch => {}
        }
    })
    .await
    .expect("the unfinished chunks are not saved");
}

fn sorted(ranges: &Ranges) -> Vec<(usize, usize)> {
    let mut ranges = ranges.lock().unwrap().clone();
    ranges.sort_unstable();
    ranges
}

#[tokio::test]
async fn test_an_interrupted_download_resumes_inside_its_chunks() {
    let content = body(2000);
    let (url, _) = serve(content.clone(), |start, _| {
        Answer::Stall(if start == 0 { 300 } else { 700 })
    })
    .await;
    let output = temp_file("interrupted").await;
    interrupt(&url, &output, 2).await;

    let (url, ranges) = serve(content.clone(), |_, _| Answer::Full).await;
    let summary = download(&session(1000, 2, 0), &url, &output).await;

    assert_eq!(
        summary.status,
        DownloadStatus::Resumed,
        "{:?}",
        summary.error
    );
    assert_eq!(summary.resumed_bytes, 1000);
    assert_eq!(sorted(&ranges), [(300, 999), (1700, 1999)]);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), content);
}

#[tokio::test]
async fn test_a_missing_partial_file_discards_the_unfinished_chunks() {
    let content = body(2000);
    let (url, _) = serve(content.clone(), |_, _| Answer::Stall(300)).await;
    let output = temp_file("missing_part").await;
    interrupt(&url, &output, 2).await;
    tokio::fs::remove_file(output.with_file_name("file.bin.part"))
        .await
        .unwrap();

    let (url, ranges) = serve(content.clone(), |_, _| Answer::Full).await;
    let summary = download(&session(1000, 2, 0), &url, &output).await;

    assert_eq!(summary.status, DownloadStatus::Downloaded);
    assert!(summary.discarded_state.is_some());
    assert_eq!(sorted(&ranges), [(0, 999), (1000, 1999)]);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), content);
}

#[tokio::test]
async fn test_a_dropped_connection_does_not_make_the_chunks_start_over() {
    let content = body(2000);
    let output = temp_file("dropped").await;
    let (url, ranges) = serve(content.clone(), |start, _| match start {
        // Closed once the second chunk has its data on disk.
        0 => Answer::CutLater(300),
        1000 => Answer::Stall(700),
        _ => Answer::Full,
    })
    .await;

    let summary = download(&session(1000, 2, 1), &url, &output).await;

    assert_eq!(
        summary.status,
        DownloadStatus::Downloaded,
        "{:?}",
        summary.error
    );
    assert_eq!(summary.retries, 1);
    assert_eq!(
        sorted(&ranges),
        [(0, 999), (300, 999), (1000, 1999), (1700, 1999)]
    );
    assert_eq!(tokio::fs::read(&output).await.unwrap(), content);
}

#[tokio::test]
async fn test_a_server_that_cuts_after_a_few_bytes_exhausts_the_retries() {
    let (url, ranges) = serve(body(2000), |_, _| Answer::Cut(3)).await;
    let output = temp_file("few_bytes").await;

    let summary = download(&session(1000, 1, 2), &url, &output).await;

    assert_eq!(summary.status, DownloadStatus::Failed);
    assert_eq!(summary.retries, 2);
    assert_eq!(sorted(&ranges), [(0, 999), (3, 999), (6, 999)]);
}

#[tokio::test]
async fn test_a_large_chunk_that_advances_resets_the_retry_count() {
    // 3 MiB in one chunk, cut every 1.1 MiB, and a second small chunk: 2 failures, 1 retry
    // allowed in a row.
    const MIB: usize = 1 << 20;
    let content = body(3 * MIB + 10);
    let (url, _) = serve(content.clone(), |_, _| Answer::Cut(MIB + MIB / 10)).await;
    let output = temp_file("large_chunk").await;

    let summary = download(&session(3 * MIB as u64, 1, 1), &url, &output).await;

    assert_eq!(
        summary.status,
        DownloadStatus::Downloaded,
        "{:?}",
        summary.error
    );
    assert!(summary.retries >= 2, "{}", summary.retries);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), content);
}
