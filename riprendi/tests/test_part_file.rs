//! The final path only ever holds a complete file that passed its checks: a download goes to
//! `<file>.part`, renamed at the end (issue #20). An interruption is simulated by dropping the
//! download's future, which stops it where it is, as a kill does.

use async_trait::async_trait;
use riprendi::{
    DownloadJob, DownloadJobBuilder, DownloadStatus, Progress, Session, SessionBuilder, Verifier,
    VerifyOutcome,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

/// 45 bytes: with 10-byte chunks, the download is split into 5 segments.
const BODY: &[u8] = b"0123456789abcdefghijABCDEFGHIJklmnopqrst!@#$%";
const OLD: &[u8] = b"the previous version";

/// A fresh, empty directory under the system temp dir, unique to `name`.
async fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("riprendi_part_{name}"));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();
    dir
}

fn part_path(output: &Path) -> PathBuf {
    PathBuf::from(format!("{}.part", output.display()))
}

fn state_path(output: &Path) -> PathBuf {
    PathBuf::from(format!("{}.riprendi", output.display()))
}

fn session(retries: u32) -> SessionBuilder {
    SessionBuilder::new()
        .chunk_size(10)
        .global_max_connections(1)
        .retries(retries)
        .retry_wait(Duration::from_millis(10))
}

fn job(url: &str, output: &Path, verifier: Option<Arc<dyn Verifier>>) -> DownloadJob {
    let job = DownloadJobBuilder::new(url).output_path(output);
    match verifier {
        Some(verifier) => job.add_verifier(verifier).build(),
        None => job.build(),
    }
}

/// Serves `BODY` on every path, with ranges.
async fn range_server() -> MockServer {
    let mock = MockServer::start().await;
    Mock::given(|_: &Request| true)
        .respond_with(|request: &Request| {
            let response = |status, body: &[u8]| {
                ResponseTemplate::new(status)
                    .insert_header("Accept-Ranges", "bytes")
                    .set_body_bytes(body.to_vec())
            };
            if request.method.as_str() == "HEAD" {
                return ResponseTemplate::new(200)
                    .insert_header("Accept-Ranges", "bytes")
                    .insert_header("Content-Length", BODY.len().to_string());
            }
            match request.headers.get("range") {
                Some(range) => {
                    let range = range.to_str().unwrap().strip_prefix("bytes=").unwrap();
                    let (start, end) = range.split_once('-').unwrap();
                    let (start, end): (usize, usize) =
                        (start.parse().unwrap(), end.parse().unwrap());
                    response(206, &BODY[start..=end])
                }
                None => response(200, BODY),
            }
        })
        .mount(&mock)
        .await;
    mock
}

async fn count_gets(mock: &MockServer) -> usize {
    let requests = mock.received_requests().await.unwrap();
    requests
        .iter()
        .filter(|r| r.method.as_str() == "GET")
        .count()
}

/// Serves `BODY` without ranges. The first GET gets 20 bytes, then the connection is closed
/// (`cut`) or stays silent. Returns the URL of the file.
async fn single_stream_server(cut: bool) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file.bin", listener.local_addr().unwrap());
    let gets = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let gets = gets.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    let Ok(byte) = socket.read_u8().await else {
                        return;
                    };
                    request.push(byte);
                }
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    BODY.len()
                );
                let _ = socket.write_all(head.as_bytes()).await;
                if request.starts_with(b"HEAD") {
                    return;
                }
                if gets.fetch_add(1, Ordering::SeqCst) == 0 {
                    let _ = socket.write_all(&BODY[..20]).await;
                    let _ = socket.flush().await;
                    if !cut {
                        std::future::pending::<()>().await;
                    }
                } else {
                    let _ = socket.write_all(BODY).await;
                }
            });
        }
    });
    url
}

/// Runs `job` until `reached` is true, then drops it.
async fn interrupt_when(session: &Session, job: DownloadJob, reached: impl Fn() -> bool) {
    let wait = async {
        while !reached() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        summary = session.execute(job) => panic!("the download ended: {summary:?}"),
        _ = tokio::time::timeout(Duration::from_secs(20), wait) => {}
    }
    assert!(reached(), "the download never got there");
}

/// A check that never ends, and tells when it starts.
#[derive(Default)]
struct EndlessCheck {
    started: AtomicUsize,
}

#[async_trait]
impl Verifier for EndlessCheck {
    async fn verify(&self, _: &Path, _: &Progress) -> anyhow::Result<VerifyOutcome> {
        self.started.fetch_add(1, Ordering::SeqCst);
        std::future::pending().await
    }
}

/// A check that rejects its first `rejections` files.
struct Rejects {
    rejections: usize,
    calls: AtomicUsize,
}

impl Rejects {
    fn first(rejections: usize) -> Arc<Self> {
        Arc::new(Self {
            rejections,
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl Verifier for Rejects {
    async fn verify(&self, _: &Path, _: &Progress) -> anyhow::Result<VerifyOutcome> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(if call < self.rejections {
            VerifyOutcome::Invalid("rejected by the test".to_string())
        } else {
            VerifyOutcome::Valid
        })
    }
}

#[tokio::test]
async fn test_interrupted_check_leaves_a_part_file_and_is_only_checked_again() {
    let mock = range_server().await;
    let dir = temp_dir("kill_check").await;
    let output = dir.join("file.bin");
    let url = format!("{}/file.bin", mock.uri());
    let session = session(0).build().unwrap();

    let check = Arc::new(EndlessCheck::default());
    let first = job(&url, &output, Some(check.clone()));
    interrupt_when(&session, first, || check.started.load(Ordering::SeqCst) > 0).await;

    assert!(!output.exists(), "unchecked file under the final name");
    assert_eq!(tokio::fs::read(part_path(&output)).await.unwrap(), BODY);
    assert!(state_path(&output).exists());

    let gets = count_gets(&mock).await;
    let check = Rejects::first(0);
    let summary = session
        .execute(job(&url, &output, Some(check.clone())))
        .await
        .unwrap();
    assert_eq!(summary.status, DownloadStatus::Resumed, "{summary:?}");
    assert_eq!(summary.resumed_bytes, BODY.len() as u64);
    assert_eq!(count_gets(&mock).await, gets, "nothing left to download");
    assert_eq!(check.calls.load(Ordering::SeqCst), 1);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    assert!(!part_path(&output).exists());
    assert!(!state_path(&output).exists());
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_interrupted_single_stream_keeps_the_previous_file() {
    let url = single_stream_server(false).await;
    let dir = temp_dir("kill_single").await;
    let output = dir.join("file.bin");
    tokio::fs::write(&output, OLD).await.unwrap();
    let session = session(0).build().unwrap();

    let part = part_path(&output);
    interrupt_when(&session, job(&url, &output, None), || part.exists()).await;
    assert_eq!(tokio::fs::read(&output).await.unwrap(), OLD);

    let summary = session.execute(job(&url, &output, None)).await.unwrap();
    assert_eq!(summary.status, DownloadStatus::Downloaded, "{summary:?}");
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    assert!(!part.exists());
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_failed_single_stream_keeps_the_previous_file_and_leaves_nothing() {
    let url = single_stream_server(true).await;
    let dir = temp_dir("cut_single").await;
    let output = dir.join("file.bin");
    tokio::fs::write(&output, OLD).await.unwrap();

    let summary = session(0)
        .build()
        .unwrap()
        .execute(job(&url, &output, None))
        .await
        .unwrap();
    assert_eq!(summary.status, DownloadStatus::Failed);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), OLD);
    assert!(!part_path(&output).exists());
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_file_failing_its_checks_never_gets_the_final_name() {
    let mock = range_server().await;
    let dir = temp_dir("rejected").await;
    let output = dir.join("file.bin");
    tokio::fs::write(&output, OLD).await.unwrap();

    let summary = session(3)
        .build()
        .unwrap()
        .execute(job(
            &format!("{}/file.bin", mock.uri()),
            &output,
            Some(Rejects::first(usize::MAX)),
        ))
        .await
        .unwrap();
    assert_eq!(summary.status, DownloadStatus::Failed);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), OLD);
    assert!(!part_path(&output).exists());
    assert!(!state_path(&output).exists());
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn test_resumed_file_failing_its_checks_is_reported_as_downloaded() {
    let mock = range_server().await;
    let dir = temp_dir("resumed_rejected").await;
    let output = dir.join("file.bin");
    let url = format!("{}/file.bin", mock.uri());
    let session = session(1).build().unwrap();
    let check = Arc::new(EndlessCheck::default());
    let first = job(&url, &output, Some(check.clone()));
    interrupt_when(&session, first, || check.started.load(Ordering::SeqCst) > 0).await;

    // The resumed file is rejected: it is downloaded again whole, nothing of it is reused.
    let summary = session
        .execute(job(&url, &output, Some(Rejects::first(1))))
        .await
        .unwrap();
    assert_eq!(summary.status, DownloadStatus::Downloaded, "{summary:?}");
    assert_eq!(summary.resumed_bytes, 0);
    assert!(summary
        .discarded_state
        .unwrap()
        .contains("failed its checks"));
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// Mounts one 500 on the third chunk of `/{name}`.
async fn fail_third_chunk_once(mock: &MockServer, name: &str) {
    Mock::given(method("GET"))
        .and(path(format!("/{name}")))
        .and(header("range", "bytes=20-29"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(mock)
        .await;
}

#[tokio::test]
async fn test_state_name_of_a_file_without_extension() {
    let mock = range_server().await;
    fail_third_chunk_once(&mock, "dump").await;
    let dir = temp_dir("no_extension").await;
    let output = dir.join("dump");
    let url = format!("{}/dump", mock.uri());
    let session = session(0).build().unwrap();

    let failed = session.execute(job(&url, &output, None)).await.unwrap();
    assert_eq!(failed.status, DownloadStatus::Failed);
    assert!(!output.exists());
    assert!(dir.join("dump.part").exists());
    assert!(dir.join("dump.riprendi").exists());

    let summary = session.execute(job(&url, &output, None)).await.unwrap();
    assert_eq!(summary.status, DownloadStatus::Resumed);
    assert_eq!(summary.resumed_bytes, 20);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// riprendi 0.1 wrote into the final path, with a state named `dump..riprendi` for `dump`.
#[tokio::test]
async fn test_download_left_by_version_0_1_is_resumed() {
    for (name, state_name) in [("dump", "dump..riprendi"), ("a.gz", "a.gz.riprendi")] {
        let mock = range_server().await;
        let dir = temp_dir(&format!("v1_{name}")).await;
        let output = dir.join(name);
        let mut partial = BODY[..20].to_vec();
        partial.resize(BODY.len(), 0);
        tokio::fs::write(&output, partial).await.unwrap();
        let state = serde_json::json!({
            "version": 1,
            "total_size": BODY.len(),
            "chunk_size": 10,
            "remote": { "etag": null, "last_modified": null },
            "chunks_completed": [true, true, false, false, false],
        });
        tokio::fs::write(dir.join(state_name), state.to_string())
            .await
            .unwrap();

        let summary = session(0)
            .build()
            .unwrap()
            .execute(job(&format!("{}/{name}", mock.uri()), &output, None))
            .await
            .unwrap();
        assert_eq!(summary.status, DownloadStatus::Resumed, "{summary:?}");
        assert_eq!(summary.resumed_bytes, 20);
        assert_eq!(count_gets(&mock).await, 3);
        assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
        // Nothing else is left in the directory.
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}

#[tokio::test]
async fn test_forced_download_keeps_its_chunks_across_a_retry() {
    let mock = range_server().await;
    fail_third_chunk_once(&mock, "file.bin").await;
    let dir = temp_dir("force_retry").await;
    let output = dir.join("file.bin");
    tokio::fs::write(&output, OLD).await.unwrap();

    let summary = session(1)
        .force_download(true)
        .build()
        .unwrap()
        .execute(job(&format!("{}/file.bin", mock.uri()), &output, None))
        .await
        .unwrap();
    assert_eq!(summary.status, DownloadStatus::Forced, "{summary:?}");
    assert_eq!(summary.retries, 1);
    // 5 chunks, and the one that failed again.
    assert_eq!(count_gets(&mock).await, 6);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// `HEAD` refused: the download falls back to a single `GET`, without resume.
#[tokio::test]
async fn test_refused_get_keeps_a_download_that_can_resume() {
    let mock = range_server().await;
    fail_third_chunk_once(&mock, "file.bin").await;
    let dir = temp_dir("refused").await;
    let output = dir.join("file.bin");
    let url = format!("{}/file.bin", mock.uri());
    let session = session(0).build().unwrap();
    session.execute(job(&url, &output, None)).await.unwrap();
    let part = tokio::fs::read(part_path(&output)).await.unwrap();

    let refusing = MockServer::start().await;
    Mock::given(|_: &Request| true)
        .respond_with(ResponseTemplate::new(403))
        .mount(&refusing)
        .await;
    let refused = format!("{}/file.bin", refusing.uri());
    let summary = session.execute(job(&refused, &output, None)).await.unwrap();
    assert_eq!(summary.status, DownloadStatus::Failed);
    assert_eq!(tokio::fs::read(part_path(&output)).await.unwrap(), part);
    assert!(state_path(&output).exists());

    let summary = session.execute(job(&url, &output, None)).await.unwrap();
    assert_eq!(summary.status, DownloadStatus::Resumed, "{summary:?}");
    assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY);
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

/// A hash badly copied must not cost a valid file: the one already there is only replaced by a
/// file that passes the checks (issue #26). Checked in a single stream and in segments.
#[tokio::test]
async fn test_existing_file_failing_its_checks_is_kept_until_replaced() {
    for (name, chunk_size) in [("single", 1000), ("segmented", 10)] {
        let mock = range_server().await;
        let output = temp_dir(&format!("existing_invalid_{name}"))
            .await
            .join("file.bin");
        tokio::fs::write(&output, BODY).await.unwrap();
        let url = format!("{}/file.bin", mock.uri());
        let session = session(5).chunk_size(chunk_size).build().unwrap();

        // Never valid: skipped, downloaded once, then given up.
        let job_ = job(&url, &output, Some(Rejects::first(usize::MAX)));
        let summary = session.execute(job_).await.unwrap();
        assert_eq!(summary.status, DownloadStatus::Failed, "{name}");
        assert_eq!(summary.retries, 1, "{name}");
        assert!(count_gets(&mock).await > 0, "{name}: downloaded again");
        assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY, "{name}");
        assert!(!part_path(&output).exists(), "{name}");
        assert!(!state_path(&output).exists(), "{name}");

        // A corrupt file of the right size is replaced by the good one.
        tokio::fs::write(&output, vec![b'x'; BODY.len()])
            .await
            .unwrap();
        let job_ = job(&url, &output, Some(Rejects::first(1)));
        let summary = session.execute(job_).await.unwrap();
        assert_eq!(summary.status, DownloadStatus::Downloaded, "{name}");
        assert_eq!(tokio::fs::read(&output).await.unwrap(), BODY, "{name}");
    }
}
