use riprendi::SessionBuilder;
use std::time::Duration;

#[tokio::test]
async fn test_builder_configuration() {
    let session = SessionBuilder::new()
        .user_agent("test-agent/1.0")
        .global_max_connections(50)
        .chunk_size(1024)
        .save_state_interval(Duration::from_secs(10))
        .follow_redirects(false)
        .build()
        .expect("Failed to build session");

    // We need to verify the fields.
    // Since fields in Session are public (or should be for verification if we strictly follow "assert that the settings... are correctly stored"),
    // check lib.rs again.
    // In lib.rs:
    // pub struct Session {
    //    pub client: reqwest::Client,
    //    pub global_semaphore: Arc<Semaphore>,
    //    pub save_state_interval: Duration,
    //    pub chunk_size: u64,
    // }
    //
    // user_agent and follow_redirects are baked into `client`, so hard to assert directly without inspection or private field access.
    // However, I can assert `session.save_state_interval`, `session.chunk_size` and semaphore permits.

    assert_eq!(session.chunk_size(), 1024);
    assert_eq!(session.save_state_interval(), Duration::from_secs(10));
    assert_eq!(session.global_max_connections(), 50);
}

#[test]
fn test_zero_chunk_size_is_rejected() {
    let err = SessionBuilder::new().chunk_size(0).build().err().unwrap();
    assert!(err.to_string().contains("chunk_size"), "{err}");
}

#[test]
fn test_zero_max_connections_is_rejected() {
    let err = SessionBuilder::new()
        .global_max_connections(0)
        .build()
        .err()
        .unwrap();
    assert!(err.to_string().contains("global_max_connections"), "{err}");
}

/// The futures of a download must be `Send`, so that callers can `tokio::spawn` them (the
/// Python bindings do). A `std::sync` guard held across an `.await` breaks this.
#[test]
fn test_download_futures_are_send() {
    fn assert_send<T: Send>(_: &T) {}
    let session = SessionBuilder::new().build().unwrap();
    let download = session.download("http://localhost/x".to_string(), None);
    assert_send(&download);
    let all = session.execute_all(vec![session.job("http://localhost/y", None)]);
    assert_send(&all);
}
