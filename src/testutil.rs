//! Test-only helpers shared across module unit tests.

#![cfg(test)]

use std::net::SocketAddr;

/// Spawn an axum mock server on an ephemeral loopback port.
pub async fn spawn_mock(app: axum::Router) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    // Give the server task a moment to be polled (not strictly required —
    // the listener is already bound and queued connections are accepted).
    tokio::task::yield_now().await;
    addr
}

/// Poll `check` until it returns true or `timeout` elapses.
pub async fn wait_until<F: FnMut() -> bool>(mut check: F, timeout: std::time::Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if check() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}
