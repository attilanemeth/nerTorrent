use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;

use ntweb::test_util::{MemoryListener, assert_closed, exchange};
use tokio::io::{AsyncBufReadExt, BufReader, DuplexStream};

use super::HttpState;
use crate::config::{Config, RpcConfig};
use crate::testutil::TestDaemon;

const REMOTE: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
const INFO: &str = "GET /api/v1/info HTTP/1.1\r\nHost: localhost\r\n\r\n";
const VALID_BASIC: &str = "Authorization: Basic YWxpY2U6c2VjcmV0\r\n";
const WRONG_BASIC: &str = "Authorization: Basic YWxpY2U6d3Jvbmc=\r\n";

fn listener(daemon: &TestDaemon) -> MemoryListener {
    let config = Config {
        rpc: RpcConfig {
            username: "alice".into(),
            password: "secret".into(),
            ..RpcConfig::default()
        },
        ..Config::default()
    };
    let state = HttpState::from_config(daemon.rpc(), &config);
    MemoryListener::start(move |peer, request| {
        let state = Arc::clone(&state);
        async move { state.handle(peer, request).await }
    })
}

async fn connect(server: &MemoryListener) -> BufReader<DuplexStream> {
    let mut client = server.connect(REMOTE).await;
    assert!(
        exchange(&mut client, INFO)
            .await
            .starts_with("HTTP/1.1 200")
    );
    client
}

async fn fill_quota(server: &MemoryListener) -> Vec<BufReader<DuplexStream>> {
    let mut clients = Vec::new();
    for _ in 0..8 {
        clients.push(connect(server).await);
    }
    assert_closed(&mut server.connect(REMOTE).await).await;
    clients
}

fn rpc_request(auth: &str, session: &str) -> String {
    let body = r#"{"method":"session-get"}"#;
    format!(
        "POST /transmission/rpc HTTP/1.1\r\nHost: localhost\r\n{auth}{session}\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test(start_paused = true)]
async fn basic_rpc_authentication_releases_pre_login_slots_even_on_session_conflict() {
    let daemon = TestDaemon::start_without_sockets();
    let server = listener(&daemon);
    let mut clients = fill_quota(&server).await;

    let wrong = rpc_request(WRONG_BASIC, "");
    let headers = exchange(&mut clients[0], &wrong).await;
    assert!(headers.starts_with("HTTP/1.1 401"));
    assert_closed(&mut server.connect(REMOTE).await).await;

    let handshake = rpc_request(VALID_BASIC, "");
    let headers = exchange(&mut clients[0], &handshake).await;
    assert!(headers.starts_with("HTTP/1.1 409"));
    let session_id = headers
        .lines()
        .find_map(|line| line.strip_prefix("x-transmission-session-id: "))
        .expect("Transmission session ID");
    clients.push(connect(&server).await);
    assert_closed(&mut server.connect(REMOTE).await).await;

    let rpc = rpc_request(
        VALID_BASIC,
        &format!("X-Transmission-Session-Id: {session_id}\r\n"),
    );
    let headers = exchange(&mut clients[1], &rpc).await;
    assert!(headers.starts_with("HTTP/1.1 200"));
    clients.push(connect(&server).await);
    server.stop().await;
    daemon.stop().await;
}

#[tokio::test(start_paused = true)]
async fn authenticated_sse_releases_a_pre_login_slot_while_streaming() {
    let daemon = TestDaemon::start_without_sockets();
    let server = listener(&daemon);
    let mut clients = fill_quota(&server).await;

    let request = |auth| format!("GET /api/v1/events HTTP/1.1\r\nHost: localhost\r\n{auth}\r\n");
    let headers = exchange(&mut clients[0], &request(WRONG_BASIC)).await;
    assert!(headers.starts_with("HTTP/1.1 401"));
    assert_closed(&mut server.connect(REMOTE).await).await;

    let headers = exchange(&mut clients[0], &request(VALID_BASIC)).await;
    assert!(headers.starts_with("HTTP/1.1 200"));
    assert!(headers.contains("content-type: text/event-stream\r\n"));
    let mut line = String::new();
    clients[0].read_line(&mut line).await.expect("chunk size");
    line.clear();
    clients[0]
        .read_line(&mut line)
        .await
        .expect("initial SSE event");
    assert_eq!(line, "event: snapshot\n");
    clients.push(connect(&server).await);
    server.stop().await;
    daemon.stop().await;
}
