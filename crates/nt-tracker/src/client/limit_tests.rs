use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::tests::{LAN_POLICY, req, test_cfg};
use super::*;

#[tokio::test]
async fn http_chunked_body_at_byte_limit() {
    for count in [7, 8, 9] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            receive_http_request(&mut stream).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n1\r\nx\r\n{:x}\r\n{}\r\n0\r\n\r\n",
                count - 1,
                "x".repeat(count - 1),
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        let tracker = HttpTracker::new(
            &format!("http://{endpoint}/announce"),
            &ClientConfig {
                max_response_len: 8,
                ..test_cfg()
            },
        )
        .unwrap();
        let result = tracker
            .get(parse_url(&tracker.url).unwrap(), true, None)
            .await;
        if count <= 8 {
            assert_eq!(result.unwrap().body.len(), count);
        } else {
            assert!(matches!(result, Err(TrackerError::ResponseTooLarge)));
        }
        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
    }
}

pub(super) async fn receive_http_request(stream: &mut (impl tokio::io::AsyncRead + Unpin)) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(stream.read_u8().await.unwrap());
    }
}

#[tokio::test]
async fn http_redirect_limit_bounds_requests() {
    for redirects in [1, 2, 3] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for index in 0..=redirects.min(2) {
                let (mut stream, _) = listener.accept().await.unwrap();
                receive_http_request(&mut stream).await;
                let response = if index < redirects {
                    format!(
                        "HTTP/1.1 302 Found\r\nLocation: /{index}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                } else {
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nde".into()
                };
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let tracker = HttpTracker::new_with_limits_and_policy(
            &format!("http://{endpoint}/announce"),
            &test_cfg(),
            ClientLimits {
                http_redirects: 2,
                ..ClientLimits::default()
            },
            LAN_POLICY,
        )
        .unwrap();
        assert_eq!(tracker.announce(&req()).await.is_ok(), redirects <= 2);
        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn http_total_timeout_includes_a_stalled_body() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    let (release, blocked) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        receive_http_request(&mut stream).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nd")
            .await
            .unwrap();
        blocked.await.unwrap();
    });
    let tracker = HttpTracker::new(
        &format!("http://{endpoint}/announce"),
        &ClientConfig {
            http_timeout: Duration::from_millis(100),
            ..test_cfg()
        },
    )
    .unwrap();
    assert_eq!(tracker.announce(&req()).await, Err(TrackerError::Timeout));
    release.send(()).unwrap();
    server.await.unwrap();
}

#[test]
fn standalone_connection_cache_replaces_the_oldest_at_capacity() {
    let cache = ConnectionCache::with_capacity_limit(2);
    let start = Instant::now();
    for i in 1..=3 {
        cache.insert(
            ([192, 0, 2, i], 80).into(),
            ConnectionId::new(u64::from(i), start + Duration::from_secs(u64::from(i))),
        );
        assert_eq!(cache.lock().len(), usize::from(i).min(2));
    }
    assert!(
        cache
            .get(([192, 0, 2, 1], 80).into(), start + Duration::from_secs(3))
            .is_none()
    );
    assert!(
        cache
            .get(([192, 0, 2, 2], 80).into(), start + Duration::from_secs(3))
            .is_some()
    );
}
