use std::future::Future;
use std::task::{Poll, Waker};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use super::*;

fn release(tag: &str, prerelease: bool, draft: bool) -> Value {
    json!({
        "tag_name": tag,
        "html_url": format!("https://github.com/{REPO}/releases/tag/{tag}"),
        "prerelease": prerelease,
        "draft": draft,
        "ignored": {"assets": []},
    })
}

#[test]
fn semver_precedence() {
    for (a, b) in [
        ("0.1.0-rc.1", "0.1.0-rc.2"),
        ("0.1.0-rc.2", "0.1.0"),
        ("0.1.0", "0.1.1"),
        ("0.1.1", "0.2.0"),
        ("1.0.0-beta.2", "1.0.0-beta.10"),
        ("1.0.0-beta.10", "1.0.0-rc.1"),
        ("1.0.0-beta", "1.0.0-beta.1"),
        ("1.0.0-123", "1.0.0-alpha"),
        (
            "1.0.0-999999999999999999999",
            "1.0.0-1000000000000000000000",
        ),
    ] {
        let (a, b) = (Version::parse(a).unwrap(), Version::parse(b).unwrap());
        assert_eq!(a.compare(&b), Ordering::Less);
        assert_eq!(b.compare(&a), Ordering::Greater);
    }
    for invalid in [
        "1.2",
        "1.2.3.4",
        "01.2.3",
        "1.2.3-",
        "1.2.3-rc.01",
        "1.2.3-rc..2",
        "1.2.3-α",
        "1.2.3+",
    ] {
        assert!(Version::parse(invalid).is_none(), "{invalid}");
    }
    let with_build = Version::parse("1.2.3+build.001").unwrap();
    assert_eq!(
        with_build.compare(&Version::parse("1.2.3").unwrap()),
        Ordering::Equal
    );
}

#[test]
fn stable_release_requires_all_fields_and_a_newer_stable_version() {
    let stable = release("v0.1.0", false, false);
    let parse =
        |release: &Value| inspect_release_response("0.0.1", &serde_json::to_vec(release).unwrap());
    let found = parse(&stable).unwrap().unwrap();
    assert_eq!(found.version, "0.1.0");
    assert_eq!(found.url, stable["html_url"].as_str().unwrap());

    for field in ["tag_name", "html_url", "prerelease", "draft"] {
        let mut missing = stable.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(parse(&missing).is_err(), "{field}");
    }
    for ignored in [
        release("0.1.0-rc.1", true, false),
        release("0.1.0-rc.1", false, false),
        release("0.1.0", true, false),
        release("0.1.0", false, true),
        release("0.0.1", false, false),
        release("0.0.0", false, false),
    ] {
        assert!(parse(&ignored).unwrap().is_none(), "{ignored}");
    }
}

#[test]
fn prerelease_build_picks_the_highest_eligible_version() {
    let mut unsafe_link = release("v1.0.0", false, false);
    unsafe_link["html_url"] =
        json!("https://github.com.example.com/owner/project/releases/tag/v1.0.0");
    let mut candidates = vec![
        release("v0.1.0-rc.2", true, false),
        release("v999.0.0", false, true),
        release("nightly-20261130", true, false),
        unsafe_link,
        release("0.1.0-rc.1", true, false),
        release("0.1.0-beta.5", true, false),
    ];
    let pick = |releases: &[Value]| {
        inspect_release_response("0.1.0-rc.1", &serde_json::to_vec(releases).unwrap())
            .unwrap()
            .unwrap()
            .version
    };
    assert_eq!(pick(&candidates), "0.1.0-rc.2");
    candidates.insert(1, release("0.1.0", false, false));
    assert_eq!(pick(&candidates), "0.1.0");
}

#[test]
fn parser_caps_the_body() {
    let mut body = serde_json::to_vec(&release("v0.1.0", false, false)).unwrap();
    body.resize(BODY_LIMIT, b' ');
    assert!(inspect_release_response("0.0.1", &body).unwrap().is_some());
    body.push(b' ');
    assert_eq!(
        inspect_release_response("0.0.1", &body)
            .unwrap_err()
            .to_string(),
        body_too_large().to_string()
    );
}

#[tokio::test(start_paused = true)]
async fn schedule_waits_for_the_jitter_then_ticks_at_the_configured_interval() {
    let now = Instant::now();
    assert_eq!(startup_delay(UNIX_EPOCH), Duration::from_secs(60));
    // 33_000 % 541 == 540. A multiple of 100 ns, because `SystemTime` on Windows counts
    // in 100 ns units and would round a smaller offset down.
    let delay = startup_delay(UNIX_EPOCH + Duration::from_nanos(33_000));
    assert_eq!(delay, Duration::from_secs(600));
    let period = Duration::from_secs(3600);
    let mut ticks = schedule(now, delay, period);
    {
        let mut first = std::pin::pin!(ticks.tick());
        let mut context = std::task::Context::from_waker(Waker::noop());
        assert_eq!(first.as_mut().poll(&mut context), Poll::Pending);
        tokio::time::advance(delay - Duration::from_secs(1)).await;
        assert_eq!(first.as_mut().poll(&mut context), Poll::Pending);
    }
    assert_eq!(ticks.tick().await, now + delay);
    assert_eq!(ticks.tick().await, now + delay + period);
}

async fn mock_server(response: Vec<u8>) -> (String, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut headers = Vec::new();
        let mut buf = [0; 1024];
        while !headers.ends_with(b"\r\n\r\n") {
            let n = socket.read(&mut buf).await.unwrap();
            assert!(n > 0 && headers.len() < 4096, "invalid mock request");
            headers.extend_from_slice(&buf[..n]);
        }
        // The client may close as soon as it sees an oversized body.
        let _ = socket.write_all(&response).await;
        String::from_utf8(headers).unwrap()
    });
    (base, task)
}

#[tokio::test]
async fn release_request_uses_the_expected_endpoint_and_headers() {
    for (version, endpoint, body) in [
        ("0.0.1", "releases/latest", release("v0.1.0", false, false)),
        (
            "0.1.0-rc.1",
            "releases?per_page=10",
            json!([release("v0.1.0", false, false)]),
        ),
    ] {
        let body = body.to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let (base, request) = mock_server(response.into_bytes()).await;
        let client = ReleaseClient::for_test(&base, version);
        assert_eq!(client.fetch().await.unwrap().unwrap().version, "0.1.0");
        let request = request.await.unwrap();
        let mut lines = request.lines();
        assert_eq!(
            lines.next().unwrap(),
            format!("GET /repos/{REPO}/{endpoint} HTTP/1.1")
        );
        let headers: Vec<_> = lines.map(str::to_ascii_lowercase).collect();
        assert!(headers.contains(&format!("user-agent: ntd/{version}")));
        assert!(
            headers
                .iter()
                .any(|line| line == "accept: application/vnd.github+json")
        );
    }
}

#[tokio::test]
async fn oversized_stream_is_rejected_without_a_content_length() {
    let len = BODY_LIMIT + 1;
    let mut response =
        format!("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{len:x}\r\n").into_bytes();
    response.resize(response.len() + len, b' ');
    response.extend_from_slice(b"\r\n0\r\n\r\n");
    let (base, request) = mock_server(response).await;
    let error = ReleaseClient::for_test(&base, "0.0.1")
        .fetch()
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), body_too_large().to_string());
    request.await.unwrap();
}
