#![cfg(feature = "fetch")]
#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::net::{IpAddr, Ipv6Addr};
use std::num::NonZeroU32;
use std::process::Command;
use std::time::{Duration, Instant};

use nt_core::{BlockRef, PieceIndex};
use nt_metainfo::Metainfo;
use nt_webseed::fetch::{AddressFilter, FetchConfig, FetchError, Fetcher, Seed};
use nt_webseed::planner::{Plan, Planner};
use nt_webseed::response::ResponseError;
use nt_webseed::url::{SeedUrl, TorrentPaths};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

const TEST_DEADLINE: Duration = Duration::from_secs(10);
const PARTIAL: &str = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/8\r\nContent-Length: 4\r\nConnection: close\r\n\r\nabcd";

#[path = "fetch/httpseed.rs"]
mod httpseed;
#[path = "fetch/pooling.rs"]
mod pooling;
#[path = "fetch/redirect_cache.rs"]
mod redirect_cache;

fn loopback_config() -> FetchConfig {
    FetchConfig {
        address_filter: AddressFilter::AllowLocal,
        ..FetchConfig::default()
    }
}

fn fixture() -> (TorrentPaths, Plan) {
    let meta = Metainfo::from_info_bytes(
        b"d6:lengthi8e4:name5:a.bin12:piece lengthi8e6:pieces20:00000000000000000000e",
    )
    .unwrap();
    let paths = TorrentPaths::from_metainfo(&meta).unwrap();
    let plan = Planner::new(&meta, NonZeroU32::new(4).unwrap())
        .plan_blocks(&[
            BlockRef {
                piece: PieceIndex(0),
                offset: 0,
                len: 2,
            },
            BlockRef {
                piece: PieceIndex(0),
                offset: 2,
                len: 2,
            },
            BlockRef {
                piece: PieceIndex(0),
                offset: 4,
                len: 4,
            },
        ])
        .unwrap();
    (paths, plan)
}

struct Server(TcpListener);

impl Server {
    async fn bind() -> Self {
        Self(
            TcpListener::bind(("127.0.0.1", 0))
                .await
                .expect("loopback bind requires socket access"),
        )
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.0.local_addr().unwrap(), path)
    }

    fn seed(&self, path: &str) -> Seed {
        Seed::new(SeedUrl::parse(&self.url(path)).unwrap())
    }

    async fn accept(&self) -> BufReader<TcpStream> {
        let (socket, _) = timeout(TEST_DEADLINE, self.0.accept())
            .await
            .unwrap()
            .unwrap();
        BufReader::new(socket)
    }

    async fn respond(&self, path: &str, range: &str, reply: &str) {
        let mut socket = self.accept().await;
        read_request(&mut socket, path, range).await;
        write_reply(&mut socket, reply).await;
    }
}

impl Server {
    async fn respond_with_range(&self, path: &str, range: Option<&str>, reply: &str) {
        let mut socket = self.accept().await;
        read_request_with_range(&mut socket, path, range).await;
        write_reply(&mut socket, reply).await;
    }
}

async fn read_request(socket: &mut BufReader<TcpStream>, path: &str, range: &str) {
    read_request_with_range(socket, path, Some(range)).await;
}

async fn read_request_with_range(
    socket: &mut BufReader<TcpStream>,
    path: &str,
    range: Option<&str>,
) {
    timeout(TEST_DEADLINE, async {
        let mut line = String::new();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        assert_eq!(line, format!("GET {path} HTTP/1.1\r\n"));
        let mut range_seen = false;
        let mut identity_seen = false;
        loop {
            line.clear();
            assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("range") {
                assert_eq!(Some(value.trim()), range);
                range_seen = true;
            }
            if name.eq_ignore_ascii_case("accept-encoding") {
                assert_eq!(value.trim(), "identity");
                identity_seen = true;
            }
        }
        assert_eq!(range_seen, range.is_some());
        assert!(identity_seen);
    })
    .await
    .unwrap();
}

async fn write_reply(socket: &mut BufReader<TcpStream>, response: &str) {
    timeout(
        TEST_DEADLINE,
        socket.get_mut().write_all(response.as_bytes()),
    )
    .await
    .unwrap()
    .unwrap();
}

#[tokio::test]
async fn validates_ranges_splits_blocks_and_reuses_the_connection() {
    let server = Server::bind().await;
    let port = server.0.local_addr().unwrap().port();
    let mut seed =
        Seed::new(SeedUrl::parse(&format!("http://localhost:{port}/?token=a%2Fb")).unwrap());
    let (paths, plan) = fixture();
    let fetcher = Fetcher::new(loopback_config()).unwrap();

    let serve = async {
        let mut socket = server.accept().await;
        read_request(&mut socket, "/a.bin?token=a%2Fb", "bytes=0-3").await;
        write_reply(&mut socket,
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/8\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n3\r\nbcd\r\n0\r\n\r\n"
        ).await;
        read_request(&mut socket, "/a.bin?token=a%2Fb", "bytes=4-7").await;
        write_reply(&mut socket,
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 4-7/8\r\nContent-Length: 4\r\n\r\nefgh"
        ).await;
    };
    let client = async {
        let first = fetcher
            .fetch(&mut seed, &paths, &plan.requests[0])
            .await
            .unwrap();
        let second = fetcher
            .fetch(&mut seed, &paths, &plan.requests[1])
            .await
            .unwrap();
        assert_eq!(first.len(), plan.requests[0].spans().len());
        let received: Vec<_> = first
            .iter()
            .chain(&second)
            .flat_map(|chunk| {
                chunk.bytes.iter().enumerate().map(|(index, byte)| {
                    (
                        chunk.span.block.offset,
                        chunk.span.offset + index as u32,
                        *byte,
                    )
                })
            })
            .collect();
        assert_eq!(
            received,
            [
                (0, 0, b'a'),
                (0, 1, b'b'),
                (2, 0, b'c'),
                (2, 1, b'd'),
                (4, 0, b'e'),
                (4, 1, b'f'),
                (4, 2, b'g'),
                (4, 3, b'h'),
            ]
        );
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn backs_off_after_500_then_recovers() {
    let server = Server::bind().await;
    let mut seed = server.seed("/a.bin");
    let (paths, plan) = fixture();
    let fetcher = Fetcher::new(FetchConfig {
        initial_backoff: Duration::from_millis(200),
        ..loopback_config()
    })
    .unwrap();
    let request = &plan.requests[0];
    let serve = async {
        server.respond("/a.bin", "bytes=0-3",
            "HTTP/1.1 500 Internal Server Error\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
        ).await;
        server.respond("/a.bin", "bytes=0-3", PARTIAL).await;
    };
    let client = async {
        let error = fetcher.fetch(&mut seed, &paths, request).await.unwrap_err();
        assert!(error.is_retryable());
        assert!(matches!(
            error,
            FetchError::Response(ResponseError::Status(500))
        ));
        let error = fetcher.fetch(&mut seed, &paths, request).await.unwrap_err();
        let FetchError::Backoff(delay) = error else {
            panic!("expected backoff, got {error}");
        };
        sleep(delay).await;
        assert!(fetcher.fetch(&mut seed, &paths, request).await.is_ok());
        assert!(seed.retry_in(Instant::now()).is_zero());
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn backs_off_for_retry_after_on_503() {
    let server = Server::bind().await;
    let (paths, plan) = fixture();
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let request = &plan.requests[0];
    let mut seed = server.seed("/a.bin");
    let before = Instant::now();

    let ((), result) = tokio::join!(
        server.respond(
            "/a.bin",
            "bytes=0-3",
            "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 120\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        ),
        fetcher.fetch(&mut seed, &paths, request),
    );
    let FetchError::Unavailable { retry_after } = result.unwrap_err() else {
        panic!("expected a Retry-After delay");
    };
    assert_eq!(retry_after, Duration::from_secs(120));
    assert_eq!(seed.retry_in(before), retry_after);
    assert!(matches!(
        fetcher.fetch(&mut seed, &paths, request).await,
        Err(FetchError::Backoff(remaining)) if !remaining.is_zero() && remaining <= retry_after
    ));
}

#[tokio::test]
async fn follows_relative_and_absolute_redirects_and_stops_at_the_limit() {
    let server = Server::bind().await;
    let mut seed = server.seed("/sub/start");
    let (paths, plan) = fixture();
    let request = &plan.requests[0];
    let fetcher = Fetcher::new(FetchConfig {
        max_redirects: 2,
        ..loopback_config()
    })
    .unwrap();
    let absolute = server.url("/file?token=a%2Fb");
    let serve = async {
        for allow_final in [true, false] {
            server.respond("/sub/start", "bytes=0-3",
                "HTTP/1.1 302 Found\r\nLocation: ../next\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
            ).await;
            server.respond("/next", "bytes=0-3",
                &format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {absolute}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
            ).await;
            let final_reply = if allow_final {
                PARTIAL
            } else {
                "HTTP/1.1 308 Permanent Redirect\r\nLocation: /sub/start\r\nContent-Length: 0\r\n\r\n"
            };
            server
                .respond("/file?token=a%2Fb", "bytes=0-3", final_reply)
                .await;
        }
    };
    let client = async {
        assert!(fetcher.fetch(&mut seed, &paths, request).await.is_ok());
        assert!(matches!(
            fetcher.fetch(&mut seed, &paths, request).await,
            Err(FetchError::Response(ResponseError::TooManyRedirects))
        ));
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn allow_local_follows_redirects_between_loopback_literals_and_hostnames() {
    let origin = Server(TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap());
    let target = Server::bind().await;
    let port = target.0.local_addr().unwrap().port();
    let mut seed = origin.seed("/start");
    let (paths, plan) = fixture();
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let to_hostname = format!(
        "HTTP/1.1 302 Found\r\nLocation: http://localhost:{port}/next\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    let to_literal = format!(
        "HTTP/1.1 302 Found\r\nLocation: {}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        target.url("/file")
    );
    let serve = async {
        origin.respond("/start", "bytes=0-3", &to_hostname).await;
        // IPv4 and IPv6 listeners can be assigned the same port.
        drop(origin);
        target.respond("/next", "bytes=0-3", &to_literal).await;
        target.respond("/file", "bytes=0-3", PARTIAL).await;
    };
    let ((), result) = tokio::join!(serve, fetcher.fetch(&mut seed, &paths, &plan.requests[0]));
    let body: Vec<_> = result
        .unwrap()
        .into_iter()
        .flat_map(|chunk| chunk.bytes)
        .collect();
    assert_eq!(body, b"abcd");
}

#[tokio::test]
async fn rejects_redirect_to_untrusted_ipv4_loopback() {
    let server = Server(TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap());
    let target = Server::bind().await;
    let mut seed = server.seed("/start");
    let (paths, plan) = fixture();
    let fetcher = Fetcher::new(FetchConfig {
        address_filter: AddressFilter::AllowIp(IpAddr::V6(Ipv6Addr::LOCALHOST)),
        request_timeout: TEST_DEADLINE,
        ..FetchConfig::default()
    })
    .unwrap();
    let reply = format!(
        "HTTP/1.1 302 Found\r\nLocation: {}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        target.url("/private")
    );
    let ((), result) = tokio::join!(server.respond("/start", "bytes=0-3", &reply), async {
        tokio::select! {
            result = fetcher.fetch(&mut seed, &paths, &plan.requests[0]) => result,
            _ = target.accept() => panic!("redirect opened a connection to the blocked target"),
        }
    },);
    assert!(matches!(result, Err(FetchError::AddressBlocked)));
}

#[tokio::test]
async fn blocks_non_public_ip_literals_and_system_host_answers_by_default() {
    let (paths, plan) = fixture();
    let request = &plan.requests[0];
    let fetcher = Fetcher::new(FetchConfig::default()).unwrap();
    for host in ["127.0.0.1", "localhost"] {
        let mut seed = Seed::new(SeedUrl::parse(&format!("http://{host}/a.bin")).unwrap());
        let error = fetcher.fetch(&mut seed, &paths, request).await.unwrap_err();
        assert!(
            matches!(error, FetchError::AddressBlocked),
            "{host}: {error:?}"
        );
        assert!(seed.retry_in(Instant::now()).is_zero());
    }
}

#[tokio::test]
async fn ignores_http_and_https_proxy_environment() {
    const CHILD: &str = "NT_WEBSEED_PROXY_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Scope the proxy settings to a fresh process so parallel tests keep their own environment.
        const PROXY: &str = "http://127.0.0.1:1";
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ignores_http_and_https_proxy_environment",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("HTTP_PROXY", PROXY)
            .env("HTTPS_PROXY", PROXY)
            .env_remove("http_proxy")
            .env_remove("https_proxy")
            .env_remove("NO_PROXY")
            .env_remove("no_proxy")
            .env_remove("REQUEST_METHOD")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return;
    }

    let (paths, plan) = fixture();
    let request = &plan.requests[0];
    let fetcher = Fetcher::new(FetchConfig::default()).unwrap();
    for scheme in ["http", "https"] {
        // A proxy would dial its own configured address instead of resolving this host.
        let mut seed = Seed::new(SeedUrl::parse(&format!("{scheme}://localhost/a.bin")).unwrap());
        let error = fetcher.fetch(&mut seed, &paths, request).await.unwrap_err();
        assert!(
            matches!(error, FetchError::AddressBlocked),
            "{scheme}: {error:?}"
        );
    }
}

#[tokio::test]
async fn rejects_an_oversize_chunked_body() {
    let server = Server::bind().await;
    let mut seed = server.seed("/a.bin");
    let (paths, plan) = fixture();
    let fetcher = Fetcher::new(FetchConfig {
        max_body_bytes: 8,
        ..loopback_config()
    })
    .unwrap();
    let ((), result) = tokio::join!(
        server.respond(
            "/a.bin",
            "bytes=0-3",
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/8\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n6\r\ndefghi\r\n0\r\n\r\n",
        ),
        fetcher.fetch(&mut seed, &paths, &plan.requests[0]),
    );
    assert!(matches!(
        result,
        Err(FetchError::Response(ResponseError::BodyTooLarge))
    ));
}

#[tokio::test]
async fn times_out_while_reading_a_slow_body() {
    let server = Server::bind().await;
    let mut seed = server.seed("/slow");
    let (paths, plan) = fixture();
    let fetcher = Fetcher::new(FetchConfig {
        request_timeout: Duration::from_millis(500),
        ..loopback_config()
    })
    .unwrap();
    let mut fetch = Box::pin(fetcher.fetch(&mut seed, &paths, &plan.requests[0]));
    let start = async {
        let mut socket = server.accept().await;
        read_request(&mut socket, "/slow", "bytes=0-3").await;
        write_reply(&mut socket, PARTIAL.strip_suffix("bcd").unwrap()).await;
        socket
    };
    let _socket = tokio::select! {
        socket = start => socket,
        result = &mut fetch => panic!("request finished before server response: {result:?}"),
    };
    let error = fetch.await.unwrap_err();
    assert!(matches!(error, FetchError::Timeout));
    assert!(error.is_retryable());
    assert!(!seed.retry_in(Instant::now()).is_zero());
}

#[tokio::test]
async fn dropping_a_slow_fetch_releases_the_byte_budget() {
    let server = Server::bind().await;
    let mut slow = server.seed("/slow");
    let mut fast = server.seed("/fast");
    let (paths, plan) = fixture();
    let fetcher = Fetcher::new(FetchConfig {
        max_in_flight_bytes: 4,
        ..loopback_config()
    })
    .unwrap();
    let request = &plan.requests[0];
    let mut fetch = Box::pin(fetcher.fetch(&mut slow, &paths, request));
    let start = async {
        let mut socket = server.accept().await;
        read_request(&mut socket, "/slow", "bytes=0-3").await;
        write_reply(&mut socket, PARTIAL.strip_suffix("bcd").unwrap()).await;
        socket
    };
    let _socket = tokio::select! {
        socket = start => socket,
        result = &mut fetch => panic!("slow request finished early: {result:?}"),
    };
    let mut waiting = Box::pin(fetcher.fetch(&mut fast, &paths, request));
    tokio::select! {
        _ = sleep(Duration::from_millis(25)) => {}
        result = &mut fetch => panic!("slow request finished early: {result:?}"),
        result = &mut waiting => panic!("request completed without byte permits: {result:?}"),
        _ = server.accept() => panic!("request opened a connection without byte permits"),
    }
    drop(fetch);
    assert!(slow.retry_in(Instant::now()).is_zero());

    let ((), result) = tokio::join!(
        server.respond("/fast", "bytes=0-3", PARTIAL),
        timeout(TEST_DEADLINE, waiting),
    );
    assert!(result.unwrap().is_ok());
}
