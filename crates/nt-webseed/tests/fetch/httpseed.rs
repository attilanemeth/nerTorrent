use nt_core::{Id20, InfoHash};
use nt_webseed::httpseed::{Outcome, Request};

use super::redirect_cache::redirect;
use super::*;

const REQUEST_PATH: &str = "/seed.php?info_hash=hhhhhhhhhhhhhhhhhhhh&piece=0&ranges=0-1,6-7";
const FULL: &str = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nabgh";
const BUSY: &str =
    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 2\r\nConnection: close\r\n\r\n42";

fn request(seed: &str) -> Request {
    piece_request(seed, b'h', 0, &[0..=1, 6..=7])
}

fn piece_request(
    seed: &str,
    hash_byte: u8,
    piece: u32,
    ranges: &[std::ops::RangeInclusive<u32>],
) -> Request {
    let mut meta = Metainfo::from_info_bytes(
        b"d6:lengthi16e4:name5:a.bin12:piece lengthi8e6:pieces40:0000000000000000000000000000000000000000e",
    )
    .unwrap();
    meta.info_hash = InfoHash::V1(Id20([hash_byte; 20]));
    let seed = SeedUrl::parse(seed).unwrap();
    Request::new(&seed, &meta, PieceIndex(piece), ranges).unwrap()
}

async fn respond(server: &Server, path: &str, reply: &str) {
    let mut socket = server.accept().await;
    read_request_with_range(&mut socket, path, None).await;
    write_reply(&mut socket, reply).await;
}

async fn assert_data(fetcher: &Fetcher, request: &Request, expected: &[u8]) {
    let Outcome::Data(chunks) = fetcher.fetch_httpseed(request).await.unwrap() else {
        panic!("expected piece bytes");
    };
    assert_eq!(chunks.into_iter().flatten().collect::<Vec<_>>(), expected);
}

#[tokio::test]
async fn fetches_piece_ranges_without_http_range_header_and_follows_redirect() {
    let server = Server::bind().await;
    let request = request(&server.url("/seed.php"));
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let serve = async {
        respond(&server, REQUEST_PATH,
            "HTTP/1.1 302 Found\r\nLocation: /payload\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ).await;
        respond(&server, "/payload",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\nab\r\n2\r\ngh\r\n0\r\n\r\n",
        ).await;
    };
    tokio::join!(serve, assert_data(&fetcher, &request, b"abgh"));
}

#[tokio::test]
async fn reuses_the_connection_and_reconnects_before_any_piece_bytes() {
    let server = Server::bind().await;
    let request = request(&server.url("/seed.php"));
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    const KEEP_ALIVE: &str = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nabgh";
    let serve = async {
        let mut socket = server.accept().await;
        read_request_with_range(&mut socket, REQUEST_PATH, None).await;
        write_reply(&mut socket, KEEP_ALIVE).await;
        read_request_with_range(&mut socket, REQUEST_PATH, None).await;
        write_reply(&mut socket, KEEP_ALIVE.strip_suffix("abgh").unwrap()).await;
        drop(socket);

        // The retry runs on a fresh client, which keeps no idle socket: the next request
        // dials a new connection.
        server
            .respond_with_range(REQUEST_PATH, None, KEEP_ALIVE)
            .await;
        server
            .respond_with_range(REQUEST_PATH, None, KEEP_ALIVE)
            .await;
    };
    let client = async {
        for _ in 0..3 {
            assert_data(&fetcher, &request, b"abgh").await;
        }
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn reuses_permanent_redirects_and_refollows_temporary_ones() {
    let server = Server::bind().await;
    let request = request(&server.url("/seed.php"));
    for (status, permanent) in [
        (301, true),
        (308, true),
        (302, false),
        (303, false),
        (307, false),
    ] {
        let fetcher = Fetcher::new(loopback_config()).unwrap();
        let reply = redirect(status, "/payload");
        let serve = async {
            respond(&server, REQUEST_PATH, &reply).await;
            respond(&server, "/payload", FULL).await;
            if !permanent {
                respond(&server, REQUEST_PATH, &reply).await;
            }
            respond(&server, "/payload", FULL).await;
        };
        let client = async {
            for _ in 0..2 {
                assert_data(&fetcher, &request, b"abgh").await;
            }
        };
        tokio::join!(serve, client);
    }
}

#[tokio::test]
async fn caches_the_final_url_and_rebinds_forwarded_piece_parameters() {
    let server = Server::bind().await;
    let seed = server.url("/seed.php?token=seed");
    let first = request(&seed);
    let second = piece_request(&seed, 0xff, 1, &[]);
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let target = "/payload?token=cdn%2Btoken&info_hash=hhhhhhhhhhhhhhhhhhhh&piece=0&ranges=0-1,6-7";
    let serve = async {
        respond(
            &server,
            "/seed.php?token=seed&info_hash=hhhhhhhhhhhhhhhhhhhh&piece=0&ranges=0-1,6-7",
            &redirect(301, "/moved"),
        )
        .await;
        respond(&server, "/moved", &redirect(308, target)).await;
        respond(&server, target, FULL).await;
        respond(
            &server,
            &format!(
                "/payload?token=cdn%2Btoken&info_hash={}&piece=1",
                "%FF".repeat(20)
            ),
            "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nijklmnop",
        )
        .await;
    };
    let client = async {
        assert_data(&fetcher, &first, b"abgh").await;
        assert_data(&fetcher, &second, b"ijklmnop").await;
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn an_opaque_redirect_is_reused_only_for_the_original_piece_parameters() {
    let server = Server::bind().await;
    let seed = server.url("/seed.php");
    let first = request(&seed);
    let second = piece_request(&seed, b'h', 1, &[0..=1, 6..=7]);
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let serve = async {
        respond(&server, REQUEST_PATH, &redirect(301, "/static-piece-zero")).await;
        respond(&server, "/static-piece-zero", FULL).await;
        respond(
            &server,
            "/seed.php?info_hash=hhhhhhhhhhhhhhhhhhhh&piece=1&ranges=0-1,6-7",
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nijop",
        )
        .await;
    };
    let client = async {
        assert_data(&fetcher, &first, b"abgh").await;
        assert_data(&fetcher, &second, b"ijop").await;
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn caches_only_after_validated_data_and_an_all_permanent_chain() {
    let server = Server::bind().await;
    let request = request(&server.url("/seed.php"));
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let serve = async {
        for (status, reply) in [
            (
                308,
                "HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\nabc",
            ),
            (308, BUSY),
            (302, FULL),
            (308, FULL),
        ] {
            respond(&server, REQUEST_PATH, &redirect(301, "/moved")).await;
            respond(&server, "/moved", &redirect(status, "/payload")).await;
            respond(&server, "/payload", reply).await;
        }
        respond(&server, "/payload", BUSY).await;
        respond(&server, "/payload", FULL).await;
    };
    let client = async {
        assert!(matches!(
            fetcher.fetch_httpseed(&request).await,
            Err(FetchError::Response(ResponseError::WrongLength { .. }))
        ));
        assert_eq!(
            fetcher.fetch_httpseed(&request).await.unwrap(),
            Outcome::RetryAfter(Duration::from_secs(42))
        );
        for _ in 0..2 {
            assert_data(&fetcher, &request, b"abgh").await;
        }
        assert_eq!(
            fetcher.fetch_httpseed(&request).await.unwrap(),
            Outcome::RetryAfter(Duration::from_secs(42))
        );
        assert_data(&fetcher, &request, b"abgh").await;
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn evicts_on_permanent_error_or_connect_failure_and_falls_back() {
    let server = Server::bind().await;
    let request = request(&server.url("/seed.php"));
    for disconnect in [false, true] {
        let stale = Server::bind().await;
        let fetcher = Fetcher::new(loopback_config()).unwrap();
        let serve = async {
            respond(&server, REQUEST_PATH, &redirect(301, &stale.url("/stale"))).await;
            respond(&stale, "/stale", FULL).await;
            if disconnect {
                drop(stale);
            } else {
                respond(
                    &stale,
                    "/stale",
                    "HTTP/1.1 410 Gone\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            }
            for _ in 0..2 {
                respond(&server, REQUEST_PATH, FULL).await;
            }
        };
        let client = async {
            for _ in 0..3 {
                assert_data(&fetcher, &request, b"abgh").await;
            }
        };
        tokio::join!(serve, client);
    }
}

#[tokio::test]
async fn evicts_the_least_recently_used_seed_at_capacity() {
    const CAPACITY: usize = 32;
    let server = Server::bind().await;
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let requests = (0..=CAPACITY)
        .map(|index| request(&server.url(&format!("/seed.php?token={index}"))))
        .collect::<Vec<_>>();
    let sequence = (0..CAPACITY).map(|index| (index, false)).chain([
        (0, true),
        (CAPACITY, false),
        (0, true),
        (1, false),
    ]);
    for (index, cached) in sequence {
        let target = format!("/payload/{index}");
        let serve = async {
            if !cached {
                let path = format!(
                    "/seed.php?token={index}&info_hash=hhhhhhhhhhhhhhhhhhhh&piece=0&ranges=0-1,6-7"
                );
                respond(&server, &path, &redirect(301, &target)).await;
            }
            respond(&server, &target, FULL).await;
        };
        tokio::join!(serve, assert_data(&fetcher, &requests[index], b"abgh"));
    }
}

#[tokio::test]
async fn fetches_retry_delay_from_chunked_503_body() {
    let server = Server::bind().await;
    let request = request(&server.url("/seed.php"));
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let ((), result) = tokio::join!(
        respond(
            &server,
            REQUEST_PATH,
            "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 99\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n1\r\n4\r\n1\r\n2\r\n0\r\n\r\n",
        ),
        fetcher.fetch_httpseed(&request),
    );
    assert_eq!(
        result.unwrap(),
        Outcome::RetryAfter(Duration::from_secs(42))
    );
}

#[tokio::test]
async fn rejects_invalid_responses_and_oversized_retry_bodies() {
    let server = Server::bind().await;
    let request = request(&server.url("/seed.php"));
    let fetcher = Fetcher::new(FetchConfig {
        max_in_flight_bytes: 4,
        ..loopback_config()
    })
    .unwrap();
    for (reply, error) in [
        (
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n0\r\n\r\n",
            ResponseError::WrongLength {
                expected: 4,
                actual: 3,
            },
        ),
        (
            "HTTP/1.1 503 Service Unavailable\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n4\r\n0000\r\n1\r\n1\r\n0\r\n\r\n",
            ResponseError::BodyTooLarge,
        ),
        (
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 5\r\nConnection: close\r\n\r\n12345",
            ResponseError::BodyTooLarge,
        ),
        (
            "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 5\r\nContent-Length: 2\r\nConnection: close\r\n\r\n-1",
            ResponseError::InvalidRetryDelay,
        ),
        (
            "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nConnection: close\r\n\r\nabgh",
            ResponseError::Status(206),
        ),
    ] {
        let ((), result) = tokio::join!(
            respond(&server, REQUEST_PATH, reply),
            fetcher.fetch_httpseed(&request)
        );
        assert!(matches!(result, Err(FetchError::Response(actual)) if actual == error));
    }
}

#[tokio::test]
async fn enforces_address_policy_and_request_budget() {
    let request = request("http://127.0.0.1:1/seed.php");
    let fetcher = Fetcher::new(FetchConfig::default()).unwrap();
    assert!(matches!(
        fetcher.fetch_httpseed(&request).await,
        Err(FetchError::AddressBlocked)
    ));
    let fetcher = Fetcher::new(FetchConfig {
        max_in_flight_bytes: 3,
        ..loopback_config()
    })
    .unwrap();
    assert!(matches!(
        fetcher.fetch_httpseed(&request).await,
        Err(FetchError::ByteBudget)
    ));
}
