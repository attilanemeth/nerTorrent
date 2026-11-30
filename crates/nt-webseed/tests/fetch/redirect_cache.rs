use std::fmt::Write as _;

use super::*;

const FULL: &str = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nabcd";

fn multi_file_fixture(count: usize) -> (TorrentPaths, Plan) {
    let mut info = String::from("d5:filesl");
    for index in 0..count {
        write!(info, "d6:lengthi4e4:pathl3:{index:03}ee").unwrap();
    }
    info.push_str("e4:name4:root12:piece lengthi2048e6:pieces20:00000000000000000000e");
    let meta = Metainfo::from_info_bytes(info.as_bytes()).unwrap();
    let paths = TorrentPaths::from_metainfo(&meta).unwrap();
    let plan = Planner::new(&meta, NonZeroU32::new(4).unwrap())
        .plan_piece(PieceIndex(0))
        .unwrap();
    (paths, plan)
}

pub(super) fn redirect(status: u16, location: &str) -> String {
    format!(
        "HTTP/1.1 {status} Redirect\r\nLocation: {location}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    )
}

#[tokio::test]
async fn caches_301_and_308_and_revisits_temporary_redirects() {
    let server = Server::bind().await;
    let (paths, plan) = fixture();
    let request = &plan.requests[0];
    let fetcher = Fetcher::new(loopback_config()).unwrap();

    for (status, permanent) in [
        (301, true),
        (308, true),
        (302, false),
        (303, false),
        (307, false),
    ] {
        let mut seed = server.seed("/start");
        let reply = redirect(status, "/file");
        let serve = async {
            server.respond("/start", "bytes=0-3", &reply).await;
            server.respond("/file", "bytes=0-3", PARTIAL).await;
            if !permanent {
                server.respond("/start", "bytes=0-3", &reply).await;
            }
            server.respond("/file", "bytes=0-3", PARTIAL).await;
        };
        let client = async {
            for _ in 0..2 {
                fetcher.fetch(&mut seed, &paths, request).await.unwrap();
                assert_eq!(
                    seed.redirect_cache_len(),
                    usize::from(permanent),
                    "HTTP {status}"
                );
            }
        };
        tokio::join!(serve, client);
    }
}

#[tokio::test]
async fn caches_only_the_final_url_of_a_successful_permanent_chain() {
    let server = Server::bind().await;
    let (paths, plan) = fixture();
    let request = &plan.requests[0];
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let mut seed = server.seed("/start");

    let serve = async {
        for (status, reply) in [(308, FULL), (302, PARTIAL), (308, PARTIAL)] {
            server
                .respond("/start", "bytes=0-3", &redirect(301, "/next"))
                .await;
            server
                .respond("/next", "bytes=0-3", &redirect(status, "/file"))
                .await;
            server.respond("/file", "bytes=0-3", reply).await;
        }
        server.respond("/file", "bytes=0-3", PARTIAL).await;
    };
    let client = async {
        assert!(matches!(
            fetcher.fetch(&mut seed, &paths, request).await,
            Err(FetchError::Response(ResponseError::UnexpectedFullResponse))
        ));
        assert_eq!(seed.redirect_cache_len(), 0);
        for expected in [0, 1, 1] {
            fetcher.fetch(&mut seed, &paths, request).await.unwrap();
            assert_eq!(seed.redirect_cache_len(), expected);
        }
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn evicts_permanently_failed_targets_and_retries_the_original() {
    let server = Server::bind().await;
    let (paths, plan) = fixture();
    let request = &plan.requests[0];
    let fetcher = Fetcher::new(loopback_config()).unwrap();

    for status in [404, 410, 429] {
        let mut seed = server.seed("/start");
        let serve =
            async {
                server
                    .respond("/start", "bytes=0-3", &redirect(301, "/old"))
                    .await;
                server.respond("/old", "bytes=0-3", PARTIAL).await;
                server.respond("/old", "bytes=0-3", &format!(
                "HTTP/1.1 {status} Failed\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
            )).await;
                server.respond("/start", "bytes=0-3", PARTIAL).await;
                server.respond("/start", "bytes=0-3", PARTIAL).await;
            };
        let client = async {
            for expected in [1, 0, 0] {
                fetcher.fetch(&mut seed, &paths, request).await.unwrap();
                assert_eq!(seed.redirect_cache_len(), expected);
            }
        };
        tokio::join!(serve, client);
    }
}

#[tokio::test]
async fn evicts_a_target_that_disconnects_and_relearns_the_redirect() {
    let server = Server::bind().await;
    let mut seed = server.seed("/start");
    let (paths, plan) = fixture();
    let request = &plan.requests[0];
    let fetcher = Fetcher::new(loopback_config()).unwrap();

    let serve = async {
        server
            .respond("/start", "bytes=0-3", &redirect(301, "/old"))
            .await;
        server.respond("/old", "bytes=0-3", PARTIAL).await;
        let mut socket = server.accept().await;
        read_request(&mut socket, "/old", "bytes=0-3").await;
        drop(socket);
        server
            .respond("/start", "bytes=0-3", &redirect(308, "/new"))
            .await;
        server.respond("/new", "bytes=0-3", PARTIAL).await;
        server.respond("/new", "bytes=0-3", PARTIAL).await;
    };
    let client = async {
        for _ in 0..3 {
            fetcher.fetch(&mut seed, &paths, request).await.unwrap();
            assert_eq!(seed.redirect_cache_len(), 1);
            assert!(seed.retry_in(Instant::now()).is_zero());
        }
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn shares_the_hop_limit_between_the_cached_attempt_and_fallback() {
    let server = Server::bind().await;
    let mut seed = server.seed("/start");
    let (paths, plan) = fixture();
    let request = &plan.requests[0];
    let fetcher = Fetcher::new(FetchConfig {
        max_redirects: 1,
        ..loopback_config()
    })
    .unwrap();

    let serve = async {
        let reply = redirect(301, "/target");
        server.respond("/start", "bytes=0-3", &reply).await;
        server.respond("/target", "bytes=0-3", PARTIAL).await;
        server
            .respond("/target", "bytes=0-3", &redirect(302, "/gone"))
            .await;
        server
            .respond(
                "/gone",
                "bytes=0-3",
                "HTTP/1.1 410 Gone\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
            )
            .await;
        server.respond("/start", "bytes=0-3", &reply).await;
    };
    let client = async {
        fetcher.fetch(&mut seed, &paths, request).await.unwrap();
        assert!(matches!(
            fetcher.fetch(&mut seed, &paths, request).await,
            Err(FetchError::Response(ResponseError::TooManyRedirects))
        ));
        assert_eq!(seed.redirect_cache_len(), 0);
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn caches_multi_file_targets_independently_and_evicts_the_least_recently_used() {
    const CAPACITY: usize = 256;
    let (paths, plan) = multi_file_fixture(CAPACITY + 1);
    assert_eq!(plan.requests.len(), CAPACITY + 1);
    let server = Server::bind().await;
    let mut seed = server.seed("/");
    let fetcher = Fetcher::new(loopback_config()).unwrap();

    let respond_for_file = |index, cached: bool| {
        let server = &server;
        async move {
            let target = format!("/cdn/{index:03}");
            if !cached {
                server
                    .respond(
                        &format!("/root/{index:03}"),
                        "bytes=0-3",
                        &redirect(301, &target),
                    )
                    .await;
            }
            server.respond(&target, "bytes=0-3", FULL).await;
        }
    };
    let serve = async {
        for index in 0..CAPACITY {
            respond_for_file(index, false).await;
        }
        for (index, cached) in [(0, true), (CAPACITY, false), (0, true), (1, false)] {
            respond_for_file(index, cached).await;
        }
    };
    let client = async {
        for (index, request) in plan.requests[..CAPACITY].iter().enumerate() {
            fetcher.fetch(&mut seed, &paths, request).await.unwrap();
            assert_eq!(seed.redirect_cache_len(), index + 1);
        }
        for index in [0, CAPACITY, 0, 1] {
            fetcher
                .fetch(&mut seed, &paths, &plan.requests[index])
                .await
                .unwrap();
            assert_eq!(seed.redirect_cache_len(), CAPACITY);
        }
    };
    tokio::join!(serve, client);
}
