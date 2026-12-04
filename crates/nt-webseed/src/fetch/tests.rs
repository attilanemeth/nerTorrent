use std::future::{Future, poll_fn};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use nt_core::{BlockRef, Id20, InfoHash, PieceIndex};
use nt_metainfo::Metainfo;
use reqwest::dns::{Name, Resolving};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use super::*;
use crate::httpseed::{Outcome, Request};
use crate::planner::{Plan, Planner};

#[test]
fn backoff_doubles_and_caps_with_explicit_time() {
    let config = FetchConfig {
        initial_backoff: Duration::from_secs(1),
        max_backoff: Duration::from_secs(3),
        ..FetchConfig::default()
    };
    let mut seed = Seed::new(SeedUrl::parse("https://seed.test/").unwrap());
    let mut now = Instant::now();
    assert!(seed.retry_in(now).is_zero());
    for expected in [1, 2, 3, 3] {
        seed.record_failure(now, config, None);
        assert_eq!(seed.retry_in(now), Duration::from_secs(expected));
        now += Duration::from_millis(500);
        assert_eq!(
            seed.retry_in(now),
            Duration::from_millis(expected * 1000 - 500)
        );
        now += Duration::from_millis(expected * 1000 - 500);
        assert!(seed.retry_in(now).is_zero());
    }
}

#[test]
fn retry_after_overrides_only_the_current_delay() {
    let config = FetchConfig::default();
    let mut seed = Seed::new(SeedUrl::parse("https://seed.test/").unwrap());
    let now = Instant::now();
    let retry_after = Duration::from_secs(300);
    seed.record_failure(now, config, Some(retry_after));
    assert_eq!(seed.retry_in(now), retry_after);

    let now = now + retry_after;
    assert!(seed.retry_in(now).is_zero());
    seed.record_failure(now, config, None);
    assert_eq!(seed.retry_in(now), config.initial_backoff * 2);
}

#[test]
fn exposes_only_valid_retry_after_on_503() {
    let config = FetchConfig {
        min_retry_after: Duration::from_secs(20),
        max_retry_after: Duration::from_secs(300),
        ..FetchConfig::default()
    };

    for (status, values, expected) in [
        (503, &["120"][..], Some(Duration::from_secs(120))),
        (503, &["0"], Some(config.min_retry_after)),
        (503, &["999999999"], Some(config.max_retry_after)),
        (
            503,
            &["Thu, 01 Jan 1970 00:02:00 GMT"],
            Some(Duration::from_secs(120)),
        ),
        (503, &[], None),
        (503, &["invalid"], None),
        (503, &["18446744073709551616"], None),
        (503, &["120", "180"], None),
        (500, &["120"], None),
        (429, &["120"], None),
    ] {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(header::RETRY_AFTER, header::HeaderValue::from_static(value));
        }
        let error = response_error(status, &headers, SystemTime::UNIX_EPOCH, config);
        assert_eq!(error.is_retryable(), status != 429);
        match expected {
            Some(delay) => assert!(
                matches!(error, FetchError::Unavailable { retry_after } if retry_after == delay)
            ),
            None => assert!(
                matches!(error, FetchError::Response(ResponseError::Status(actual)) if actual == status)
            ),
        }
    }
}

#[test]
fn rejects_invalid_limits_without_panicking() {
    for config in [
        FetchConfig {
            max_in_flight_bytes: 0,
            ..FetchConfig::default()
        },
        FetchConfig {
            max_in_flight_bytes: usize::MAX,
            ..FetchConfig::default()
        },
        FetchConfig {
            max_body_bytes: 0,
            ..FetchConfig::default()
        },
        FetchConfig {
            request_timeout: Duration::ZERO,
            ..FetchConfig::default()
        },
        FetchConfig {
            pool_idle_timeout: Duration::ZERO,
            ..FetchConfig::default()
        },
        FetchConfig {
            initial_backoff: Duration::ZERO,
            ..FetchConfig::default()
        },
        FetchConfig {
            max_backoff: Duration::ZERO,
            ..FetchConfig::default()
        },
        FetchConfig {
            min_retry_after: Duration::ZERO,
            ..FetchConfig::default()
        },
        FetchConfig {
            max_retry_after: Duration::from_millis(500),
            ..FetchConfig::default()
        },
    ] {
        assert!(matches!(
            Fetcher::new(config),
            Err(FetchError::InvalidConfig)
        ));
    }
}

#[test]
fn maps_fragmented_bodies_to_one_slice_per_block_span() {
    let first = BlockRef {
        piece: PieceIndex(1),
        offset: 0,
        len: 3,
    };
    let second = BlockRef {
        offset: 3,
        len: 2,
        ..first
    };
    let spans = [
        BlockSpan {
            block: first,
            offset: 1,
            len: 2,
        },
        BlockSpan {
            block: second,
            offset: 0,
            len: 2,
        },
    ];
    let validator = response::BodyValidator::new(4, None, 4).unwrap();
    let mut buffer = BodyBuffer::new(4, validator);
    buffer.push(b"a").unwrap();
    buffer.push(b"bcd").unwrap();
    let body = buffer.finish().unwrap();
    let ptr = body.as_ptr();
    let chunks = split_body(body, &spans).unwrap();

    assert_eq!(chunks.len(), spans.len());
    assert_eq!(chunks[0].span, spans[0]);
    assert_eq!(chunks[1].span, spans[1]);
    assert_eq!(chunks[0].bytes.as_ref(), b"ab");
    assert_eq!(chunks[1].bytes.as_ref(), b"cd");
    assert_eq!(chunks[0].bytes.as_ptr(), ptr);
    assert_eq!(chunks[1].bytes.as_ptr(), ptr.wrapping_add(2));
}

fn single_file_plan() -> (TorrentPaths, Plan) {
    let meta = Metainfo::from_info_bytes(
        b"d6:lengthi4e4:name1:a12:piece lengthi4e6:pieces20:00000000000000000000e",
    )
    .unwrap();
    let paths = TorrentPaths::from_metainfo(&meta).unwrap();
    let plan = Planner::new(&meta, NonZeroU32::new(4).unwrap())
        .plan_piece(PieceIndex(0))
        .unwrap();
    (paths, plan)
}

#[tokio::test]
async fn dropping_a_queued_fetch_leaves_the_semaphore_usable() {
    let (paths, plan) = single_file_plan();
    let fetcher = Fetcher::new(FetchConfig {
        max_in_flight_bytes: 4,
        ..FetchConfig::default()
    })
    .unwrap();
    let mut seed = Seed::new(SeedUrl::parse("http://127.0.0.1/a").unwrap());
    let permit = fetcher.bytes.try_acquire_many(4).unwrap();
    {
        let mut queued = pin!(fetcher.fetch(&mut seed, &paths, &plan.requests[0]));
        poll_fn(|cx| {
            assert!(queued.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    drop(permit);
    assert!(fetcher.bytes.try_acquire_many(4).is_ok());
    assert!(seed.retry_in(Instant::now()).is_zero());
}

struct ChangingDns {
    resolver: FilteredResolver,
    lookups: Arc<AtomicUsize>,
}

impl Resolve for ChangingDns {
    fn resolve(&self, name: Name) -> Resolving {
        let lookups = Arc::clone(&self.lookups);
        self.resolver.resolve_with(name, move |host| {
            assert_eq!(host, "target.test");
            let ip = match lookups.fetch_add(1, Ordering::Relaxed) {
                0 | 1 => Ipv4Addr::LOCALHOST.into(),
                _ => Ipv6Addr::LOCALHOST.into(),
            };
            Ok([SocketAddr::new(ip, 0)].into_iter())
        })
    }
}

#[tokio::test]
async fn cached_target_keeps_the_stricter_policy_from_the_redirect_chain() {
    let (paths, plan) = single_file_plan();
    let initial_filter = AddressFilter::AllowLocal;
    let mut seed = Seed::new(SeedUrl::parse("http://0.0.0.0/start").unwrap());
    seed.lock_redirects().insert(
        paths.file_url(&seed.url, 0).unwrap(),
        Arc::new(CachedRedirect {
            initial_filter,
            target: RedirectTarget {
                url: Url::parse("http://target.test/target").unwrap(),
                filter: AddressFilter::PublicOnly,
            },
        }),
    );
    let public_lookups = Arc::new(AtomicUsize::new(0));
    let local_lookups = Arc::new(AtomicUsize::new(0));
    let base = FilteredResolver::public();
    let fetcher = Fetcher::with_resolver(
        FetchConfig {
            address_filter: initial_filter,
            ..FetchConfig::default()
        },
        |filter| {
            let lookups = if filter == AddressFilter::PublicOnly {
                &public_lookups
            } else {
                &local_lookups
            };
            Arc::new(ChangingDns {
                resolver: base.with_filter(filter),
                lookups: Arc::clone(lookups),
            })
        },
    )
    .unwrap();

    let result = fetcher.fetch(&mut seed, &paths, &plan.requests[0]).await;
    assert!(matches!(result, Err(FetchError::AddressBlocked)));
    assert_eq!(public_lookups.load(Ordering::Relaxed), 1);
    assert_eq!(local_lookups.load(Ordering::Relaxed), 0);
    assert_eq!(seed.redirect_cache_len(), 0);
}

async fn serve_request(listener: &TcpListener, path: &str, reply: &str) -> TcpStream {
    let (socket, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(socket);
    read_request(&mut reader, path).await;
    let mut socket = reader.into_inner();
    socket.write_all(reply.as_bytes()).await.unwrap();
    socket
}

async fn read_request(reader: &mut BufReader<TcpStream>, path: &str) {
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert_eq!(line, format!("GET {path} HTTP/1.1\r\n"));
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
    }
}

#[tokio::test]
async fn rechecks_cached_dns_and_evicts_a_newly_forbidden_address() {
    let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = server.local_addr().unwrap();
    let forbidden = TcpListener::bind((Ipv6Addr::LOCALHOST, address.port()))
        .await
        .unwrap();
    let mut seed = Seed::new(SeedUrl::parse(&format!("http://{address}/start")).unwrap());
    let (paths, plan) = single_file_plan();
    let lookups = Arc::new(AtomicUsize::new(0));
    let base = FilteredResolver::public();
    let fetcher = Fetcher::with_resolver(
        FetchConfig {
            address_filter: AddressFilter::AllowIp(Ipv4Addr::LOCALHOST.into()),
            ..FetchConfig::default()
        },
        |filter| {
            Arc::new(ChangingDns {
                resolver: base.with_filter(filter),
                lookups: Arc::clone(&lookups),
            })
        },
    )
    .unwrap();
    let redirect = format!(
        "HTTP/1.1 301 Moved Permanently\r\nLocation: http://target.test:{}/target\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        address.port()
    );
    let serve = async {
        const BODY: &str = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nabcd";
        serve_request(&server, "/start", &redirect).await;
        // Keep the earlier sockets open so a pooled client could bypass DNS.
        let _first_target = serve_request(&server, "/target", BODY).await;
        let _second_target = serve_request(&server, "/target", BODY).await;
        serve_request(&server, "/start", BODY).await;
    };
    let client = async {
        for (queries, entries) in [(1, 1), (2, 1), (3, 0)] {
            fetcher
                .fetch(&mut seed, &paths, &plan.requests[0])
                .await
                .unwrap();
            assert_eq!(lookups.load(Ordering::Relaxed), queries);
            assert_eq!(seed.redirect_cache_len(), entries);
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = forbidden.accept() => panic!("cached URL connected to a forbidden DNS answer"),
            _ = async { tokio::join!(serve, client); } => {},
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn httpseed_evicts_a_blocked_cached_target_before_retrying_the_original() {
    let request = httpseed_request("http://target.test/start");
    let public_lookups = Arc::new(AtomicUsize::new(0));
    let local_lookups = Arc::new(AtomicUsize::new(0));
    let base = FilteredResolver::public();
    let fetcher = Fetcher::with_resolver(
        FetchConfig {
            address_filter: AddressFilter::AllowIp(Ipv4Addr::new(127, 0, 0, 2).into()),
            ..FetchConfig::default()
        },
        |filter| {
            let lookups = if filter == AddressFilter::PublicOnly {
                &public_lookups
            } else {
                &local_lookups
            };
            Arc::new(ChangingDns {
                resolver: base.with_filter(filter),
                lookups: Arc::clone(lookups),
            })
        },
    )
    .unwrap();
    let target = RedirectTarget {
        url: Url::parse("http://target.test/target").unwrap(),
        filter: AddressFilter::PublicOnly,
    };
    fetcher.httpseed_redirects.lock().unwrap().insert(
        request.seed_url().clone(),
        Arc::new(httpseed::HttpseedRedirect::new(&request, target)),
    );

    for expected_original_lookups in [1, 2] {
        assert!(matches!(
            fetcher.fetch_httpseed(&request).await,
            Err(FetchError::AddressBlocked)
        ));
        assert_eq!(public_lookups.load(Ordering::Relaxed), 1);
        assert_eq!(
            local_lookups.load(Ordering::Relaxed),
            expected_original_lookups
        );
        assert_eq!(fetcher.httpseed_redirects.lock().unwrap().len(), 0);
    }
}

fn httpseed_request(url: &str) -> Request {
    let seed = SeedUrl::parse(url).unwrap();
    let mut meta = Metainfo::from_info_bytes(
        b"d6:lengthi4e4:name1:a12:piece lengthi4e6:pieces20:00000000000000000000e",
    )
    .unwrap();
    meta.info_hash = InfoHash::V1(Id20([b'h'; 20]));
    Request::new(&seed, &meta, PieceIndex(0), &[]).unwrap()
}

#[tokio::test]
async fn httpseed_rechecks_cached_dns_and_evicts_a_newly_forbidden_address() {
    const ORIGINAL: &str = "/start?info_hash=hhhhhhhhhhhhhhhhhhhh&piece=0";
    const BODY: &str = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nabcd";
    let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = server.local_addr().unwrap();
    let forbidden = TcpListener::bind((Ipv6Addr::LOCALHOST, address.port()))
        .await
        .unwrap();
    let request = httpseed_request(&format!("http://{address}/start"));
    let lookups = Arc::new(AtomicUsize::new(0));
    let base = FilteredResolver::public();
    let fetcher = Fetcher::with_resolver(
        FetchConfig {
            address_filter: AddressFilter::AllowIp(Ipv4Addr::LOCALHOST.into()),
            ..FetchConfig::default()
        },
        |filter| {
            Arc::new(ChangingDns {
                resolver: base.with_filter(filter),
                lookups: Arc::clone(&lookups),
            })
        },
    )
    .unwrap();
    let redirect = format!(
        "HTTP/1.1 301 Moved Permanently\r\nLocation: http://target.test:{}/target\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        address.port()
    );
    let serve = async {
        serve_request(&server, ORIGINAL, &redirect).await;
        // Keep both target sockets open so using a pool could skip the DNS check.
        let _first = serve_request(&server, "/target", BODY).await;
        let _second = serve_request(&server, "/target", BODY).await;
        serve_request(&server, ORIGINAL, BODY).await;
        serve_request(&server, ORIGINAL, BODY).await;
    };
    let client = async {
        for (queries, entries) in [(1, 1), (2, 1), (3, 0), (3, 0)] {
            assert!(matches!(
                fetcher.fetch_httpseed(&request).await,
                Ok(Outcome::Data(_))
            ));
            assert_eq!(lookups.load(Ordering::Relaxed), queries);
            assert_eq!(fetcher.httpseed_redirects.lock().unwrap().len(), entries);
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = forbidden.accept() => panic!("cached HTTP seed URL connected to a forbidden DNS answer"),
            _ = async { tokio::join!(serve, client); } => {},
        }
    })
    .await
    .unwrap();
}

#[test]
fn public_only_targets_never_use_the_local_client_set() {
    let local = Fetcher::new(FetchConfig {
        address_filter: AddressFilter::AllowLocal,
        ..FetchConfig::default()
    })
    .unwrap();
    assert!(std::ptr::eq(
        local.clients_for(AddressFilter::PublicOnly),
        &local.public_clients
    ));
    for filter in [
        AddressFilter::AllowLocal,
        AddressFilter::AllowIp(Ipv4Addr::LOCALHOST.into()),
    ] {
        assert!(std::ptr::eq(
            local.clients_for(filter),
            local.local_clients.as_ref().unwrap()
        ));
    }
    assert!(!std::ptr::eq(
        local.clients_for(AddressFilter::AllowLocal),
        &local.public_clients
    ));

    let public = Fetcher::new(FetchConfig::default()).unwrap();
    assert!(public.local_clients.is_none());
    assert!(std::ptr::eq(
        public.clients_for(AddressFilter::AllowLocal),
        &public.public_clients
    ));
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn web_seed_uses_bound_source_and_refuses_other_family() {
    let address = Ipv4Addr::LOCALHOST;
    let binding =
        Binding::resolve(&nt_net::binding::NetworkInterface::Address(address.into())).unwrap();
    let fetcher = Fetcher::with_binding(
        FetchConfig {
            address_filter: AddressFilter::AllowLocal,
            ..FetchConfig::default()
        },
        binding,
    )
    .unwrap();
    assert!(matches!(
        fetcher
            .fetch_httpseed(&httpseed_request("http://[::1]:1/start"))
            .await,
        Err(FetchError::AddressBlocked)
    ));

    let listener = TcpListener::bind((address, 0)).await.unwrap();
    let request = httpseed_request(&format!(
        "http://localhost:{}/start",
        listener.local_addr().unwrap().port()
    ));
    let server = async {
        let socket = serve_request(
            &listener,
            "/start?info_hash=hhhhhhhhhhhhhhhhhhhh&piece=0",
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nabcd",
        )
        .await;
        assert_eq!(socket.peer_addr().unwrap().ip(), address);
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        let (result, ()) = tokio::join!(fetcher.fetch_httpseed(&request), server);
        assert!(matches!(result, Ok(Outcome::Data(_))));
    })
    .await
    .unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn bound_web_seed_opens_a_connection_per_sequential_range() {
    let address = Ipv4Addr::LOCALHOST;
    let binding =
        Binding::resolve(&nt_net::binding::NetworkInterface::Address(address.into())).unwrap();
    let fetcher = Fetcher::with_binding(
        FetchConfig {
            address_filter: AddressFilter::AllowLocal,
            ..FetchConfig::default()
        },
        binding,
    )
    .unwrap();
    let listener = TcpListener::bind((address, 0)).await.unwrap();
    let seed = Seed::new(
        SeedUrl::parse(&format!(
            "http://localhost:{}/seed",
            listener.local_addr().unwrap().port()
        ))
        .unwrap(),
    );
    let (paths, plan) = single_file_plan();
    let server = async {
        use tokio::io::AsyncReadExt as _;
        let reply = b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 0-3/4\r\n\r\nabcd";
        for _ in 0..2 {
            let (socket, peer) = listener.accept().await.unwrap();
            assert_eq!(peer.ip(), address);
            let mut reader = BufReader::new(socket);
            read_request(&mut reader, "/seed").await;
            reader.get_mut().write_all(reply).await.unwrap();
            // Leave keep-alive available and require the client to close its exchange.
            assert_eq!(reader.read(&mut [0]).await.unwrap(), 0);
        }
    };
    let client = async {
        for _ in 0..2 {
            let chunks = fetcher
                .fetch_range(&seed, &paths, &plan.requests[0])
                .await
                .unwrap();
            assert_eq!(chunks[0].bytes.as_ref(), b"abcd");
        }
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(server, client);
    })
    .await
    .unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn bound_web_seed_cancels_the_overlapping_connect_and_refunds_both_ranges() {
    use tokio::io::AsyncReadExt as _;
    use tokio::sync::oneshot;

    struct HeldConnect {
        address: SocketAddr,
        calls: AtomicUsize,
        second: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    }

    impl Resolve for HeldConnect {
        fn resolve(&self, name: Name) -> Resolving {
            assert_eq!(name.as_str(), "seed.test");
            let second = (self.calls.fetch_add(1, Ordering::Relaxed) == 1)
                .then(|| self.second.lock().unwrap().take().unwrap());
            let address = self.address;
            Box::pin(async move {
                if let Some((entered, release)) = second {
                    entered.send(()).unwrap();
                    release.await.unwrap();
                    panic!("retired connect advanced past DNS");
                }
                Ok(Box::new(std::iter::once(address)) as reqwest::dns::Addrs)
            })
        }
    }

    tokio::time::timeout(Duration::from_secs(5), async {
        let address = Ipv4Addr::LOCALHOST;
        let binding =
            Binding::resolve(&nt_net::binding::NetworkInterface::Address(address.into())).unwrap();
        let cancel = CancellationToken::new();
        let listener = TcpListener::bind((address, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seed = Seed::new(SeedUrl::parse(&format!("http://seed.test:{}/seed", addr.port())).unwrap());
        let (entered, b_dialing) = oneshot::channel();
        let (release, blocked) = oneshot::channel();
        let resolver = Arc::new(HeldConnect {
            address: addr,
            calls: AtomicUsize::new(0),
            second: Mutex::new(Some((entered, blocked))),
        });
        let client = BoundClient::new(binding, cancel.clone());
        let fetcher = Fetcher::build(
            FetchConfig {
                max_in_flight_bytes: 8,
                address_filter: AddressFilter::AllowLocal,
                ..FetchConfig::default()
            },
            false,
            |_| Ok(Clients::Bound(client.clone(), resolver.clone())),
        ).unwrap();
        let (paths, plan) = single_file_plan();
        let range = &plan.requests[0];
        let (a_entered, a_open) = oneshot::channel();
        let server = async {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            read_request(&mut reader, "/seed").await;
            a_entered.send(()).unwrap();
            b_dialing.await.unwrap();
            assert_eq!(fetcher.bytes.available_permits(), 0);
            reader.get_mut().write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 0-3/4\r\n\r\nabcd").await.unwrap();
            assert_eq!(reader.read(&mut [0]).await.unwrap(), 0);
        };
        let a = async {
            let result = fetcher.fetch_range(&seed, &paths, range).await.unwrap();
            assert_eq!(result[0].bytes.as_ref(), b"abcd");
            assert_eq!(fetcher.bytes.available_permits(), 4);
            cancel.cancel();
        };
        let b = async {
            a_open.await.unwrap();
            assert!(matches!(
                fetcher.fetch_range(&seed, &paths, range).await,
                Err(FetchError::NetworkClosed)
            ));
        };
        tokio::join!(a, b, server);
        assert!(release.send(()).is_err());
        assert_eq!(resolver.calls.load(Ordering::Relaxed), 2);
        assert_eq!(fetcher.bytes.available_permits(), 8);
    }).await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn retired_cached_target_does_not_retry_the_origin_or_hold_the_byte_budget() {
    use tokio::sync::oneshot;

    struct PendingDns(Mutex<Option<oneshot::Sender<()>>>);

    impl Resolve for PendingDns {
        fn resolve(&self, name: Name) -> Resolving {
            assert_eq!(name.as_str(), "cached.test");
            let entered = self
                .0
                .lock()
                .expect("lookup gate")
                .take()
                .expect("one lookup");
            Box::pin(async move {
                entered.send(()).expect("lookup observer");
                std::future::pending().await
            })
        }
    }

    let (entered, pending) = oneshot::channel();
    let resolver = Arc::new(PendingDns(Mutex::new(Some(entered))));
    let binding = Binding::resolve(&nt_net::binding::NetworkInterface::Address(
        Ipv4Addr::LOCALHOST.into(),
    ))
    .unwrap();
    let cancel = CancellationToken::new();
    let client = BoundClient::new(binding, cancel.clone());
    let fetcher = Fetcher::build(
        FetchConfig {
            max_in_flight_bytes: 4,
            ..FetchConfig::default()
        },
        false,
        |_| Ok(Clients::Bound(client.clone(), resolver.clone())),
    )
    .unwrap();
    let seed = Seed::new(SeedUrl::parse("http://origin.test/seed").unwrap());
    let (paths, plan) = single_file_plan();
    let range = &plan.requests[0];
    let filter = AddressFilter::PublicOnly;
    seed.lock_redirects().insert(
        paths.file_url(&seed.url, range.file_index()).unwrap(),
        Arc::new(CachedRedirect {
            initial_filter: filter,
            target: RedirectTarget {
                url: Url::parse("http://cached.test/seed").unwrap(),
                filter,
            },
        }),
    );
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(fetcher.fetch_range(&seed, &paths, range), async {
            pending.await.unwrap();
            assert_eq!(fetcher.bytes.available_permits(), 0);
            cancel.cancel();
        })
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(FetchError::NetworkClosed)));
    assert_eq!(seed.redirect_cache_len(), 1);
    assert_eq!(fetcher.bytes.available_permits(), 4);
}
