use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use nt_core::BLOCK_SIZE;
use tokio::task::JoinSet;

use super::*;

const KEEP_ALIVE: &str =
    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/8\r\nContent-Length: 4\r\n\r\nabcd";

#[tokio::test]
async fn keep_alive_uses_far_fewer_connections_than_close() {
    const PIECES: u32 = 64;
    let len = PIECES * BLOCK_SIZE;
    let hashes = "0".repeat(PIECES as usize * 20);
    let info = format!(
        "d6:lengthi{len}e4:name5:a.bin12:piece lengthi{BLOCK_SIZE}e6:pieces{}:{hashes}e",
        hashes.len(),
    );
    let meta = Metainfo::from_info_bytes(info.as_bytes()).unwrap();
    let paths = TorrentPaths::from_metainfo(&meta).unwrap();
    let blocks: Vec<_> = (0..PIECES)
        .map(|piece| BlockRef {
            piece: PieceIndex(piece),
            offset: 0,
            len: BLOCK_SIZE,
        })
        .collect();
    let plan = Planner::new(&meta, NonZeroU32::new(BLOCK_SIZE).unwrap())
        .plan_blocks(&blocks)
        .unwrap();
    let payload: Arc<str> = "a".repeat(BLOCK_SIZE as usize).into();

    // Use the same fetcher and payload for both runs, allowing the server to disable
    // reuse for the baseline. The accepted sockets measure the effect of reuse.
    for (label, close) in [("no reuse", true), ("keep-alive", false)] {
        let server = Server::bind().await;
        let seed = server.seed("/a.bin");
        let fetcher = Fetcher::new(loopback_config()).unwrap();
        let next_piece = Arc::new(AtomicU32::new(0));
        let mut connections = JoinSet::new();
        let mut accepted = 0;
        let client = async {
            let started = Instant::now();
            for request in &plan.requests {
                let chunks = fetcher.fetch_range(&seed, &paths, request).await.unwrap();
                assert_eq!(
                    chunks.iter().map(|chunk| chunk.bytes.len()).sum::<usize>(),
                    BLOCK_SIZE as usize,
                );
            }
            started.elapsed()
        };
        let client = timeout(TEST_DEADLINE, client);
        tokio::pin!(client);
        let elapsed = loop {
            tokio::select! {
                biased;
                finished = connections.join_next(), if !connections.is_empty() => {
                    finished.unwrap().unwrap();
                }
                result = server.0.accept() => {
                    let (socket, _) = result.unwrap();
                    accepted += 1;
                    let next_piece = Arc::clone(&next_piece);
                    let payload = Arc::clone(&payload);
                    connections.spawn(async move {
                        let mut socket = BufReader::new(socket);
                        while !socket.fill_buf().await.unwrap().is_empty() {
                            let piece = next_piece.fetch_add(1, Ordering::Relaxed);
                            let start = piece * BLOCK_SIZE;
                            let end = start + BLOCK_SIZE - 1;
                            read_request(&mut socket, "/a.bin", &format!("bytes={start}-{end}")).await;
                            let close_header = if close { "Connection: close\r\n" } else { "" };
                            let reply = format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{len}\r\nContent-Length: {BLOCK_SIZE}\r\n{close_header}\r\n{payload}"
                            );
                            write_reply(&mut socket, &reply).await;
                            if close {
                                break;
                            }
                        }
                    });
                }
                elapsed = &mut client => break elapsed.unwrap(),
            }
        };
        assert_eq!(plan.requests.len(), PIECES as usize);
        assert_eq!(next_piece.load(Ordering::Relaxed), PIECES);
        if close {
            assert_eq!(accepted, PIECES);
        } else {
            // Hyper may dial again while a socket is returning to the pool, so only require
            // that reuse happened by a wide margin.
            assert!(accepted <= 3, "accepted {accepted} sockets");
        }
        eprintln!(
            "{label}: {PIECES} requests / {accepted} TCP connections = {:.2} requests/connection, {:?}/piece",
            f64::from(PIECES) / f64::from(accepted),
            elapsed / PIECES,
        );
    }
}

#[tokio::test]
async fn opens_a_new_connection_after_the_idle_timeout() {
    let server = Server::bind().await;
    let (paths, plan) = fixture();
    let seed = server.seed("/a.bin");
    let fetcher = Fetcher::new(FetchConfig {
        pool_idle_timeout: Duration::from_millis(100),
        ..loopback_config()
    })
    .unwrap();
    let (closed, idle) = tokio::sync::oneshot::channel();
    let serve = async {
        let mut socket = server.accept().await;
        read_request(&mut socket, "/a.bin", "bytes=0-3").await;
        write_reply(&mut socket, KEEP_ALIVE).await;
        assert!(
            timeout(TEST_DEADLINE, socket.fill_buf())
                .await
                .unwrap()
                .unwrap()
                .is_empty(),
            "the idle connection must be closed by the pool",
        );
        closed.send(()).unwrap();
        server.respond("/a.bin", "bytes=0-3", KEEP_ALIVE).await;
    };
    let client = async {
        fetcher
            .fetch_range(&seed, &paths, &plan.requests[0])
            .await
            .unwrap();
        idle.await.unwrap();
        fetcher
            .fetch_range(&seed, &paths, &plan.requests[0])
            .await
            .unwrap();
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn reconnects_at_most_once_and_only_before_body_bytes() {
    let (paths, plan) = fixture();
    let head = KEEP_ALIVE.strip_suffix("abcd").unwrap();
    let partial_body = KEEP_ALIVE.strip_suffix("bcd").unwrap();
    for (failed_reply, retry_reply, succeeds) in [
        ("", Some(KEEP_ALIVE), true),
        (head, Some(KEEP_ALIVE), true),
        (head, Some(head), false),
        (partial_body, None, false),
    ] {
        let server = Server::bind().await;
        let seed = server.seed("/a.bin");
        let fetcher = Fetcher::new(loopback_config()).unwrap();
        let serve = async {
            let mut socket = server.accept().await;
            read_request(&mut socket, "/a.bin", "bytes=0-3").await;
            write_reply(&mut socket, KEEP_ALIVE).await;
            // The second GET was sent on the original socket. Drop that socket
            // before its response finishes, with or without any body bytes.
            read_request(&mut socket, "/a.bin", "bytes=0-3").await;
            write_reply(&mut socket, failed_reply).await;
            drop(socket);

            if let Some(reply) = retry_reply {
                let mut replacement = server.accept().await;
                read_request(&mut replacement, "/a.bin", "bytes=0-3").await;
                write_reply(&mut replacement, reply).await;
                if succeeds {
                    // The retry ran on a fresh client that keeps no idle socket, so the
                    // next request dials another connection.
                    server.respond("/a.bin", "bytes=0-3", KEEP_ALIVE).await;
                }
            }
        };
        let client = async {
            let fetch = || fetcher.fetch_range(&seed, &paths, &plan.requests[0]);
            timeout(TEST_DEADLINE, fetch()).await.unwrap().unwrap();
            let result = timeout(TEST_DEADLINE, fetch()).await.unwrap();
            if succeeds {
                result.unwrap();
                timeout(TEST_DEADLINE, fetch()).await.unwrap().unwrap();
            } else {
                assert!(
                    matches!(result, Err(FetchError::Transport(_))),
                    "{result:?}"
                );
            }
        };
        tokio::join!(serve, client);
    }
}

#[tokio::test]
async fn reuses_a_cached_redirect_connection_and_evicts_on_partial_failure() {
    let server = Server::bind().await;
    let (paths, plan) = fixture();
    let seed = server.seed("/start");
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let serve = async {
        server
            .respond(
                "/start",
                "bytes=0-3",
                &redirect_cache::redirect(301, "/file"),
            )
            .await;
        let mut socket = server.accept().await;
        for _ in 0..2 {
            read_request(&mut socket, "/file", "bytes=0-3").await;
            write_reply(&mut socket, KEEP_ALIVE).await;
        }
        read_request(&mut socket, "/file", "bytes=0-3").await;
        write_reply(&mut socket, KEEP_ALIVE.strip_suffix("bcd").unwrap()).await;
    };
    let client = async {
        let fetch = || fetcher.fetch_range(&seed, &paths, &plan.requests[0]);
        for _ in 0..2 {
            timeout(TEST_DEADLINE, fetch()).await.unwrap().unwrap();
            assert_eq!(seed.redirect_cache_len(), 1);
        }
        assert!(matches!(
            timeout(TEST_DEADLINE, fetch()).await.unwrap(),
            Err(FetchError::Transport(_))
        ));
        assert_eq!(seed.redirect_cache_len(), 0);
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn cached_hostname_redirect_dials_a_new_connection_on_every_reuse() {
    let server = Server::bind().await;
    let (paths, plan) = fixture();
    let port = server.0.local_addr().unwrap().port();
    let seed = server.seed("/start");
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let serve = async {
        server
            .respond(
                "/start",
                "bytes=0-3",
                &redirect_cache::redirect(301, &format!("http://localhost:{port}/file")),
            )
            .await;
        // Every socket stays open and idle-able, so a pooled client would reuse it and
        // these accepts would time out.
        let mut sockets = Vec::new();
        for _ in 0..3 {
            let mut socket = server.accept().await;
            read_request(&mut socket, "/file", "bytes=0-3").await;
            write_reply(&mut socket, KEEP_ALIVE).await;
            sockets.push(socket);
        }
    };
    let client = async {
        for _ in 0..3 {
            timeout(
                TEST_DEADLINE,
                fetcher.fetch_range(&seed, &paths, &plan.requests[0]),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(seed.redirect_cache_len(), 1);
        }
    };
    tokio::join!(serve, client);
}

#[tokio::test]
async fn stale_cached_redirect_falls_back_to_the_original_url() {
    let origin = Server::bind().await;
    let target = Server::bind().await;
    let (paths, plan) = fixture();
    let seed = origin.seed("/start");
    let fetcher = Fetcher::new(loopback_config()).unwrap();
    let location = target.url("/file");
    let target_task = tokio::spawn(async move {
        target.respond("/file", "bytes=0-3", PARTIAL).await;
        // The listener closes here, so the cached target now refuses connections.
    });
    let serve = async {
        origin
            .respond(
                "/start",
                "bytes=0-3",
                &redirect_cache::redirect(301, &location),
            )
            .await;
        origin.respond("/start", "bytes=0-3", PARTIAL).await;
    };
    let client = async {
        let fetch = || fetcher.fetch_range(&seed, &paths, &plan.requests[0]);
        timeout(TEST_DEADLINE, fetch()).await.unwrap().unwrap();
        assert_eq!(seed.redirect_cache_len(), 1);
        target_task.await.unwrap();
        // No body byte was seen from the stale target, so the original URL answers.
        timeout(TEST_DEADLINE, fetch()).await.unwrap().unwrap();
        assert_eq!(seed.redirect_cache_len(), 0);
    };
    tokio::join!(serve, client);
}
