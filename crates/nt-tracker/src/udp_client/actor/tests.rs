use std::future::{Future, poll_fn};
use std::net::Ipv4Addr;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Poll, Waker};

use nt_core::Id20;
use nt_net::udp::{Config, UdpMux};
use rand::{SeedableRng, rngs::StdRng};
use tokio::net::UdpSocket;
use tokio::sync::{Semaphore, oneshot};
use tokio::task::yield_now;

use super::*;
use crate::AnnounceRequest;
use crate::udp::{
    ANNOUNCE_REQUEST_LEN, RetransmitSchedule, UdpRequest, decode_request,
    encode_announce_response_v4, encode_connect_response,
};
use crate::udp_client::UdpTrackerHandle;

const TEST_TIMEOUT: Duration = Duration::from_secs(3);
const RNG_SEED: u64 = 52;

fn command(
    addr: SocketAddr,
) -> (
    Command,
    oneshot::Receiver<Result<UdpResponse, UdpTrackerError>>,
) {
    let (reply, response) = oneshot::channel();
    let command = Command {
        endpoint: addr,
        operation: Operation::Announce {
            request: AnnounceRequest::new(Id20([1; 20]), Id20([2; 20]), 6881),
            request_string: "".into(),
        },
        reply,
        _slot: Arc::new(Semaphore::new(1))
            .try_acquire_owned()
            .expect("one request slot"),
        _lifetime: None,
    };
    (command, response)
}

#[test]
fn announce_receipt_covers_pending_send_and_permit() {
    let (commands, mut queue) = mpsc::channel(1);
    let slots = Arc::new(Semaphore::new(1));
    let client = UdpTrackerHandle {
        commands,
        slots: slots.clone(),
    };
    let addr = (Ipv4Addr::LOCALHOST, 80).into();
    let request = AnnounceRequest::new(Id20([1; 20]), Id20([2; 20]), 6881);
    let mut receipt = None;
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut announce = pin!(client.announce_with_receipt(addr, request, &mut receipt));
        assert!(announce.as_mut().poll(&mut cx).is_pending());
        assert_eq!(slots.available_permits(), 0);
    }

    let mut receipt = receipt.expect("command admitted");
    let mut pending = Pending::new(queue.try_recv().expect("actor owns the command"));
    let (send_guard, mut send_dropped) = oneshot::channel::<()>();
    pending.exchange.send = Some(Box::pin(async move {
        let _guard = send_guard;
        std::future::pending().await
    }));
    assert!(pending.command.reply.is_closed());
    assert_eq!(receipt.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    drop(pending);

    assert_eq!(
        receipt.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    );
    assert_eq!(
        send_dropped.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    );
    assert_eq!(slots.available_permits(), 1);
}

#[test]
fn unusable_connection_ids_exhaust_the_request_budget() {
    let config = UdpTrackerConfig {
        connection_id_ttl: Duration::from_nanos(1),
        retransmit: RetransmitSchedule::new(Duration::from_secs(15), 2),
        ..UdpTrackerConfig::default()
    };
    let addr = (Ipv4Addr::LOCALHOST, 1).into();
    let (command, _) = command(addr);
    let mut pending = Pending::new(command);
    let mut cache = Cache::new(&config);
    let mut now = StdInstant::now();
    for n in 0..=config.retransmit.max_n {
        let connection = ConnectionId::new(u64::from(n), now);
        cache.insert(addr, connection);
        pending.set_connection(Some(connection));
        now += config.connection_id_ttl;

        let expired = cache.get(addr, now);
        assert_eq!(expired, None);
        let result = pending.prepare(expired, now, &config, false);
        if n < config.retransmit.max_n {
            assert_eq!(result, Ok(config.retransmit.timeout(n + 1)));
            assert_eq!(pending.connection, None);
        } else {
            assert_eq!(result, Err(UdpTrackerError::Timeout));
        }
    }
}

#[test]
fn pending_send_keeps_its_original_mux_deadline() {
    let config = UdpTrackerConfig::default();
    let mut exchange = Exchange::new(0);
    exchange.send = Some(Box::pin(std::future::pending()));
    let start = StdInstant::now();
    let deadline = start + config.backpressure_timeout;
    let mut cx = Context::from_waker(Waker::noop());

    assert_eq!(exchange.poll_send(start, &config, &mut cx), Poll::Pending);
    assert_eq!(
        exchange.poll_send(deadline - config.tick, &config, &mut cx),
        Poll::Pending
    );
    assert_eq!(
        exchange.poll_send(deadline, &config, &mut cx),
        Poll::Ready(Err(UdpTrackerError::Backpressure))
    );
    assert_eq!(exchange.retry.attempt(), 0);
    assert!(!exchange.retry.has_sent());
}

#[tokio::test]
async fn reconnect_wait_outlives_the_old_announce_backpressure_deadline() {
    let config = UdpTrackerConfig {
        tick: Duration::from_secs(1),
        backpressure_timeout: Duration::from_secs(1),
        connection_id_ttl: Duration::from_secs(1),
        ..UdpTrackerConfig::default()
    };
    let (mux, _receivers) = UdpMux::bind(
        (Ipv4Addr::LOCALHOST, 0).into(),
        Config {
            send_queue_bytes: ANNOUNCE_REQUEST_LEN,
            send_reserved_bytes: 0,
            ..Config::default()
        },
    )
    .expect("bind mux");
    let tracker = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind fake tracker");
    let addr = tracker.local_addr().expect("tracker address");
    let stats = mux.stats();
    let mut io = Transport {
        sender: mux.sender(),
        rng: StdRng::seed_from_u64(RNG_SEED),
        config: &config,
        registrations: JoinSet::new(),
    };
    let mut mux = pin!(mux.run());
    let guard = tokio::select! {
        result = time::timeout(TEST_TIMEOUT, io.sender.register_tracker(addr, 1)) => {
            result.expect("acknowledge registration").expect("register announce")
        }
        result = &mut mux => panic!("mux stopped: {result:?}"),
    };
    io.sender
        .try_send(Class::Tracker, addr, vec![0; ANNOUNCE_REQUEST_LEN].into())
        .expect("fill paused mux send queue");

    let now = Instant::now().into_std();
    let expires = now + Duration::from_millis(100);
    let connection = ConnectionId::new(1, expires - config.connection_id_ttl);
    let mut cache = Cache::new(&config);
    cache.insert(addr, connection);
    let (command, mut response) = command(addr);
    let mut pending = Pending::new(command);
    pending.set_connection(Some(connection));
    pending.exchange.route = Some(Route::Registered {
        id: 1,
        _guard: guard,
    });
    let mut endpoint = Endpoint {
        connection: Some(connection),
        pending: vec![pending],
        ..Endpoint::default()
    };

    endpoint.drive(addr, &cache, &mut io, || now, false);
    assert!(endpoint.pending[0].exchange.send.is_some());
    assert!(
        poll_fn(|cx| Poll::Ready(endpoint.poll_sends(now, &cache, &config, cx)))
            .await
            .is_pending()
    );
    endpoint.drive(addr, &cache, &mut io, || expires, true);
    assert!(endpoint.pending[0].exchange.send.is_none());

    let recover = async {
        let registration = io.registrations.join_next_with_id().await;
        while stats.snapshot().class(Class::Tracker).sent == 0 {
            yield_now().await;
        }
        registration
            .expect("connect registration")
            .expect("registration task")
    };
    let (task, (source, id, result)) = tokio::select! {
        result = time::timeout(TEST_TIMEOUT, recover) => result.expect("recover mux"),
        result = &mut mux => panic!("mux stopped: {result:?}"),
    };
    assert_eq!(source, addr);
    assert!(endpoint.registered(task, id, result));
    endpoint.drive(addr, &cache, &mut io, || expires, false);
    time::timeout(
        TEST_TIMEOUT,
        poll_fn(|cx| endpoint.poll_sends(expires, &cache, &config, cx)),
    )
    .await
    .expect("queue the connect request");
    assert!(
        endpoint
            .connect
            .as_ref()
            .is_some_and(|c| c.retry.is_waiting())
    );

    endpoint.drive(
        addr,
        &cache,
        &mut io,
        || now + config.backpressure_timeout,
        true,
    );
    assert_eq!(endpoint.pending.len(), 1);
    assert!(matches!(
        response.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn unrelated_reply_is_processed_while_registration_is_pending() {
    reply_is_processed_while_outbound_is_paused(false).await;
}

#[tokio::test]
async fn reply_is_processed_while_retransmit_waits_for_mux_capacity() {
    reply_is_processed_while_outbound_is_paused(true).await;
}

async fn reply_is_processed_while_outbound_is_paused(wait_for_retransmit: bool) {
    let retry_delay = Duration::from_millis(200);
    let retry_tick = Duration::from_millis(50);
    let config = UdpTrackerConfig {
        tick: if wait_for_retransmit {
            retry_tick
        } else {
            TEST_TIMEOUT * 2
        },
        retransmit: if wait_for_retransmit {
            RetransmitSchedule::new(retry_delay, 2)
        } else {
            RetransmitSchedule::BEP15
        },
        ..UdpTrackerConfig::default()
    };
    let local = (Ipv4Addr::LOCALHOST, 0).into();
    let tracker = UdpSocket::bind(local).await.expect("bind fake tracker");
    let addr = tracker.local_addr().expect("tracker address");
    let (outbound, _receivers) = UdpMux::bind(
        local,
        Config {
            send_queue_bytes: ANNOUNCE_REQUEST_LEN,
            send_reserved_bytes: 0,
            ..Config::default()
        },
    )
    .expect("bind send mux");
    let outbound_sender = outbound.sender();
    let outbound_stats = outbound.stats();
    // Drive reply delivery independently so the outbound mux can stay paused. Mirror the
    // two transaction routes used by the first request.
    let (inbound, receivers) = UdpMux::bind(local, Config::default()).expect("bind receive mux");
    let reply_addr = inbound.local_addr();
    let reply_sender = inbound.sender();
    let stats = inbound.stats();
    let inbound_task = tokio::spawn(inbound.run());
    let rng = StdRng::seed_from_u64(RNG_SEED);
    let mut ids = StdRng::seed_from_u64(RNG_SEED);
    let connect_id = ids.next_u32();
    let announce_id = ids.next_u32();
    let _guards = time::timeout(TEST_TIMEOUT, async {
        (
            reply_sender
                .register_tracker(addr, connect_id)
                .await
                .expect("register connect"),
            reply_sender
                .register_tracker(addr, announce_id)
                .await
                .expect("register announce"),
        )
    })
    .await
    .expect("register reply routes");

    let (commands, queue) = mpsc::channel(2);
    let mut actor = pin!(run(
        outbound_sender.clone(),
        receivers.tracker,
        queue,
        config,
        crate::ResponseLimits::default(),
        rng
    ));
    let mut outbound = pin!(outbound.run());
    let (first, mut response) = command(addr);
    assert!(commands.try_send(first).is_ok());
    let handshake = async {
        let mut packet = [0; ANNOUNCE_REQUEST_LEN];
        let len = tracker
            .recv_from(&mut packet)
            .await
            .expect("receive connect")
            .0;
        assert_eq!(
            decode_request(&packet[..len]).expect("decode connect"),
            UdpRequest::Connect {
                transaction_id: connect_id
            }
        );
        tracker
            .send_to(&encode_connect_response(connect_id, 42), reply_addr)
            .await
            .expect("send connect reply");
        let len = tracker
            .recv_from(&mut packet)
            .await
            .expect("receive announce")
            .0;
        assert!(
            matches!(decode_request(&packet[..len]), Ok(UdpRequest::Announce { transaction_id, .. }) if transaction_id == announce_id)
        );
    };
    tokio::select! {
        result = time::timeout(TEST_TIMEOUT, handshake) => result.expect("start announce"),
        result = &mut outbound => panic!("mux stopped: {result:?}"),
        () = &mut actor => panic!("actor stopped"),
    }

    let _waiting = if wait_for_retransmit {
        outbound_sender
            .try_send(Class::Tracker, addr, vec![0; ANNOUNCE_REQUEST_LEN].into())
            .expect("fill the paused mux send queue");
        // The first announce was admitted before its receipt in `handshake`. Leave a tick
        // past its wire deadline so the next actor poll starts the retransmit.
        time::sleep(retry_delay + retry_tick).await;
        None
    } else {
        let (unrelated, waiting) = command(reply_addr);
        assert!(commands.try_send(unrelated).is_ok());
        Some(waiting)
    };
    assert!(
        poll_fn(|cx| Poll::Ready(actor.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    if wait_for_retransmit {
        assert_eq!(
            outbound_stats
                .snapshot()
                .class(Class::Tracker)
                .send_backpressure,
            0,
            "the actor must wait for capacity without nonblocking send retries"
        );
    }

    tracker
        .send_to(
            &encode_announce_response_v4(announce_id, 300, 2, 3, &[]),
            reply_addr,
        )
        .await
        .expect("send announce reply");
    time::timeout(TEST_TIMEOUT, async {
        while stats.snapshot().class(Class::Tracker).received < 2 {
            yield_now().await;
        }
    })
    .await
    .expect("mux queued the announce reply");
    assert!(
        poll_fn(|cx| Poll::Ready(actor.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert!(
        matches!(response.try_recv(), Ok(Ok(UdpResponse::Announce { transaction_id, .. })) if transaction_id == announce_id)
    );
    inbound_task.abort();
}
