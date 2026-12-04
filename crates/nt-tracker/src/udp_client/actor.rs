use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant as StdInstant};

use nt_net::udp::{
    Class, Datagram, Receiver, RegisterTrackerError, TrackerTransaction, TrySendError, UdpSender,
};
use rand::Rng;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, Id, JoinSet};
use tokio::time::{self, Instant, MissedTickBehavior};

use crate::udp::{
    ConnectionId, UdpResponse, decode_response_with_limits, encode_announce_request_with_url_data,
    encode_connect_request, encode_scrape_request_for_family, response_transaction,
};
use crate::{ResponseLimits, TrackerError};

use super::state::{Cache, Expected, Retry, tracker_result};
use super::{Command, Operation, UdpTrackerConfig, UdpTrackerError};

#[cfg(test)]
mod tests;

pub(super) async fn run(
    sender: UdpSender,
    mut receiver: Receiver,
    mut commands: mpsc::Receiver<Command>,
    config: UdpTrackerConfig,
    limits: ResponseLimits,
    rng: impl Rng,
) {
    let mut io = Transport {
        sender,
        rng,
        config: &config,
        registrations: JoinSet::new(),
    };
    let mut cache = Cache::new(&config);
    let mut endpoints = BTreeMap::<SocketAddr, Endpoint>::new();
    let mut tick = time::interval(config.tick);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let now = || Instant::now().into_std();

    loop {
        tokio::select! {
            command = commands.recv() => {
                let Some(command) = command else { break };
                if command.reply.is_closed() {
                    continue;
                }
                if endpoints.is_empty() {
                    tick.reset();
                }
                let addr = command.endpoint;
                let endpoint = endpoints.entry(addr).or_default();
                endpoint.pending.push(Pending::new(command));
                endpoint.drive(addr, &cache, &mut io, now, false);
                if endpoint.pending.is_empty() {
                    endpoints.remove(&addr);
                }
            }
            datagram = receiver.recv() => {
                let Some(Datagram { source, payload }) = datagram else { break };
                if let Some(endpoint) = endpoints.get_mut(&source)
                    && endpoint.receive_packet(source, &payload, limits, &mut cache)
                {
                    endpoint.drive(source, &cache, &mut io, now, false);
                    if endpoint.pending.is_empty() {
                        endpoints.remove(&source);
                    }
                }
            }
            registered = io.registrations.join_next_with_id(), if !io.registrations.is_empty() => {
                let (task, (addr, id, result)) = match registered {
                    Some(Ok(registered)) => registered,
                    Some(Err(error)) if error.is_cancelled() => continue,
                    _ => break,
                };
                if let Some(endpoint) = endpoints.get_mut(&addr)
                    && endpoint.registered(task, id, result)
                {
                    endpoint.drive(addr, &cache, &mut io, now, false);
                    if endpoint.pending.is_empty() {
                        endpoints.remove(&addr);
                    }
                }
            }
            addr = poll_fn(|cx| {
                let now = now();
                for (&addr, endpoint) in &mut endpoints {
                    if endpoint.poll_sends(now, &cache, &config, cx).is_ready() {
                        return Poll::Ready(addr);
                    }
                }
                Poll::Pending
            }) => {
                if let Some(endpoint) = endpoints.get_mut(&addr) {
                    endpoint.drive(addr, &cache, &mut io, now, false);
                    if endpoint.pending.is_empty() {
                        endpoints.remove(&addr);
                    }
                }
            }
            _ = tick.tick(), if !endpoints.is_empty() => {
                for (&addr, endpoint) in &mut endpoints {
                    endpoint.drive(addr, &cache, &mut io, now, true);
                }
                endpoints.retain(|_, endpoint| !endpoint.pending.is_empty());
            }
        }
    }
}

#[derive(Default)]
struct Endpoint {
    connection: Option<ConnectionId>,
    connect: Option<Exchange>,
    pending: Vec<Pending>,
}

impl Endpoint {
    fn drive(
        &mut self,
        addr: SocketAddr,
        cache: &Cache,
        io: &mut Transport<'_, impl Rng>,
        now: impl Fn() -> StdInstant,
        on_tick: bool,
    ) {
        // Retain an active endpoint's ID even if another endpoint evicts it from the cache.
        self.connection = self.connection.or_else(|| cache.get(addr, now()));
        let mut index = 0;
        while let Some(pending) = self.pending.get_mut(index) {
            if pending.command.reply.is_closed() {
                self.pending.swap_remove(index);
                continue;
            }
            let now = now();
            let connection = self.connection.filter(|id| cache.is_valid(*id, now));
            match pending
                .prepare(connection, now, io.config, on_tick)
                .and_then(|delay| {
                    if let (Some(connection), Some(delay)) = (connection, delay) {
                        let packet = Packet::Operation(connection, &pending.command.operation);
                        io.send(addr, &mut pending.exchange, packet, delay)?;
                    }
                    Ok(())
                }) {
                Ok(()) => index += 1,
                Err(error) => self.pending.swap_remove(index).finish(Err(error)),
            }
        }

        let Some(n) = self
            .pending
            .iter()
            .filter(|pending| pending.connection.is_none())
            .map(|pending| pending.exchange.retry.attempt())
            .min()
        else {
            self.connect = None;
            return;
        };
        let exchange = self.connect.get_or_insert_with(|| Exchange::new(n));
        let result =
            exchange
                .retry
                .ready(now(), io.config, on_tick)
                .and_then(|delay| match delay {
                    Some(delay) => io.send(addr, exchange, Packet::Connect, delay),
                    None => Ok(()),
                });
        if let Err(error) = result {
            self.fail_connect(error);
        } else if exchange.retry.is_waiting() {
            self.clear_waiters_backpressure();
        }
    }

    fn poll_sends(
        &mut self,
        now: StdInstant,
        cache: &Cache,
        config: &UdpTrackerConfig,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        if let Some(connect) = self.connect.as_mut().filter(|c| c.send.is_some()) {
            if !self
                .pending
                .iter()
                .any(|p| p.connection.is_none() && !p.command.reply.is_closed())
            {
                return Poll::Ready(());
            }
            if let Poll::Ready(result) = connect.poll_send(now, config, cx) {
                match result {
                    Ok(()) => self.clear_waiters_backpressure(),
                    Err(error) => self.fail_connect(error),
                }
                return Poll::Ready(());
            }
        }

        for (index, pending) in self.pending.iter_mut().enumerate() {
            // Wake on cancellation even while waiting for a shared connect response.
            if pending.command.reply.poll_closed(cx).is_ready() {
                return Poll::Ready(());
            }
            if pending.exchange.send.is_none() {
                continue;
            }
            if self.connection.filter(|id| cache.is_valid(*id, now)) != pending.connection {
                // Re-drive the endpoint before allowing a stale datagram to be queued.
                return Poll::Ready(());
            }
            if let Poll::Ready(result) = pending.exchange.poll_send(now, config, cx) {
                if let Err(error) = result {
                    self.pending.swap_remove(index).finish(Err(error));
                }
                return Poll::Ready(());
            }
        }
        Poll::Pending
    }

    fn clear_waiters_backpressure(&mut self) {
        // A queued connect ends the local backpressure episode for its waiters.
        for pending in self.pending.iter_mut().filter(|p| p.connection.is_none()) {
            pending.exchange.retry.clear_backpressure();
        }
    }

    fn registered(&mut self, task: Id, id: u32, result: RegistrationResult) -> bool {
        if let Some(connect) = self.connect.as_mut().filter(|e| e.is_registering(task)) {
            if let Err(error) = connect.registered(id, result) {
                self.fail_connect(error);
            }
            return true;
        }
        if let Some(index) = self
            .pending
            .iter()
            .position(|pending| pending.exchange.is_registering(task))
        {
            if let Err(error) = self.pending[index].exchange.registered(id, result) {
                self.pending.swap_remove(index).finish(Err(error));
            }
            return true;
        }
        false
    }

    fn fail_connect(&mut self, error: UdpTrackerError) {
        self.connect = None;
        let mut index = 0;
        while let Some(pending) = self.pending.get(index) {
            if pending.connection.is_none() {
                self.pending.swap_remove(index).finish(Err(error.clone()));
            } else {
                index += 1;
            }
        }
    }

    fn receive_packet(
        &mut self,
        addr: SocketAddr,
        payload: &[u8],
        limits: ResponseLimits,
        cache: &mut Cache,
    ) -> bool {
        match decode_response_with_limits(payload, addr.is_ipv6(), limits) {
            Ok(response) => self.receive(addr, response, cache),
            Err(TrackerError::ResponseTooLarge) => {
                response_transaction(payload).is_some_and(|id| self.reject_oversized(id))
            }
            Err(_) => false,
        }
    }

    fn reject_oversized(&mut self, id: u32) -> bool {
        let error = UdpTrackerError::Protocol(TrackerError::ResponseTooLarge);
        if self.connect.as_ref().and_then(Exchange::sent_id) == Some(id) {
            self.fail_connect(error);
            return true;
        }
        if let Some(index) = self
            .pending
            .iter()
            .position(|pending| pending.exchange.sent_id() == Some(id))
        {
            self.pending.swap_remove(index).finish(Err(error));
            return true;
        }
        false
    }

    /// Returns whether the packet changed endpoint state.
    fn receive(&mut self, addr: SocketAddr, response: UdpResponse, cache: &mut Cache) -> bool {
        if self
            .connect
            .as_ref()
            .is_some_and(|exchange| exchange.matches(Expected::Connect, &response))
        {
            match tracker_result(response) {
                Ok(UdpResponse::Connect { connection_id, .. }) => {
                    self.connect = None;
                    let connection = ConnectionId::new(connection_id, Instant::now().into_std());
                    cache.insert(addr, connection);
                    self.connection = Some(connection);
                    // Record which requests acquired this ID even if it expires before drive.
                    for pending in self.pending.iter_mut().filter(|p| p.connection.is_none()) {
                        pending.set_connection(Some(connection));
                    }
                }
                Err(error) => self.fail_connect(error),
                _ => {}
            }
            return true;
        }
        let Some(index) = self.pending.iter().position(|pending| {
            pending
                .exchange
                .matches(pending.command.operation.expected(), &response)
        }) else {
            return false;
        };
        let pending = self.pending.swap_remove(index);
        let result = tracker_result(response);
        if result.is_err()
            && let Some(id) = pending.connection
        {
            cache.invalidate(addr, id);
            if self.connection == Some(id) {
                self.connection = None;
            }
        }
        pending.finish(result);
        true
    }
}

struct Pending {
    // Dropped before the command's lifetime receipt, including on actor shutdown.
    exchange: Exchange,
    command: Command,
    connection: Option<ConnectionId>,
}

impl Pending {
    fn new(command: Command) -> Self {
        Self {
            command,
            exchange: Exchange::new(0),
            connection: None,
        }
    }

    fn finish(self, result: Result<UdpResponse, UdpTrackerError>) {
        drop(self.exchange);
        self.command.finish(result);
    }

    fn set_connection(&mut self, connection: Option<ConnectionId>) {
        if self.connection != connection {
            self.connection = connection;
            // A different connection ID requires a new packet/transaction but keeps the
            // operation's retransmit budget.
            self.exchange.clear_route();
            self.exchange.retry.restart_wire();
        }
    }

    fn prepare(
        &mut self,
        connection: Option<ConnectionId>,
        now: StdInstant,
        config: &UdpTrackerConfig,
        on_tick: bool,
    ) -> Result<Option<Duration>, UdpTrackerError> {
        let Some(mut delay) = self.exchange.retry.ready(now, config, on_tick)? else {
            return Ok(None);
        };
        if self.connection.is_some()
            && self.connection != connection
            && !self.exchange.retry.has_sent()
        {
            // An unusable ID costs an attempt even if no operation packet was queued.
            delay = self.exchange.retry.advance(config)?;
        }
        self.set_connection(connection);
        Ok(Some(delay))
    }
}

struct Exchange {
    retry: Retry,
    route: Option<Route>,
    send: Option<SendFuture>,
}

type SendFuture = Pin<Box<dyn Future<Output = Result<Duration, UdpTrackerError>> + Send>>;

enum Route {
    Registering(AbortHandle),
    Registered { id: u32, _guard: TrackerTransaction },
}

type RegistrationResult = Result<TrackerTransaction, RegisterTrackerError>;

impl Exchange {
    fn new(n: u32) -> Self {
        Self {
            retry: Retry::new(n),
            route: None,
            send: None,
        }
    }

    fn matches(&self, expected: Expected, response: &UdpResponse) -> bool {
        self.sent_id()
            .is_some_and(|id| expected.matches(id, response))
    }

    fn sent_id(&self) -> Option<u32> {
        match self.route {
            Some(Route::Registered { id, .. }) if self.retry.has_sent() => Some(id),
            _ => None,
        }
    }

    fn is_registering(&self, task: Id) -> bool {
        matches!(&self.route, Some(Route::Registering(handle)) if handle.id() == task)
    }

    fn registered(&mut self, id: u32, result: RegistrationResult) -> Result<(), UdpTrackerError> {
        self.route = None;
        match result {
            Ok(guard) => self.route = Some(Route::Registered { id, _guard: guard }),
            Err(RegisterTrackerError::Closed) => return Err(UdpTrackerError::Closed),
            Err(RegisterTrackerError::WrongAddressFamily) => {
                return Err(UdpTrackerError::WrongAddressFamily);
            }
            Err(
                RegisterTrackerError::Busy
                | RegisterTrackerError::TooManyTransactions
                | RegisterTrackerError::AlreadyRegistered,
            ) => self.retry.registration_blocked(Instant::now().into_std()),
        }
        Ok(())
    }

    fn poll_send(
        &mut self,
        now: StdInstant,
        config: &UdpTrackerConfig,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), UdpTrackerError>> {
        let Some(send) = &mut self.send else {
            return Poll::Pending;
        };
        self.retry.check_local_timeout(now, config)?;
        match send.as_mut().poll(cx) {
            Poll::Pending => {
                self.retry.waiting_for_mux(now);
                Poll::Pending
            }
            Poll::Ready(result) => {
                self.send = None;
                // Record admission before the receive branch can observe a reply.
                self.retry.sent(Instant::now().into_std(), result?);
                Poll::Ready(Ok(()))
            }
        }
    }

    fn clear_route(&mut self) {
        self.send = None;
        if let Some(Route::Registering(task)) = self.route.take() {
            task.abort();
        }
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        self.clear_route();
    }
}

impl Operation {
    fn expected(&self) -> Expected {
        match self {
            Self::Announce { .. } => Expected::Announce,
            Self::Scrape(_) => Expected::Scrape,
        }
    }
}

enum Packet<'a> {
    Connect,
    Operation(ConnectionId, &'a Operation),
}

impl Packet<'_> {
    fn encode(self, id: u32, ipv6: bool) -> Result<Vec<u8>, UdpTrackerError> {
        match self {
            Self::Connect => Ok(encode_connect_request(id)),
            Self::Operation(
                connection,
                Operation::Announce {
                    request,
                    request_string,
                },
            ) => Ok(encode_announce_request_with_url_data(
                connection.id,
                id,
                request,
                ipv6,
                request_string,
            )?),
            Self::Operation(connection, Operation::Scrape(hashes)) => Ok(
                encode_scrape_request_for_family(connection.id, id, hashes, ipv6)?,
            ),
        }
    }
}

struct Transport<'a, R> {
    sender: UdpSender,
    rng: R,
    config: &'a UdpTrackerConfig,
    registrations: JoinSet<(SocketAddr, u32, RegistrationResult)>,
}

impl<R: Rng> Transport<'_, R> {
    fn send(
        &mut self,
        addr: SocketAddr,
        exchange: &mut Exchange,
        packet: Packet<'_>,
        delay: Duration,
    ) -> Result<(), UdpTrackerError> {
        if exchange.send.is_some() {
            return Ok(());
        }
        let id = match &exchange.route {
            Some(Route::Registered { id, .. }) => *id,
            Some(Route::Registering(_)) => return Ok(()),
            None => {
                // Count cancelled tasks until their results are drained as well.
                if self.registrations.len() == self.config.max_in_flight {
                    return Ok(());
                }
                let id = self.rng.next_u32();
                let sender = self.sender.clone();
                let timeout = self.config.tick;
                let task = self.registrations.spawn(async move {
                    let result = time::timeout(timeout, sender.register_tracker(addr, id))
                        .await
                        .unwrap_or(Err(RegisterTrackerError::Busy));
                    (addr, id, result)
                });
                exchange.route = Some(Route::Registering(task));
                return Ok(());
            }
        };
        let sender = self.sender.clone();
        let payload = packet.encode(id, addr.is_ipv6())?.into();
        // At most one datagram per exchange, with every exchange backed by an admitted
        // request. Encoded packets are bounded by the path MTU budget.
        exchange.send = Some(Box::pin(async move {
            match sender.send(Class::Tracker, addr, payload).await {
                Ok(()) => Ok(delay),
                Err(TrySendError::Closed(_)) => Err(UdpTrackerError::Closed),
                Err(TrySendError::TooLarge(_)) => Err(UdpTrackerError::PacketTooLarge),
                Err(TrySendError::WrongAddressFamily(_)) => {
                    Err(UdpTrackerError::WrongAddressFamily)
                }
                Err(TrySendError::Full(_)) => Err(UdpTrackerError::Backpressure),
            }
        }));
        Ok(())
    }
}
