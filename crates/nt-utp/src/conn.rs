//! A single reliable uTP byte stream driven by datagrams and timers.

mod ack;
#[cfg(test)]
mod ack_tests;
mod incoming;
mod outgoing;
#[cfg(test)]
mod pmtu_tests;
mod receive;
mod send;

use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::ledbat::Ledbat;
use crate::packet::{Datagram, HEADER_LEN, Header, Packet, PacketType};
use crate::pmtu::{
    BLACK_HOLE_FALLBACK_TIMEOUTS, BLACK_HOLE_RESET_TIMEOUTS, PmtuConfig, SAFE_PAYLOAD_SIZE, Search,
};
use crate::rtt::Rtt;
use crate::{Config, IncomingConfig, Time};

use self::ack::Ack;
use self::receive::ReceiveBuffer;
use self::send::SendBuffer;

/// Connection lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Waiting for the acknowledgment of an outgoing SYN.
    SynSent,
    /// A responder waiting for confirmation of its handshake response.
    SynRecv,
    /// An established stream.
    Connected,
    /// The local FIN is in flight or acknowledged while awaiting the peer's FIN.
    FinSent,
    /// Gracefully closed or timed out.
    Closed,
    /// Forcibly terminated.
    Reset,
}

/// Reason a connection stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    /// Both sides finished the stream.
    Finished,
    /// The peer stopped responding or a retransmission limit was reached.
    TimedOut,
    /// The peer sent RESET.
    PeerReset,
    /// The stream was reset locally. See [`Connection::reset_reason`] for details.
    Aborted,
}

/// Detailed cause of a connection entering [`State::Reset`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetReason {
    /// The application aborted the stream or reduced the ceiling below in-flight DATA.
    Aborted,
    /// The peer sent RESET.
    PeerReset,
    /// Sequenced DATA hit its PMTU timeout limit or exceeds the known path limit.
    PmtuBlackHole,
}

/// Notification for the application driving a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// The handshake completed.
    Connected,
    /// In-order payload is ready to drain with [`Connection::read`].
    Readable,
    /// The stream opened or capacity became available after a partial write.
    Writable,
    /// The stream stopped. In-order bytes can still be drained.
    Closed {
        /// The reason the stream stopped.
        reason: CloseReason,
    },
}

/// Stream notifications, including receive-side EOF.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamEvent {
    /// A notification also available through the original event API.
    Connection(Event),
    /// The peer's FIN is in order. Drain any remaining reads before returning EOF.
    ReadClosed,
}

/// One encoded UDP datagram ready for the caller to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transmit {
    /// Datagram bytes including the uTP header.
    pub datagram: Bytes,
}

#[derive(Debug, Default)]
struct Notifications {
    connected: bool,
    readable: bool,
    writable: bool,
    read_closed: bool,
    closed: Option<CloseReason>,
}

/// An independent sans-IO uTP connection with bounded stream buffers.
#[derive(Debug)]
pub struct Connection {
    config: Config,
    state: State,
    recv_id: u16,
    send_id: u16,
    send: SendBuffer,
    receive: ReceiveBuffer,
    rtt: Rtt,
    cc: Ledbat,
    pmtu: Option<Search>,
    path_payload_ceiling: usize,
    peer_window: usize,
    window_stamp: Option<u32>,
    advertised_window: u32,
    delay_reply: u32,
    last_recv: Instant,
    last_send: Instant,
    rto_at: Option<Instant>,
    retries: u8,
    loss_until: Option<u16>,
    handshake_deadline: Option<Instant>,
    state_retry_delay: Option<Duration>,
    holepunch_response: bool,
    syn_pending: bool,
    handshake_sent_at: Option<Instant>,
    outgoing_confirmation: Option<(u16, u16)>,
    ack: Ack,
    keepalive_pending: bool,
    probe_pending: bool,
    write_blocked: bool,
    closing: bool,
    fin_acked: bool,
    close_until: Option<Instant>,
    reset_pending: bool,
    reset_reason: Option<ResetReason>,
    terminal_output_reported: bool,
    events: Notifications,
}

impl Connection {
    /// Opens an outgoing connection using a random receive ID and initial sequence.
    pub fn connect(config: Config, recv_id: u16, initial_seq: u16, now: Instant) -> Self {
        Self::new(config, State::SynSent, recv_id, initial_seq, 0, now)
    }

    /// Accepts a decoded SYN using a caller-generated random initial sequence.
    pub fn accept(config: Config, syn: Packet<'_>, initial_seq: u16, time: Time) -> Option<Self> {
        Self::accept_with_incoming_config(config, IncomingConfig::default(), syn, initial_seq, time)
    }

    /// Accepts a SYN with a configurable responder timeout and retry budget.
    pub fn accept_with_incoming_config(
        config: Config,
        incoming: IncomingConfig,
        syn: Packet<'_>,
        initial_seq: u16,
        time: Time,
    ) -> Option<Self> {
        let header = syn.header;
        if header.packet_type != PacketType::Syn || !syn.payload.is_empty() {
            return None;
        }

        let mut conn = Self::new(
            config,
            State::SynRecv,
            header.connection_id.wrapping_add(1),
            initial_seq,
            header.seq_nr,
            time.now,
        );
        conn.begin_response(incoming, header, time);
        Some(conn)
    }

    fn begin_response(&mut self, incoming: IncomingConfig, header: Header, time: Time) {
        self.receive_header(header, time);
        let incoming = incoming.normalize();
        let lifetime = incoming.syn_recv_timeout.min(self.config.idle_timeout);
        self.handshake_deadline = time.now.checked_add(lifetime);
        self.state_retry_delay = (incoming.state_retransmits != 0).then_some(lifetime / 2);
    }

    // Only a SYN that was emitted participates in arbitration. An unsent local
    // proposal cannot have influenced the initiator's choice.
    pub(crate) fn sent_syn(&self) -> Option<(u16, u16)> {
        self.handshake_sent_at
            .map(|_| (self.recv_id, self.send.next_seq))
    }

    pub(crate) fn adopt_syn(&mut self, incoming: IncomingConfig, header: Header, time: Time) {
        debug_assert_eq!(self.state, State::SynSent);
        self.state = State::SynRecv;
        self.recv_id = header.connection_id.wrapping_add(1);
        self.send_id = header.connection_id;
        self.receive.ack = header.seq_nr;
        self.rto_at = None;
        self.retries = 0;
        self.handshake_sent_at = None;
        self.syn_pending = true;
        self.holepunch_response = true;
        self.begin_response(incoming, header, time);
    }

    pub(crate) fn claim_incoming(&mut self) {
        self.holepunch_response = true;
    }

    pub(crate) fn has_connected_event(&self) -> bool {
        self.events.connected
    }

    pub(crate) fn confirm_stateless(
        config: Config,
        datagram: Datagram<Bytes>,
        initial_seq: u16,
        time: Time,
    ) -> Self {
        let header = datagram.header();
        let mut conn = Self::new(
            config,
            State::SynRecv,
            header.connection_id,
            initial_seq,
            header.seq_nr.wrapping_sub(1),
            time.now,
        );
        conn.handshake_sent_at = Some(time.now);
        conn.handle_owned(datagram, time);
        conn
    }

    fn new(
        config: Config,
        state: State,
        recv_id: u16,
        initial_seq: u16,
        ack: u16,
        now: Instant,
    ) -> Self {
        let mut config = config.normalize();
        let pmtu = if config.max_payload_size > SAFE_PAYLOAD_SIZE {
            let (search, floor) = Search::new(PmtuConfig::new(config.max_payload_size));
            config.max_payload_size = floor;
            Some(search)
        } else {
            None
        };
        let send_id = if state == State::SynSent {
            recv_id.wrapping_add(1)
        } else {
            recv_id.wrapping_sub(1)
        };
        Self {
            send: SendBuffer::new(initial_seq),
            receive: ReceiveBuffer::new(config.receive_buffer_bytes, ack),
            rtt: Rtt::new(config.min_timeout),
            cc: Ledbat::from_config(&config),
            pmtu,
            path_payload_ceiling: crate::pmtu::MAX_PAYLOAD_SIZE,
            advertised_window: config.receive_buffer_bytes,
            config,
            state,
            recv_id,
            send_id,
            peer_window: 0,
            window_stamp: None,
            delay_reply: 0,
            last_recv: now,
            last_send: now,
            rto_at: None,
            retries: 0,
            loss_until: None,
            handshake_deadline: None,
            state_retry_delay: None,
            holepunch_response: false,
            syn_pending: true,
            handshake_sent_at: None,
            outgoing_confirmation: None,
            ack: Ack::Idle,
            keepalive_pending: false,
            probe_pending: false,
            write_blocked: false,
            closing: false,
            fin_acked: false,
            close_until: None,
            reset_pending: false,
            reset_reason: None,
            terminal_output_reported: false,
            events: Notifications::default(),
        }
    }

    pub(crate) fn handshake_expired(&self, now: Instant) -> bool {
        self.handshake_deadline
            .is_some_and(|deadline| deadline <= now)
    }

    /// Returns the current lifecycle state.
    pub fn state(&self) -> State {
        self.state
    }

    /// Returns the connection ID for incoming data.
    pub fn recv_id(&self) -> u16 {
        self.recv_id
    }

    /// Returns the connection ID for outgoing data.
    pub fn send_id(&self) -> u16 {
        self.send_id
    }

    /// Sets the ceiling for future DATA and restarts discovery at the floor.
    ///
    /// Already sequenced DATA retains its packet boundaries on retransmission.
    /// See [`PmtuConfig`] for the link MTU requirements.
    pub fn set_max_payload_size(&mut self, size: usize) {
        if !self.terminal() {
            let (search, floor) = Search::new(PmtuConfig::new(size.min(self.path_payload_ceiling)));
            self.restart_pmtu_search(search, floor);
        }
    }

    pub(crate) fn set_path_payload_ceiling(&mut self, ceiling: usize) {
        self.path_payload_ceiling = ceiling;
        if let Some(search) = &self.pmtu
            && search.ceiling() > ceiling
        {
            self.set_pmtu_discovery(search.retry_config());
        }
    }

    /// Starts or restarts automatic discovery for future DATA packets.
    ///
    /// See [`PmtuConfig`] for the link MTU and IP fragmentation requirements.
    /// If already sequenced DATA exceeds the new ceiling, the connection is
    /// aborted because a retransmission must preserve the original packet boundary.
    pub fn set_pmtu_discovery(&mut self, mut config: PmtuConfig) {
        if self.terminal() {
            return;
        }
        config.max_payload_size = config.max_payload_size.min(self.path_payload_ceiling);
        let (search, floor) = Search::new(config);
        if !self.send.fits_payload_limit(search.ceiling()) {
            self.abort();
            return;
        }
        self.restart_pmtu_search(search, floor);
    }

    fn restart_pmtu_search(&mut self, search: Search, floor: usize) {
        self.pmtu = Some(search);
        self.update_payload_size(floor);
    }

    /// Returns the current DATA payload limit for new packets.
    pub fn max_payload_size(&self) -> usize {
        self.config.max_payload_size
    }

    pub(crate) fn on_packet_too_large(&mut self, size: usize, now: Instant) -> bool {
        if self.terminal() || size <= HEADER_LEN + 1 {
            return false;
        }
        let confirmed = self.max_payload_size();
        let Some(search) = &mut self.pmtu else {
            return false;
        };
        let Some((payload_size, path_limit)) = search.reject(size - HEADER_LEN, confirmed, now)
        else {
            return false;
        };
        let retry_probe = self.send.retry_probe_above(search.ceiling());
        if retry_probe {
            search.cancel_probe();
        }
        if payload_size != confirmed {
            self.update_payload_size(payload_size);
        }
        if !self.send.fits_payload_limit(path_limit) {
            // uTP ACKs identify whole DATA packets. A sequenced payload that
            // exceeds the path limit requires a fresh stream and sequence space.
            self.reset_local(ResetReason::PmtuBlackHole);
        } else if retry_probe && self.send.oldest().is_some_and(|packet| packet.pending) {
            self.rto_at = None;
        }
        true
    }

    /// Returns PMTU settings for a fresh stream after a [`ResetReason::PmtuBlackHole`].
    ///
    /// On `Event::Closed`, capture these settings before removing the old
    /// connection. Open a new stream, pass them to [`Self::set_pmtu_discovery`]
    /// before sending DATA, and resume at the application protocol layer. The
    /// new stream starts at the floor and can probe up to the last known ceiling.
    pub fn pmtu_retry_config(&self) -> Option<PmtuConfig> {
        self.pmtu
            .as_ref()
            .filter(|_| self.reset_reason == Some(ResetReason::PmtuBlackHole))
            .map(Search::retry_config)
    }

    /// Returns the detailed reset reason, including after the close event is consumed.
    pub fn reset_reason(&self) -> Option<ResetReason> {
        self.reset_reason
    }

    fn observe_data_timeout(&mut self, now: Instant, retries_exhausted: bool) -> bool {
        let mss = self.max_payload_size();
        let Some(search) = &mut self.pmtu else {
            return false;
        };
        let floor = search.floor();
        let Some(timeouts) = self.send.count_oversized_timeout(floor) else {
            return false;
        };
        let reset = retries_exhausted || timeouts >= BLACK_HOLE_RESET_TIMEOUTS;
        if mss > floor && (reset || timeouts >= BLACK_HOLE_FALLBACK_TIMEOUTS) {
            search.fall_back(mss, now);
            self.send.clear_probe();
            self.update_payload_size(floor);
        }
        if reset {
            self.reset_local(ResetReason::PmtuBlackHole);
        }
        reset
    }

    fn update_payload_size(&mut self, size: usize) {
        self.config.max_payload_size = size;
        self.cc.set_mss(size);
    }

    /// Queues as much of the supplied prefix as the send buffer can hold.
    ///
    /// The caller retains a clone or slice if it needs to retry the remainder.
    pub fn write(&mut self, mut payload: Bytes) -> usize {
        if self.closing || self.terminal() {
            return 0;
        }
        let accepted = payload
            .len()
            .min(self.config.send_buffer_bytes - self.send.bytes);
        self.write_blocked |= accepted < payload.len();
        if accepted > 0 {
            self.send.enqueue(payload.split_to(accepted));
        }
        if self.send.bytes == self.config.send_buffer_bytes {
            self.events.writable = false;
        }
        accepted
    }

    /// Removes the next in-order payload chunk, freeing receive-window space.
    /// Significant increases can queue an immediate window update.
    pub fn read(&mut self) -> Option<Bytes> {
        let payload = self.receive.read()?;
        self.events.readable = self.receive.readable() && self.events.readable;
        if !self.terminal() && self.should_update_window() {
            self.ack
                .ready(self.ack.sample().unwrap_or(self.delay_reply));
        }
        Some(payload)
    }

    /// Finishes the stream after sending all accepted bytes. Further writes are rejected.
    pub fn close(&mut self) {
        self.closing = true;
        self.events.writable = false;
    }

    /// Aborts the stream and queues a RESET.
    pub fn abort(&mut self) {
        if !self.terminal() {
            self.reset_local(ResetReason::Aborted);
        }
    }

    fn reset_local(&mut self, reason: ResetReason) {
        // A SYN that never left this engine has no remote state to reset.
        self.reset_pending = self.state != State::SynSent || self.handshake_sent_at.is_some();
        self.reset_reason = Some(reason);
        self.stop(State::Reset, CloseReason::Aborted);
    }

    /// Removes the next coalesced application notification.
    pub fn poll_event(&mut self) -> Option<Event> {
        self.poll_ready_event().or_else(|| self.poll_closed())
    }

    /// Removes the next coalesced stream notification, including receive EOF.
    ///
    /// Use this in place of the original event poll. Already buffered bytes
    /// remain readable. ReadClosed follows their Readable notification and
    /// precedes the connection's Closed notification.
    pub fn poll_stream_event(&mut self) -> Option<StreamEvent> {
        if let Some(event) = self.poll_ready_event() {
            Some(StreamEvent::Connection(event))
        } else if std::mem::take(&mut self.events.read_closed) {
            Some(StreamEvent::ReadClosed)
        } else {
            self.poll_closed().map(StreamEvent::Connection)
        }
    }

    fn poll_ready_event(&mut self) -> Option<Event> {
        if std::mem::take(&mut self.events.connected) {
            Some(Event::Connected)
        } else if std::mem::take(&mut self.events.readable) {
            Some(Event::Readable)
        } else if std::mem::take(&mut self.events.writable) {
            Some(Event::Writable)
        } else {
            None
        }
    }

    fn poll_closed(&mut self) -> Option<Event> {
        self.events
            .closed
            .take()
            .map(|reason| Event::Closed { reason })
    }

    /// Reports whether the caller can discard this connection without losing output.
    pub fn is_reapable(&self) -> bool {
        self.terminal()
            && self.close_until.is_none()
            && !self.reset_pending
            && !self.ack.is_ready()
            && !self.receive.readable()
            && !self.events.connected
            && self.events.closed.is_none()
    }

    /// Whether a closed or reset connection still owes a final ACK or RESET.
    ///
    /// Polling that output can change reapability without another stream event.
    /// A connection waiting only for its linger deadline needs timer service instead.
    pub fn has_pending_terminal_output(&self) -> bool {
        self.terminal() && (self.reset_pending || self.ack.is_ready())
    }

    fn terminal(&self) -> bool {
        matches!(self.state, State::Closed | State::Reset)
    }

    fn stop(&mut self, state: State, reason: CloseReason) {
        self.state = state;
        self.closing = true;
        self.syn_pending = false;
        self.ack = Ack::Idle;
        self.send = SendBuffer::new(self.send.next_seq);
        self.receive.discard_reorder();
        self.events.writable = false;
        self.events.closed = Some(reason);
    }
}

fn backoff_factor(exponent: u32) -> u32 {
    1_u32.checked_shl(exponent).unwrap_or(u32::MAX)
}

#[cfg(test)]
#[path = "../tests/ledbat_sim/scenarios.rs"]
mod ledbat_sim;
