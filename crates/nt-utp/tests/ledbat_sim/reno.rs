use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use super::MSS;
use super::link::{Frame, Link};

const OVERHEAD: usize = 60; // IPv6 and TCP without options.
const MAX_WINDOW: u64 = 2048;

/// ACK-clocked Reno-like AIMD with individual packet feedback. The link supplies
/// delayed loss signals in place of duplicate-ACK detection and an RTO.
#[derive(Debug)]
pub(super) struct Reno {
    cwnd: f64,
    ssthresh: f64,
    next_seq: u64,
    next_attempt: u64,
    recovery_end: u64,
    in_flight: usize,
    retry: VecDeque<u64>,
    received: BTreeSet<u64>,
    next_read: u64,
}

impl Reno {
    pub fn new() -> Self {
        Self {
            cwnd: 10.0,
            ssthresh: MAX_WINDOW as f64,
            next_seq: 0,
            next_attempt: 0,
            recovery_end: 0,
            in_flight: 0,
            retry: VecDeque::new(),
            received: BTreeSet::new(),
            next_read: 0,
        }
    }

    pub fn ack(&mut self, attempt: u64) {
        self.in_flight -= 1;
        if attempt >= self.recovery_end {
            let increase = if self.cwnd < self.ssthresh {
                1.0
            } else {
                1.0 / self.cwnd
            };
            self.cwnd = (self.cwnd + increase).min(MAX_WINDOW as f64);
        }
    }

    pub fn loss(&mut self, seq: u64, attempt: u64) {
        self.in_flight -= 1;
        self.retry.push_back(seq);
        if attempt >= self.recovery_end {
            self.cwnd = (self.cwnd / 2.0).max(2.0);
            self.ssthresh = self.cwnd;
            self.recovery_end = self.next_attempt;
        }
    }

    pub fn transmit(&mut self, now: Duration, link: &mut Link) {
        while self.in_flight < self.cwnd as usize {
            let seq = if let Some(seq) = self.retry.pop_front() {
                seq
            } else if self.next_seq - self.next_read < MAX_WINDOW {
                let seq = self.next_seq;
                self.next_seq += 1;
                seq
            } else {
                break;
            };
            let attempt = self.next_attempt;
            self.next_attempt += 1;
            self.in_flight += 1;
            link.forward(now, MSS + OVERHEAD, true, Frame::TcpData { seq, attempt });
        }
    }

    pub fn receive(&mut self, now: Duration, seq: u64, attempt: u64, link: &mut Link) {
        self.received.insert(seq);
        while self.received.remove(&self.next_read) {
            self.next_read += 1;
        }
        link.reverse(now, OVERHEAD, Frame::TcpAck { attempt });
    }

    pub fn delivered(&self) -> usize {
        self.next_read as usize * MSS
    }
}
