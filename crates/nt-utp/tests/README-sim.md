# Deterministic uTP and LEDBAT simulations

Run the default tests and print the simulation tables with the following commands.

```sh
cargo test -p nt-utp
cargo test -p nt-utp --lib ledbat_sim -- --nocapture --test-threads=1
cargo test -p nt-utp --lib ledbat_sim -- --ignored --nocapture --test-threads=1
```

The harness drives two real uTP `Connection` state machines through their send, receive,
timer, and stream interfaces. A test-only module reads the sender's actual congestion window
and filtered delay. An arbitrary `Instant` anchors virtual time. Packet arrivals, protocol deadlines,
and observation times advance the clock without sleeps or sockets. Finite uTP transfers check
payload bytes in order and require a successful FIN exchange on both ends.

The 20 Mb/s forward link serializes IPv6 packets through a shared drop-tail FIFO. The 200 ms buffer
is equivalent to 500,000 bytes of service and includes the packet being serialized. Base RTT is the
sum of the two propagation delays. The 100 Mb/s reverse path serializes ACKs independently.
The matrix's seeded, independent erasures apply to forward DATA after it consumes link capacity.
Goodput counts application bytes delivered in order and excludes retransmissions and headers.
Both senders use 1,200-byte payloads. The uTP sender uses a 998,400-byte send buffer to align
the test's application writes with MSS boundaries.

## Coexistence

The Reno-like sender starts at 10 MSS, grows per ACK during slow start, and adds about one MSS per
RTT in congestion avoidance. It halves its window at most once per recovery flight. The link
provides delayed loss notifications in place of duplicate-ACK and timeout detection in the model.
Both flows have a continuously backlogged application. [RFC 5681](https://www.rfc-editor.org/rfc/rfc5681.html)

Base RTT was 50 ms with no random loss. The fast run starts TCP at 25 s and measures 40 s of
competition. The long run starts TCP at 35 s and measures 180 s of competition. The yield time is
when three consecutive one-second intervals at or below 25% uTP goodput are first confirmed.
Both runs met that criterion 28 s after TCP started and averaged below 10% in the final 5 s.
The solo p10 and p90 must fall within 80–120 ms. Shared goodput after the first 10 s must reach
at least 17 Mb/s with uTP at or below 25%. [BEP 29](https://www.bittorrent.org/beps/bep_0029.html)

| Run | Phase | Queue p10–p90 ms | uTP Mb/s | TCP-like Mb/s | uTP share | Yield confirmed s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Fast | Solo, last 5 s | 97.6–98.4 | 18.93 | 0 | 100% | — |
| Fast | Shared, after first 10 s | 146.1–170.0 | 4.50 | 14.52 | 23.7% | 28 |
| Fast | Shared, last 5 s | — | 0.87 | 18.18 | 4.5% | — |
| Long | Solo, last 5 s | 98.7–99.3 | 18.93 | 0 | 100% | — |
| Long | Shared, after first 10 s | 100.3–188.9 | 0.94 | 18.10 | 4.9% | 28 |
| Long | Shared, last 5 s | — | 0.05 | 18.99 | 0.3% | — |

Selected one-second bins from the fast trace are shown below. The test prints every bin. Queue
percentiles use 10 ms samples of the bottleneck's workload. A single second can include the
release of payload buffered behind a retransmission, as in the 1–2 s bin.

| Virtual second | Queue p50 ms | Queue p95 ms | uTP Mb/s | TCP-like Mb/s | uTP share |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0–1 | 89.3 | 199.2 | 9.42 | 0.00 | 100.0% |
| 1–2 | 88.0 | 88.4 | 23.42 | 0.00 | 100.0% |
| 10–11 | 94.5 | 95.0 | 18.92 | 0.00 | 100.0% |
| 20–21 | 97.6 | 98.1 | 18.92 | 0.00 | 100.0% |
| 24–25 | 98.3 | 98.6 | 18.93 | 0.00 | 100.0% |
| 25–26 | 138.0 | 199.7 | 15.96 | 2.98 | 84.3% |
| 26–27 | 196.5 | 199.3 | 11.39 | 7.59 | 60.0% |
| 35–36 | 174.8 | 175.8 | 8.12 | 10.88 | 42.7% |
| 45–46 | 158.8 | 159.6 | 6.09 | 12.92 | 32.0% |
| 50–51 | 153.6 | 154.3 | 4.45 | 14.56 | 23.4% |
| 51–52 | 152.7 | 153.4 | 4.13 | 14.90 | 21.7% |
| 52–53 | 151.9 | 152.5 | 3.81 | 15.21 | 20.0% |
| 60–61 | 146.8 | 147.5 | 1.43 | 17.61 | 7.5% |
| 64–65 | 144.9 | 145.5 | 0.31 | 18.74 | 1.6% |

## Loss and RTT matrix

The fast run samples 20 virtual seconds after a 5 s warm-up. The ignored run samples 120 s
after the same warm-up with a second seed. Congestion windows are sampled every 20 ms and
reported in MSS. The longest 1 MSS run is the duration represented by consecutive samples at
the minimum. Counters cover the measurement interval, so an erasure and its retry can land on
opposite sides of an interval boundary. All 24 transfers drained and closed successfully.

The loss-free floor is 17 Mb/s, about 90% of the modeled payload ceiling of 18.93 Mb/s. With
1%, 3%, and 5% loss the floors are 8, 5, and 3 MSS per base RTT, respectively. The floors
scale with RTT and follow the approximate inverse-square-root scaling of an AIMD window under
independent loss. They leave room for timeouts and head-of-line blocking while catching a
transfer limited to roughly one segment per RTT. The median congestion window must reach
2 MSS, the longest sampled 1 MSS streak may run for up to 3 s, and the peak is capped at the
smaller of the send buffer and 1.25 times the bottleneck's bandwidth-delay product including
the full FIFO. Loss-free steady intervals require zero drops and zero retries.

### Fast run (seed `0x4a2b5729`)

| DATA loss | RTT ms | uTP Mb/s | Random/tail drops | DATA retries | cwnd min/p50/max MSS | Longest 1 MSS s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 50 | 18.927 | 0/0 | 0 | 279.4/289.3/293.4 | 0.00 |
| 0% | 150 | 18.927 | 0/0 | 0 | 423.4/454.0/470.6 | 0.00 |
| 0% | 300 | 18.927 | 0/0 | 0 | 810.9/818.8/829.4 | 0.00 |
| 1% | 50 | 4.055 | 88/0 | 88 | 1.0/20.6/67.5 | 0.04 |
| 1% | 150 | 1.380 | 29/0 | 29 | 8.5/20.9/43.0 | 0.00 |
| 1% | 300 | 0.754 | 14/0 | 14 | 9.5/23.3/42.4 | 0.00 |
| 3% | 50 | 3.125 | 204/0 | 205 | 1.0/16.1/64.8 | 0.06 |
| 3% | 150 | 0.747 | 75/0 | 74 | 1.0/14.2/64.8 | 0.14 |
| 3% | 300 | 0.426 | 27/0 | 30 | 6.5/13.8/25.1 | 0.00 |
| 5% | 50 | 1.338 | 181/0 | 174 | 1.0/4.8/64.0 | 0.06 |
| 5% | 150 | 0.863 | 122/0 | 117 | 1.0/13.5/64.2 | 1.14 |
| 5% | 300 | 0.513 | 64/0 | 62 | 1.0/11.6/63.8 | 1.30 |

### Long run (seed `0x873c32b5`)

| DATA loss | RTT ms | uTP Mb/s | Random/tail drops | DATA retries | cwnd min/p50/max MSS | Longest 1 MSS s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 50 | 18.927 | 0/0 | 0 | 279.4/296.0/296.0 | 0.00 |
| 0% | 150 | 18.927 | 0/0 | 0 | 423.4/490.6/493.0 | 0.00 |
| 0% | 300 | 18.927 | 0/0 | 0 | 790.1/795.3/829.4 | 0.00 |
| 1% | 50 | 4.170 | 534/0 | 535 | 1.0/21.5/66.4 | 0.06 |
| 1% | 150 | 1.466 | 187/0 | 189 | 1.0/22.2/64.6 | 0.16 |
| 1% | 300 | 0.779 | 104/0 | 104 | 1.0/23.8/64.6 | 0.30 |
| 3% | 50 | 2.544 | 1043/0 | 1048 | 1.0/12.9/64.3 | 1.06 |
| 3% | 150 | 1.068 | 452/0 | 456 | 1.0/14.5/64.3 | 1.14 |
| 3% | 300 | 0.558 | 230/0 | 230 | 1.0/14.6/64.1 | 1.30 |
| 5% | 50 | 1.630 | 1062/0 | 1069 | 1.0/6.6/64.6 | 1.06 |
| 5% | 150 | 0.911 | 617/0 | 619 | 1.0/11.8/64.6 | 1.14 |
| 5% | 300 | 0.536 | 350/0 | 353 | 1.0/12.4/63.9 | 0.30 |

## Timestamp, sequence, and clock edges

| Case | Delivered bytes | Virtual completion s | DATA retries | Delay / wrap checks |
| --- | ---: | ---: | ---: | --- |
| 32-bit wire timestamp and delay wrap | 2457600 | 1.354 | 63 | 1 timestamp wrap, peak estimate 199.5 ms |
| 16-bit DATA sequence wrap | 614400 | 2.812 | 25 | 1 sequence wrap, packet 65535 retried, final estimate 0.5 ms |
| 120 s LEDBAT history rollover | 6000 | 1682.435 | 0 | 80.5 / 100.5 / 20.0 / 0.0 ms at 119/121/1561/1681 s |
| Forward jump of caller Instant by 2 s | 2457600 | 1.876 | 1 | Live RTO, final estimate 1.0 ms |

The timestamp-offset run crosses both a DATA timestamp wrap and an echoed delay wrap.
Completion time, retry count, and the sampled goodput, window, and delay match a non-wrapping
control exactly.
The 63 retries in both runs come from FIFO overflow during slow start. The sequence case
erases packet 65535 while successors cross the seam, then verifies its retry and the ordered stream.

The history case keeps one connection open and steps the one-way propagation delay on a drained
link. One low baseline survives the 120 s bucket boundary, expires after 13 buckets, then the next
bucket's minimum expires in turn. Probes sent at 119, 121, 1561, and 1681 s check the reported delay
against the expected baseline at each step. In the jump case only the sender's monotonic clock
jumps, while the wire clocks and link stay on virtual time. The jump crosses a live RTO with DATA
outstanding. The sender retransmits, the stream closes, and the delay estimate returns to 1.0 ms.

Potential follow-up coverage includes kernel TCP, burst loss, and ACK loss.

## Delayed ACKs

The delayed-ACK property runs the same finite stream and seeded link with the
default 5 ms timeout at thresholds of two and four packets, and with the
timeout disabled. It checks every byte and
both FIN exchanges after 1% forward DATA loss and reordering induced by
delaying 1–3% of surviving DATA packets. At base RTTs of 50–100 ms, it compares
goodput and mean congestion window through 90% delivery with tolerances of
20% and 30%, respectively.

```sh
cargo test -j 4 -p nt-utp --lib delayed_ack_preserves
cargo bench -j 4 -p nt-bench --bench utp_delayed_ack
```

The benchmark runs a perfect in-order link and counts ACK datagrams outside
the handshake. The expected counts for 4,096 DATA packets are 4,096 with
delayed ACKs disabled and 2,048 with the default timeout.
