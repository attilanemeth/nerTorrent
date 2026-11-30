//! Resource budgets for remote tracker replies.

/// Decoder limits shared by the standalone and mux-backed tracker clients.
#[derive(Clone, Copy, Debug)]
pub struct ResponseLimits {
    /// Maximum HTTP body bytes. Default: 1 MiB.
    pub http_body_bytes: usize,
    /// Maximum raw UDP reply bytes. Default: 8192.
    pub udp_reply_bytes: usize,
    /// Maximum raw entries in an announce, across both address families. Default: 2048.
    pub peers: usize,
    /// Maximum raw entries in an HTTP scrape result. Default: 256.
    pub http_scrape_entries: usize,
}

impl ResponseLimits {
    pub(crate) const DEFAULT: Self = Self {
        http_body_bytes: 1024 * 1024,
        udp_reply_bytes: 8192,
        peers: 2048,
        http_scrape_entries: 256,
    };

    pub(crate) fn udp_reply_bytes(self) -> usize {
        self.udp_reply_bytes.min(usize::from(u16::MAX))
    }
}

impl Default for ResponseLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TrackerError,
        http::{
            parse_announce_response_with_limits, parse_compact_v4, parse_compact_v6,
            parse_scrape_response_with_limits,
        },
        udp::{MAX_SCRAPE_HASHES, decode_response_with_limits},
    };

    #[test]
    fn http_codec_body_size_limit_is_inclusive() {
        let limits = ResponseLimits {
            http_body_bytes: 8,
            ..ResponseLimits::default()
        };
        for len in [7, 8, 9] {
            let mut announce = format!("d1:x{}:", len - 7).into_bytes();
            announce.extend(std::iter::repeat_n(b'x', len - 7));
            announce.push(b'e');
            assert_eq!(announce.len(), len);
            let result = parse_announce_response_with_limits(&announce, limits);
            if len <= 8 {
                assert!(result.is_ok());
            } else {
                assert_eq!(result, Err(TrackerError::ResponseTooLarge));
            }
        }
    }

    #[test]
    fn http_decode_stops_at_the_node_budget_for_both_responses() {
        let limits = ResponseLimits {
            peers: 2,
            http_scrape_entries: 3,
            ..ResponseLimits::default()
        };
        for (prefix, metadata_nodes, budget, scrape) in [
            (&b"d1:xl"[..], 3, 64 + 9 * limits.peers, false),
            (
                &b"d5:filesde1:xl"[..],
                5,
                64 + 10 * limits.http_scrape_entries,
                true,
            ),
        ] {
            let parse = |body: &[u8]| {
                if scrape {
                    parse_scrape_response_with_limits(body, limits).map(|_| ())
                } else {
                    parse_announce_response_with_limits(body, limits).map(|_| ())
                }
            };
            for nodes in [budget - 1, budget, budget + 1] {
                let mut body = prefix.to_vec();
                for _ in metadata_nodes..nodes {
                    body.extend_from_slice(b"3:dle"); // Framing bytes inside strings are skipped.
                }
                body.extend_from_slice(b"ee");
                assert_eq!(
                    parse(&body),
                    if nodes <= budget {
                        Ok(())
                    } else {
                        Err(TrackerError::ResponseTooLarge)
                    },
                );
                if nodes == budget {
                    body.truncate(body.len() - 2);
                    assert!(matches!(
                        parse(&body),
                        Err(TrackerError::InvalidResponse(_))
                    ));
                    body.push(b'i'); // Budget runs out before inspecting this unfinished node.
                    assert_eq!(parse(&body), Err(TrackerError::ResponseTooLarge));
                }
            }
        }
    }

    #[test]
    fn http_compact_and_dictionary_peers_share_the_entry_budget() {
        let limits = ResponseLimits {
            peers: 3,
            ..ResponseLimits::default()
        };
        for v4_entries in [1, 2, 3] {
            for compact in [true, false] {
                let mut body = b"d5:peers".to_vec();
                if compact {
                    body.extend_from_slice(format!("{}:", v4_entries * 6).as_bytes());
                    body.extend([1; 6].repeat(v4_entries));
                } else {
                    body.push(b'l');
                    body.extend(b"d2:ip7:1.1.1.14:porti1ee".repeat(v4_entries));
                    body.push(b'e');
                }
                body.extend_from_slice(b"6:peers618:");
                body.extend_from_slice(&[1; 18]);
                body.push(b'e');
                let result = parse_announce_response_with_limits(&body, limits);
                if v4_entries < limits.peers {
                    assert_eq!(result.unwrap().peers.len(), v4_entries + 1);
                } else {
                    assert_eq!(result, Err(TrackerError::ResponseTooLarge));
                }
            }
        }
    }

    #[test]
    fn compact_helpers_return_a_bounded_prefix() {
        let cap = ResponseLimits::default().peers;
        for count in [cap - 1, cap, cap + 1] {
            assert_eq!(parse_compact_v4(&vec![0; 6 * count]).len(), count.min(cap));
            assert_eq!(parse_compact_v6(&vec![0; 18 * count]).len(), count.min(cap));
        }
    }

    #[test]
    fn http_scrape_counts_even_entries_with_invalid_keys() {
        let limits = ResponseLimits {
            http_scrape_entries: 2,
            ..ResponseLimits::default()
        };
        for count in [1, 2, 3] {
            let mut body = b"d5:filesd".to_vec();
            for key in b'a'..(b'a' + count) {
                body.extend([b'1', b':', key, b'd', b'e']);
            }
            body.extend(b"ee");
            let result = parse_scrape_response_with_limits(&body, limits);
            if count <= 2 {
                assert!(result.unwrap().is_empty());
            } else {
                assert_eq!(result, Err(TrackerError::ResponseTooLarge));
            }
        }
    }

    #[test]
    fn udp_reply_byte_peer_and_scrape_limits() {
        let limits = ResponseLimits {
            udp_reply_bytes: 32,
            peers: 2,
            ..ResponseLimits::default()
        };
        for len in [31, 32, 33] {
            let mut error = vec![0; len];
            error[3] = 3;
            assert_eq!(
                decode_response_with_limits(&error, false, limits).is_ok(),
                len <= 32
            );
        }
        let limits = ResponseLimits {
            udp_reply_bytes: 8192,
            ..limits
        };
        for (ipv6, width) in [(false, 6), (true, 18)] {
            for n in [1, 2, 3] {
                let mut announce = vec![0; 20 + width * n];
                announce[3] = 1;
                assert_eq!(
                    decode_response_with_limits(&announce, ipv6, limits).is_ok(),
                    n <= 2
                );
            }
        }
        for n in [
            MAX_SCRAPE_HASHES - 1,
            MAX_SCRAPE_HASHES,
            MAX_SCRAPE_HASHES + 1,
        ] {
            let mut scrape = vec![0; 8 + 12 * n];
            scrape[3] = 2;
            assert_eq!(
                decode_response_with_limits(&scrape, false, limits).is_ok(),
                n <= MAX_SCRAPE_HASHES
            );
        }
    }
}
