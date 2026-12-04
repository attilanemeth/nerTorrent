//! DNS for restricted sessions. The OS resolver can send traffic on unrelated interfaces.
//! Read numeric upstreams from resolver configuration, then open the DNS sockets ourselves.

use std::{
    io::{self, Read},
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

use super::Binding;

const MAX_FILE_BYTES: u64 = 256 * 1024;
const MAX_SERVERS: usize = 3;
const MAX_ADDRESSES: usize = 32;
const MAX_ANSWERS: usize = 64;
const QUERY_TIMEOUT: Duration = Duration::from_secs(2);
const HEADER: usize = 12;
const A: u16 = 1;
const AAAA: u16 = 28;
const CNAME: u16 = 5;
const INTERNET: u16 = 1;

impl Binding {
    /// Return a supported IP literal directly, or resolve a hostname using local hosts
    /// data or DNS sockets pinned to this device.
    /// Loopback DNS stubs are skipped because they can forward outside the selected network.
    pub async fn lookup(&self, host: &str) -> io::Result<Vec<IpAddr>> {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return if self.supports(ip) {
                Ok(vec![ip])
            } else {
                Err(dns_error())
            };
        }
        let name = host.trim_end_matches('.');
        let wire_name = encode_name(name).ok_or_else(dns_error)?;
        let name = name.to_ascii_lowercase();
        let families = [false, true].map(|v6| self.local_addr(v6, 0).is_some());
        let interface = self.name.clone();
        let (hosts, servers) =
            tokio::task::spawn_blocking(move || (hosts(&name), servers(&interface, families)))
                .await
                .map_err(io::Error::other)?;
        let local: Vec<_> = hosts.into_iter().filter(|ip| self.supports(*ip)).collect();
        if !local.is_empty() {
            return Ok(local);
        }

        for server in servers {
            let resolve = async |kind| {
                timeout(QUERY_TIMEOUT, self.query(server, &wire_name, kind))
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .unwrap_or_default()
            };
            let (mut ipv4, ipv6) = tokio::join!(
                async {
                    if families[0] {
                        resolve(A).await
                    } else {
                        Vec::new()
                    }
                },
                async {
                    if families[1] {
                        resolve(AAAA).await
                    } else {
                        Vec::new()
                    }
                },
            );
            ipv4.extend(ipv6);
            ipv4.retain(|ip| self.supports(*ip));
            ipv4.truncate(MAX_ADDRESSES);
            if !ipv4.is_empty() {
                return Ok(ipv4);
            }
        }
        Err(dns_error())
    }

    async fn query(&self, server: SocketAddr, name: &[u8], kind: u16) -> io::Result<Vec<IpAddr>> {
        let id = rand::random::<u16>();
        let mut query = Vec::with_capacity(HEADER + name.len() + 4);
        for field in [id, 0x0100, 1, 0, 0, 0] {
            query.extend(field.to_be_bytes());
        }
        query.extend(name);
        query.extend(kind.to_be_bytes());
        query.extend(INTERNET.to_be_bytes());
        let v6 = server.is_ipv6();
        let socket = self.udp_with(v6, |socket| self.pin_by_index(socket, v6))?;
        socket.connect(server).await?;
        socket.send(&query).await?;
        let mut packet = vec![0; 512];
        let count = socket.recv(&mut packet).await?;
        packet.truncate(count);
        if matches!(response_header(&packet, id), Some(flags) if flags & 0x0200 != 0) {
            let mut socket = self.connect_by_index(server).await?;
            let length = u16::try_from(query.len()).map_err(io::Error::other)?;
            socket.write_u16(length).await?;
            socket.write_all(&query).await?;
            packet.resize(usize::from(socket.read_u16().await?), 0);
            socket.read_exact(&mut packet).await?;
        }
        parse_dns_answer(&packet, id, name, kind).ok_or_else(dns_error)
    }
}

fn read_local_file(path: impl AsRef<std::path::Path>) -> String {
    let mut contents = String::new();
    if let Ok(file) = std::fs::File::open(path)
        && file
            .take(MAX_FILE_BYTES)
            .read_to_string(&mut contents)
            .is_ok()
    {
        return contents;
    }
    String::new()
}

fn words(line: &str) -> impl Iterator<Item = &str> {
    line.split('#')
        .next()
        .unwrap_or_default()
        .split_whitespace()
}

fn hosts(name: &str) -> Vec<IpAddr> {
    if name == "localhost" {
        return vec![
            std::net::Ipv4Addr::LOCALHOST.into(),
            std::net::Ipv6Addr::LOCALHOST.into(),
        ];
    }
    let contents = read_local_file("/etc/hosts");
    contents
        .lines()
        .filter_map(|line| {
            let mut entries = words(line);
            let ip = entries.next()?.parse().ok()?;
            entries
                .any(|alias| alias.eq_ignore_ascii_case(name))
                .then_some(ip)
        })
        .take(MAX_ADDRESSES)
        .collect()
}

fn servers(interface: &str, families: [bool; 2]) -> Vec<SocketAddr> {
    #[cfg(target_os = "macos")]
    let scoped = macos_servers(interface);
    #[cfg(not(target_os = "macos"))]
    let scoped: Vec<String> = {
        let _ = interface;
        Vec::new()
    };
    let configured = scoped.iter().map(String::as_str);
    let (resolver_config, upstream_config) = (
        read_local_file("/etc/resolv.conf"),
        read_local_file("/run/systemd/resolve/resolv.conf"),
    );
    let configured = configured.chain(
        [resolver_config.as_str(), upstream_config.as_str()]
            .into_iter()
            .flat_map(str::lines)
            .filter_map(|line| {
                let mut fields = words(line);
                (fields.next()? == "nameserver")
                    .then(|| fields.next())
                    .flatten()
            }),
    );
    let mut servers = Vec::new();
    for ip in configured.filter_map(|value| value.parse::<IpAddr>().ok()) {
        if ip.is_loopback()
            || ip.is_unspecified()
            || ip.is_multicast()
            || ip != ip.to_canonical()
            || !families[usize::from(ip.is_ipv6())]
            || matches!(ip, IpAddr::V6(v6) if v6.is_unicast_link_local())
        {
            continue;
        }
        let server = SocketAddr::new(ip, 53);
        if !servers.contains(&server) {
            servers.push(server);
            if servers.len() == MAX_SERVERS {
                break;
            }
        }
    }
    servers
}

#[cfg(target_os = "macos")]
fn macos_servers(interface: &str) -> Vec<String> {
    use serde::Deserialize;
    use system_configuration::{
        core_foundation::propertylist::{create_data, kCFPropertyListBinaryFormat_v1_0},
        dynamic_store::SCDynamicStoreBuilder,
    };

    #[derive(Default, Deserialize)]
    #[serde(default, rename_all = "PascalCase")]
    struct Properties {
        interface_name: String,
        server_addresses: Vec<String>,
    }

    let mut servers = Vec::new();
    let Some(store) = SCDynamicStoreBuilder::new("nertorrent DNS").build() else {
        return servers;
    };
    let Some(keys) = store.get_keys("State:/Network/Service/[^/]+/DNS") else {
        return servers;
    };
    let properties = |key: &str| -> Option<Properties> {
        let value = store.get(key)?;
        let data = create_data(value.as_CFTypeRef(), kCFPropertyListBinaryFormat_v1_0).ok()?;
        plist::from_bytes(data.bytes()).ok()
    };
    for key in keys.iter() {
        let key = key.to_string();
        let Some(dns) = properties(&key) else {
            continue;
        };
        let Some(service) = key.strip_suffix("/DNS") else {
            continue;
        };
        if dns.interface_name == interface
            || ["IPv4", "IPv6"].into_iter().any(|family| {
                properties(&format!("{service}/{family}"))
                    .is_some_and(|p| p.interface_name == interface)
            })
        {
            servers.extend(dns.server_addresses.into_iter().take(32 - servers.len()));
            if servers.len() == 32 {
                break;
            }
        }
    }
    servers
}

fn dns_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        "bound DNS lookup returned no address",
    )
}

fn encode_name(host: &str) -> Option<Vec<u8>> {
    if host.len() > 253 {
        return None;
    }
    let mut wire = Vec::with_capacity(host.len() + 2);
    for label in host.split('.') {
        if label.is_empty() || label.len() > 63 || !label.is_ascii() {
            return None;
        }
        wire.push(u8::try_from(label.len()).ok()?);
        wire.extend(label.bytes().map(|byte| byte.to_ascii_lowercase()));
    }
    wire.push(0);
    Some(wire)
}

fn u16_at(packet: &[u8], offset: usize) -> Option<u16> {
    Some(u16::from_be_bytes(
        packet.get(offset..offset + 2)?.try_into().ok()?,
    ))
}

fn response_header(packet: &[u8], id: u16) -> Option<u16> {
    let flags = u16_at(packet, 2)?;
    (u16_at(packet, 0)? == id && flags & 0xf80f == 0x8000 && u16_at(packet, 4)? == 1)
        .then_some(flags)
}

// RFC 1035 section 4.1.4. A pointer may only refer to an earlier offset. Bound expanded
// names and pointer traversal independently of the size and shape of the input packet.
fn read_name(packet: &[u8], offset: &mut usize) -> Option<Vec<u8>> {
    let mut wire = Vec::new();
    let mut at = *offset;
    let mut end = None;
    let mut ceiling = at;
    for _ in 0..128 {
        let tag = *packet.get(at)?;
        match tag {
            0 => {
                *offset = end.unwrap_or(at + 1);
                wire.push(0);
                return Some(wire);
            }
            len @ 1..=63 => {
                let next = at + 1 + usize::from(len);
                if wire.len() + usize::from(len) + 2 > 255 {
                    return None;
                }
                wire.push(len);
                wire.extend(packet.get(at + 1..next)?.iter().map(u8::to_ascii_lowercase));
                at = next;
            }
            192..=255 => {
                let target = usize::from(u16_at(packet, at)? & 0x3fff);
                if !(HEADER..ceiling.min(at)).contains(&target) {
                    return None;
                }
                end.get_or_insert(at + 2);
                at = target;
                ceiling = target;
            }
            _ => return None,
        }
    }
    None
}

enum Answer {
    Address(IpAddr),
    Alias(Vec<u8>),
}

/// Parses answers for one question, accepting address records for the question or its CNAME
/// chain. The expected name is lower-case DNS wire format including the final root label.
#[doc(hidden)]
pub fn parse_dns_answer(packet: &[u8], id: u16, name: &[u8], kind: u16) -> Option<Vec<IpAddr>> {
    if response_header(packet, id)? & 0x0200 != 0 {
        return None;
    }
    let count = usize::from(u16_at(packet, 6)?);
    let mut offset = HEADER;
    if count > MAX_ANSWERS
        || read_name(packet, &mut offset)? != name
        || u16_at(packet, offset)? != kind
        || u16_at(packet, offset + 2)? != INTERNET
    {
        return None;
    }
    offset += 4;
    let mut answers = Vec::with_capacity(count);
    for _ in 0..count {
        let owner = read_name(packet, &mut offset)?;
        let record_type = u16_at(packet, offset)?;
        let class = u16_at(packet, offset + 2)?;
        let len = usize::from(u16_at(packet, offset + 8)?);
        let mut data = offset + 10;
        offset = data + len;
        let payload = packet.get(data..offset)?;
        if class != INTERNET {
            continue;
        }
        let answer = match (kind, record_type, payload) {
            (A, A, &[a, b, c, d]) => Answer::Address(IpAddr::from([a, b, c, d])),
            (AAAA, AAAA, payload) if len == 16 => {
                let octets: [u8; 16] = payload.try_into().ok()?;
                Answer::Address(IpAddr::from(octets))
            }
            (_, CNAME, _) => {
                let alias = read_name(packet, &mut data)?;
                if data != offset {
                    return None;
                }
                Answer::Alias(alias)
            }
            _ => continue,
        };
        answers.push((owner, answer));
    }
    let mut current = name;
    for _ in 0..=answers.len() {
        let mut alias = None;
        let mut ips = Vec::new();
        for (owner, answer) in &answers {
            if owner != current {
                continue;
            }
            match answer {
                Answer::Address(ip) => ips.push(*ip),
                Answer::Alias(target) => alias = Some(target.as_slice()),
            }
        }
        if !ips.is_empty() {
            return Some(ips);
        }
        current = alias?;
    }
    None
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Poll, Waker};

    use super::*;

    #[test]
    fn ip_literal_lookup_uses_only_the_binding() {
        let binding = Binding {
            name: "test-binding".into(),
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            index: std::num::NonZeroU32::MIN,
            addresses: vec![SocketAddr::from(([10, 0, 0, 2], 0))],
        };
        // Poll without a Tokio runtime so the test cannot start hosts or DNS I/O.
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(result) = std::pin::pin!(binding.lookup("10.0.0.1")).poll(&mut cx) else {
            panic!("literal lookup should complete immediately");
        };
        assert_eq!(result.unwrap(), [IpAddr::from([10, 0, 0, 1])]);
        for unsupported in ["2001:db8::1", "::ffff:10.0.0.1"] {
            let Poll::Ready(result) = std::pin::pin!(binding.lookup(unsupported)).poll(&mut cx)
            else {
                panic!("unsupported literals should be rejected immediately");
            };
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::NotFound);
        }
    }

    #[test]
    fn answer_checks_id_question_and_owner() {
        let q = encode_name("tracker.example").unwrap();
        let mut reply = vec![0x12, 0x34, 0x81, 0x80, 0, 1, 0, 1, 0, 0, 0, 0];
        reply.extend(&q);
        reply.extend([0, 1, 0, 1]);
        reply.extend([0xc0, 12, 0, 1, 0, 1, 0, 0, 0, 60, 0, 4, 192, 0, 2, 5]);
        assert_eq!(
            parse_dns_answer(&reply, 0x1234, &q, A),
            Some(vec![IpAddr::from([192, 0, 2, 5])])
        );
        assert_eq!(parse_dns_answer(&reply, 0x1235, &q, A), None);
        let record = HEADER + q.len() + 4;
        reply[record + 1] = u8::try_from(record).unwrap();
        assert_eq!(parse_dns_answer(&reply, 0x1234, &q, A), None);
    }
}
