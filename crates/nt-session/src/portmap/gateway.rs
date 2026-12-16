//! Default IPv4 gateway discovery without `unsafe` or extra dependencies.
//!
//! Linux reads `/proc/net/route`; macOS and the BSDs run `route -n get default`; Windows runs
//! `route print -4`. If everything fails we guess `.1` of a private /24 around our own address.
//! The parsers are pure functions so they are tested on every platform.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::{Command, Stdio};

/// Finds the default gateway. Blocking (reads a file or runs a short-lived command): call it
/// from `spawn_blocking`.
pub(super) fn default_gateway_blocking() -> Option<Ipv4Addr> {
    if cfg!(target_os = "linux")
        && let Ok(text) = std::fs::read_to_string("/proc/net/route")
        && let Some(gw) = parse_proc_net_route(&text)
    {
        return Some(gw);
    }
    if cfg!(windows) {
        run("route", &["print", "-4", "0.0.0.0"]).and_then(|t| parse_windows_route_print(&t))
    } else if cfg!(unix) {
        run("route", &["-n", "get", "default"]).and_then(|t| parse_bsd_route_get(&t))
    } else {
        None
    }
}

fn run(program: &str, args: &[&str]) -> Option<String> {
    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        // A GUI app (the desktop client) has no console, so Windows would open a new console
        // window for the console program `route.exe` and it would flash on screen.
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
    }
    let out = command.output().ok()?;
    if !out.status.success() {
        return None;
    }
    // Output is ASCII on every supported platform; lossy conversion keeps this infallible.
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Linux: `Iface Destination Gateway Flags RefCnt Use Metric ...` with little-endian hex
/// addresses. The lowest-metric default route wins.
pub(super) fn parse_proc_net_route(text: &str) -> Option<Ipv4Addr> {
    const RTF_UP: u32 = 1;
    const RTF_GATEWAY: u32 = 2;
    text.lines()
        .skip(1)
        .filter_map(|line| {
            let mut f = line.split_whitespace();
            let _iface = f.next()?;
            let dest = u32::from_str_radix(f.next()?, 16).ok()?;
            let gw = u32::from_str_radix(f.next()?, 16).ok()?;
            let flags = u32::from_str_radix(f.next()?, 16).ok()?;
            let metric: u32 = f.nth(2)?.parse().ok()?;
            (dest == 0 && gw != 0 && flags & RTF_UP != 0 && flags & RTF_GATEWAY != 0)
                .then(|| (metric, Ipv4Addr::from(gw.swap_bytes())))
        })
        .min_by_key(|(metric, _)| *metric)
        .map(|(_, gw)| gw)
}

/// macOS / BSD: a line `gateway: 192.168.1.1` (IPv6 gateways are ignored).
pub(super) fn parse_bsd_route_get(text: &str) -> Option<Ipv4Addr> {
    text.lines().find_map(|line| {
        let rest = line.trim().strip_prefix("gateway:")?;
        rest.trim().parse().ok()
    })
}

/// Windows: rows `0.0.0.0  0.0.0.0  <gateway>  <interface>  <metric>`; lowest metric wins.
pub(super) fn parse_windows_route_print(text: &str) -> Option<Ipv4Addr> {
    text.lines()
        .filter_map(|line| {
            let f: Vec<&str> = line.split_whitespace().collect();
            let [dest, mask, gw, _iface, metric, ..] = f.as_slice() else {
                return None;
            };
            if *dest != "0.0.0.0" || *mask != "0.0.0.0" {
                return None;
            }
            let gw: Ipv4Addr = gw.parse().ok()?;
            let metric: u32 = metric.parse().ok()?;
            (!gw.is_unspecified()).then_some((metric, gw))
        })
        .min_by_key(|(metric, _)| *metric)
        .map(|(_, gw)| gw)
}

/// Last resort: `.1` of the /24 of a private local address.
pub(super) fn guess_gateway(local: Ipv4Addr) -> Option<Ipv4Addr> {
    if !local.is_private() {
        return None;
    }
    let [a, b, c, _] = local.octets();
    Some(Ipv4Addr::new(a, b, c, 1))
}

/// The local address the OS would use to reach `gateway` (a connected UDP socket sends nothing).
pub(super) async fn local_addr_towards(gateway: SocketAddr) -> Option<IpAddr> {
    let sock = tokio::net::UdpSocket::bind(("0.0.0.0", 0)).await.ok()?;
    sock.connect(gateway).await.ok()?;
    Some(sock.local_addr().ok()?.ip())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_route_table() {
        let t = "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n\
                 eth0\t00000000\t0101A8C0\t0003\t0\t0\t100\t00000000\t0\t0\t0\n\
                 eth0\t0001A8C0\t00000000\t0001\t0\t0\t100\t00FFFFFF\t0\t0\t0\n\
                 wlan0\t00000000\t0100000A\t0003\t0\t0\t600\t00000000\t0\t0\t0\n";
        assert_eq!(parse_proc_net_route(t), Some(Ipv4Addr::new(192, 168, 1, 1)));
        assert_eq!(parse_proc_net_route("Iface\n"), None);
        assert_eq!(parse_proc_net_route("garbage\nmore garbage"), None);
    }

    #[test]
    fn bsd_route_get() {
        let t = "   route to: default\ndestination: default\n       mask: default\n    gateway: 192.168.178.1\n  interface: en0\n";
        assert_eq!(
            parse_bsd_route_get(t),
            Some(Ipv4Addr::new(192, 168, 178, 1))
        );
        assert_eq!(parse_bsd_route_get("    gateway: fe80::1%en0\n"), None);
        assert_eq!(parse_bsd_route_get(""), None);
    }

    #[test]
    fn windows_route_print() {
        let t = "IPv4 Route Table\n  Network Destination        Netmask          Gateway       Interface  Metric\n          0.0.0.0          0.0.0.0      10.0.0.1     10.0.0.50     50\n          0.0.0.0          0.0.0.0      10.9.9.1     10.9.9.5      25\n        127.0.0.0        255.0.0.0         On-link         127.0.0.1    331\n";
        assert_eq!(
            parse_windows_route_print(t),
            Some(Ipv4Addr::new(10, 9, 9, 1))
        );
        assert_eq!(parse_windows_route_print("nothing"), None);
    }

    #[test]
    fn guess() {
        assert_eq!(
            guess_gateway(Ipv4Addr::new(192, 168, 7, 33)),
            Some(Ipv4Addr::new(192, 168, 7, 1))
        );
        assert_eq!(guess_gateway(Ipv4Addr::new(8, 8, 8, 8)), None);
    }
}
