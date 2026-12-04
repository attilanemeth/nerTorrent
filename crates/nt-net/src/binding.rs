//! Resolve a network restriction and bind sockets to the selected source.

use std::{
    io,
    net::{IpAddr, SocketAddr},
};

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::{TcpListener, TcpSocket, TcpStream, UdpSocket};

pub mod dns;
#[cfg(any(target_os = "linux", all(test, target_os = "macos")))]
mod linux;

/// Selects normal OS routing or restricts traffic to an interface or local address.
///
/// Restricted modes require OS-level device pinning. Use
/// [`Self::is_supported`] to check platform support independently of device availability.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NetworkInterface {
    /// Use normal operating-system routing.
    #[default]
    Any,
    /// Use the interface with this OS name, for example `utun4` or `wg0`.
    Interface(String),
    /// Use this local IP and pin sockets to the device that owns it.
    Address(IpAddr),
}

impl NetworkInterface {
    /// Whether this build supports strict interface and address binding (Linux and macOS).
    /// Normal routing via [`Self::Any`] is available on every platform.
    #[must_use]
    pub const fn is_supported() -> bool {
        cfg!(any(target_os = "linux", target_os = "macos"))
    }

    /// Checks that the selected mode is supported by this build.
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::Unsupported`] for a restricted mode without device pinning.
    pub fn validate(&self) -> io::Result<()> {
        if !Self::is_supported() && *self != Self::Any {
            return Err(unsupported());
        }
        Ok(())
    }

    /// Checks the IP literal in a new specific-address selection before saving it.
    /// This check does not require the address to be assigned to an interface right now.
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::InvalidInput`] for an unspecified, link-local, IPv4-mapped IPv6,
    /// multicast, or broadcast address.
    pub fn validate_address(&self) -> io::Result<()> {
        if let Self::Address(ip) = *self
            && (!usable_source(ip) || matches!(ip, IpAddr::V4(v4) if v4.is_link_local()))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Choose a local unicast IP address. Unspecified, link-local, IPv4-mapped IPv6, multicast and broadcast addresses cannot be selected.",
            ));
        }
        Ok(())
    }
}

/// An OS network interface and its assigned IPv4 and IPv6 addresses.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct NetworkInterfaceInfo {
    /// Name used for interface binding.
    pub name: String,
    /// Assigned addresses, in sorted order with IPv4 first.
    pub addresses: Vec<IpAddr>,
}

/// Lists local interfaces for the network binding picker, including those without an IP.
/// Returns an empty list on platforms without strict binding support.
///
/// # Errors
/// Returns an error if the operating system cannot enumerate its interfaces.
pub fn network_interfaces() -> io::Result<Vec<NetworkInterfaceInfo>> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::collections::{BTreeMap, BTreeSet};

        let mut interfaces = BTreeMap::<_, BTreeSet<_>>::new();
        for entry in nix::ifaddrs::getifaddrs()? {
            let addresses = interfaces.entry(entry.interface_name).or_default();
            if let Some(address) = entry.address.as_ref().and_then(interface_address) {
                addresses.insert(address.ip());
            }
        }
        Ok(interfaces
            .into_iter()
            .map(|(name, addresses)| NetworkInterfaceInfo {
                name,
                addresses: addresses.into_iter().collect(),
            })
            .collect())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    Ok(Vec::new())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn interface_address(addr: &nix::sys::socket::SockaddrStorage) -> Option<SocketAddr> {
    addr.as_sockaddr_in()
        .map(|v4| SocketAddr::from(*v4))
        .or_else(|| addr.as_sockaddr_in6().map(|v6| SocketAddr::from(*v6)))
}

/// One resolved generation of a network restriction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    name: String,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    index: NonZeroU32,
    addresses: Vec<SocketAddr>,
}

impl Binding {
    /// Resolve an up interface and choose one usable source address for each family.
    /// An address assigned to multiple devices is ambiguous and is refused.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn resolve(selection: &NetworkInterface) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        let check_operstate =
            |name: &str| require_operational(std::path::Path::new("/sys/class/net"), name);
        #[cfg(target_os = "macos")]
        let check_operstate = |_: &str| Ok(());
        Self::resolve_with(selection, check_operstate)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn resolve_with(
        selection: &NetworkInterface,
        check_operstate: impl FnOnce(&str) -> io::Result<()>,
    ) -> io::Result<Self> {
        use nix::ifaddrs::getifaddrs;
        use nix::net::if_::{InterfaceFlags, if_nametoindex};

        let mut name = None;
        let mut addresses = Vec::new();
        for entry in getifaddrs()? {
            if !entry.flags.contains(InterfaceFlags::IFF_UP) {
                continue;
            }
            if let NetworkInterface::Interface(name) = selection
                && entry.interface_name != *name
            {
                continue;
            }
            let Some(addr) = entry.address.as_ref().and_then(interface_address) else {
                continue;
            };
            if !matches_address(selection, addr.ip()) {
                continue;
            }
            if name
                .as_ref()
                .is_some_and(|name| *name != entry.interface_name)
            {
                return Err(unavailable());
            }
            name = Some(entry.interface_name);
            addresses.push(addr);
        }
        addresses.sort_unstable();
        addresses.dedup();
        let name = name.ok_or_else(unavailable)?;
        check_operstate(&name)?;
        let index = NonZeroU32::new(if_nametoindex(name.as_str())?).ok_or_else(unavailable)?;
        Ok(Self {
            name,
            index,
            addresses,
        })
    }

    /// Restricted mode requires OS-level device pinning.
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub fn resolve(_: &NetworkInterface) -> io::Result<Self> {
        Err(unsupported())
    }

    /// The resolved OS interface name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The resolved source for a destination or listener of this family.
    #[must_use]
    pub fn local_addr(&self, v6: bool, port: u16) -> Option<SocketAddr> {
        self.addresses
            .iter()
            .copied()
            .find(|addr| addr.is_ipv6() == v6)
            .map(|mut addr| {
                addr.set_port(port);
                addr
            })
    }

    /// The exact listener address if it belongs to this binding.
    #[must_use]
    pub fn listener_addr(&self, listen: SocketAddr) -> Option<SocketAddr> {
        self.addresses
            .iter()
            .any(|addr| addr.ip() == listen.ip())
            .then_some(listen)
    }

    /// Pins the socket to the OS device. Bind the selected source address separately.
    pub fn pin(&self, socket: &Socket, v6: bool) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            let _ = v6;
            // Bind by name, then verify the name still identifies this generation's device.
            socket.bind_device(Some(self.name.as_bytes()))?;
            if nix::net::if_::if_nametoindex(self.name.as_str())? != self.index.get() {
                return Err(unavailable());
            }
            Ok(())
        }
        #[cfg(target_os = "macos")]
        {
            if v6 {
                socket.bind_device_by_index_v6(Some(self.index))
            } else {
                socket.bind_device_by_index_v4(Some(self.index))
            }
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (socket, v6);
            Err(unsupported())
        }
    }

    /// Open a bound TCP connection.
    pub async fn connect(&self, remote: SocketAddr) -> io::Result<TcpStream> {
        self.tcp_socket(remote, |socket, v6| self.pin(socket, v6))?
            .connect(remote)
            .await
    }

    pub(crate) async fn connect_by_index(&self, remote: SocketAddr) -> io::Result<TcpStream> {
        self.tcp_socket(remote, |socket, v6| self.pin_by_index(socket, v6))?
            .connect(remote)
            .await
    }

    #[cfg(all(test, feature = "http-client", target_os = "macos"))]
    pub(crate) fn test_indexed_tcp_socket(
        &self,
        remote: SocketAddr,
        current_index: impl FnOnce() -> io::Result<u32>,
    ) -> io::Result<TcpSocket> {
        self.tcp_socket(remote, |socket, v6| {
            self.pin_by_index_with(socket, v6, current_index)
        })
    }

    fn tcp_socket(
        &self,
        remote: SocketAddr,
        pin: impl FnOnce(&Socket, bool) -> io::Result<()>,
    ) -> io::Result<TcpSocket> {
        if !self.supports(remote.ip()) {
            return Err(unavailable());
        }
        let local = self
            .local_addr(remote.is_ipv6(), 0)
            .ok_or_else(unavailable)?;
        let socket = Socket::new(
            Domain::for_address(local),
            Type::STREAM,
            Some(Protocol::TCP),
        )?;
        pin(&socket, local.is_ipv6())?;
        socket.bind(&local.into())?;
        socket.set_nonblocking(true)?;
        Ok(TcpSocket::from_std_stream(socket.into()))
    }

    /// Open a bound TCP listener.
    pub fn listen(&self, local: SocketAddr) -> io::Result<TcpListener> {
        let socket = Socket::new(
            Domain::for_address(local),
            Type::STREAM,
            Some(Protocol::TCP),
        )?;
        if local.is_ipv6() {
            socket.set_only_v6(true)?;
        }
        self.pin(&socket, local.is_ipv6())?;
        #[cfg(unix)]
        socket.set_reuse_address(true)?;
        socket.bind(&local.into())?;
        socket.listen(1024)?;
        socket.set_nonblocking(true)?;
        TcpListener::from_std(socket.into())
    }

    /// Open a bound UDP socket for this family.
    pub fn udp(&self, v6: bool) -> io::Result<UdpSocket> {
        self.udp_with(v6, |socket| self.pin(socket, v6))
    }

    fn udp_with(
        &self,
        v6: bool,
        pin: impl FnOnce(&Socket) -> io::Result<()>,
    ) -> io::Result<UdpSocket> {
        let local = self.local_addr(v6, 0).ok_or_else(unavailable)?;
        let socket = Socket::new(Domain::for_address(local), Type::DGRAM, Some(Protocol::UDP))?;
        if v6 {
            socket.set_only_v6(true)?;
        }
        pin(&socket)?;
        socket.bind(&local.into())?;
        socket.set_nonblocking(true)?;
        UdpSocket::from_std(socket.into())
    }

    /// Whether a remote address can be used without leaving the selected network.
    #[must_use]
    pub fn supports(&self, ip: IpAddr) -> bool {
        ip == ip.to_canonical() && self.local_addr(ip.is_ipv6(), 0).is_some()
    }

    fn pin_by_index(&self, socket: &Socket, v6: bool) -> io::Result<()> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            self.pin_by_index_with(socket, v6, || self.current_index())
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (socket, v6);
            Err(unsupported())
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn pin_by_index_with(
        &self,
        socket: &Socket,
        v6: bool,
        current_index: impl FnOnce() -> io::Result<u32>,
    ) -> io::Result<()> {
        let indexed_bind = if v6 {
            socket.bind_device_by_index_v6(Some(self.index))
        } else {
            socket.bind_device_by_index_v4(Some(self.index))
        };
        #[cfg(target_os = "linux")]
        linux::bind_with_fallback(
            indexed_bind,
            self.index,
            || socket.bind_device(Some(self.name.as_bytes())),
            || socket.device(),
            nix::net::if_::if_nametoindex::<[u8]>,
        )?;
        #[cfg(target_os = "macos")]
        indexed_bind?;
        // Confirm that the configured name still identifies this generation.
        if current_index()? != self.index.get() {
            return Err(unavailable());
        }
        Ok(())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn current_index(&self) -> io::Result<u32> {
        Ok(nix::net::if_::if_nametoindex(self.name.as_str())?)
    }
}

#[cfg(any(target_os = "linux", all(test, target_os = "macos")))]
fn require_operational(sys_class_net: &std::path::Path, name: &str) -> io::Result<()> {
    let dir = sys_class_net.join(name);
    let state = std::fs::read_to_string(dir.join("operstate"))?;
    match state.trim() {
        "up" => Ok(()),
        // Tunnels such as WireGuard report "unknown" while working; trust the carrier.
        "unknown" => match std::fs::read_to_string(dir.join("carrier")) {
            Ok(carrier) if carrier.trim() == "1" => Ok(()),
            _ => Err(unavailable()),
        },
        _ => Err(unavailable()),
    }
}

fn usable_source(ip: IpAddr) -> bool {
    !ip.is_unspecified()
        && !ip.is_multicast()
        && ip != std::net::Ipv4Addr::BROADCAST
        && ip == ip.to_canonical()
        && !matches!(ip, IpAddr::V6(v6) if v6.is_unicast_link_local())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn matches_address(selection: &NetworkInterface, ip: IpAddr) -> bool {
    usable_source(ip)
        && match selection {
            NetworkInterface::Any => false,
            NetworkInterface::Interface(_) => true,
            NetworkInterface::Address(wanted) => *wanted == ip,
        }
}

fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!(
            "strict network interface binding is unsupported on {}",
            std::env::consts::OS
        ),
    )
}

fn unavailable() -> io::Error {
    io::Error::new(
        io::ErrorKind::AddrNotAvailable,
        "network interface unavailable",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[cfg(target_os = "macos")]
    #[test]
    fn indexed_pin_checks_the_saved_interface_identity() {
        let binding =
            Binding::resolve(&NetworkInterface::Address(Ipv4Addr::LOCALHOST.into())).unwrap();
        let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
        let saved = binding.index;
        binding
            .pin_by_index_with(&socket, false, || Ok(saved.get()))
            .unwrap();
        assert_eq!(socket.device_index_v4().unwrap(), Some(saved));
        assert_eq!(
            binding
                .pin_by_index_with(&socket, false, || Ok(saved.get().wrapping_add(1)))
                .unwrap_err()
                .kind(),
            io::ErrorKind::AddrNotAvailable,
        );
        assert!(
            binding
                .pin_by_index_with(&socket, false, || {
                    Err(io::Error::from(io::ErrorKind::NotFound))
                })
                .is_err()
        );
        assert_eq!(binding.index, saved);
    }

    #[test]
    fn specific_address_validation_rejects_unusable_sources() {
        for address in [
            "0.0.0.0",
            "::",
            "169.254.1.2",
            "fe80::1",
            "febf::1",
            "::ffff:192.0.2.1",
            "224.0.0.1",
            "ff02::1",
            "255.255.255.255",
        ] {
            let binding = NetworkInterface::Address(address.parse().unwrap());
            assert_eq!(
                binding.validate_address().unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "{address}"
            );
        }
        for address in ["10.8.0.2", "2001:db8::2", "::1"] {
            let binding = NetworkInterface::Address(address.parse().unwrap());
            binding.validate_address().unwrap();
        }
    }

    #[test]
    fn restricted_modes_follow_platform_capability() {
        let supported = cfg!(any(target_os = "linux", target_os = "macos"));
        assert_eq!(NetworkInterface::is_supported(), supported);
        NetworkInterface::Any.validate().unwrap();
        for selection in [
            NetworkInterface::Interface("test-vpn".into()),
            NetworkInterface::Address(Ipv4Addr::LOCALHOST.into()),
        ] {
            if supported {
                selection.validate().unwrap();
            } else {
                let error = selection.validate().unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::Unsupported);
                assert!(error.to_string().contains(std::env::consts::OS));
                assert_eq!(
                    Binding::resolve(&selection).unwrap_err().kind(),
                    io::ErrorKind::Unsupported
                );
            }
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn operational_state_is_required_for_both_binding_modes() {
        struct Sysfs(std::path::PathBuf);
        impl Drop for Sysfs {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let root =
            std::env::temp_dir().join(format!("nt-operstate-{:016x}", rand::random::<u64>()));
        std::fs::create_dir(&root).unwrap();
        let sysfs = Sysfs(root);
        // The loopback address remains configured while the simulated device loses carrier.
        let name = if cfg!(target_os = "linux") {
            "lo"
        } else {
            "lo0"
        };
        let device = sysfs.0.join(name);
        std::fs::create_dir(&device).unwrap();
        let operstate = device.join("operstate");
        for selection in [
            NetworkInterface::Interface(name.into()),
            NetworkInterface::Address(Ipv4Addr::LOCALHOST.into()),
        ] {
            let resolve =
                || Binding::resolve_with(&selection, |name| require_operational(&sysfs.0, name));
            assert_eq!(resolve().unwrap_err().kind(), io::ErrorKind::NotFound);
            std::fs::write(&operstate, "up\n").unwrap();
            assert!(resolve().is_ok());
            for state in ["down", "lowerlayerdown", "dormant", "notpresent", "testing"] {
                std::fs::write(&operstate, format!("{state}\n")).unwrap();
                assert_eq!(
                    resolve().unwrap_err().kind(),
                    io::ErrorKind::AddrNotAvailable
                );
            }
            // Tunnels (WireGuard) report "unknown"; only the carrier decides then.
            let carrier = device.join("carrier");
            std::fs::write(&operstate, "unknown\n").unwrap();
            assert_eq!(
                resolve().unwrap_err().kind(),
                io::ErrorKind::AddrNotAvailable
            );
            std::fs::write(&carrier, "0\n").unwrap();
            assert_eq!(
                resolve().unwrap_err().kind(),
                io::ErrorKind::AddrNotAvailable
            );
            std::fs::write(&carrier, "1\n").unwrap();
            assert!(resolve().is_ok());
            std::fs::remove_file(&carrier).unwrap();
            std::fs::remove_file(&operstate).unwrap();
        }
    }
}
