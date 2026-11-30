use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpStream, UdpSocket, lookup_host},
    time,
};

use super::{
    CodecError, Credentials, Socks5Error, TargetAddr,
    codec::{self, AuthMethod, Command, MAX_REPLY_LEN, ParseStatus, ReplyParser},
};

/// Open a TCP stream through the proxy. The timeout covers dialing and the
/// entire handshake. Providing credentials requires username/password auth.
pub async fn connect(
    proxy: SocketAddr,
    auth: Option<Credentials>,
    target: TargetAddr,
    timeout: Duration,
) -> Result<TcpStream, Socks5Error> {
    time::timeout(timeout, handshake(proxy, auth, Command::Connect, target))
        .await
        .map_err(|_| Socks5Error::Timeout)?
        .map(|(stream, _)| stream)
}

/// A UDP association and its lifetime-owning TCP connection.
#[derive(Debug)]
pub struct Socks5Udp {
    /// Keep this TCP stream open for as long as the association is in use.
    /// Dropping the association closes the stream and ends the association.
    pub control: TcpStream,
    pub relay: SocketAddr,
    /// Connected to the relay. Send and receive SOCKS5-framed datagrams with
    /// [`codec::encode_udp_datagram`] and [`codec::decode_udp_datagram`].
    pub socket: UdpSocket,
}

/// Establish a UDP association. The timeout includes TCP negotiation, relay
/// address resolution, and UDP setup. Providing credentials requires auth.
///
/// The client sends an all-zero source endpoint since it binds its UDP socket
/// after learning the relay address. A wildcard relay reply uses the proxy's
/// IP address. Domain relay addresses are resolved locally.
pub async fn udp_associate(
    proxy: SocketAddr,
    auth: Option<Credentials>,
    timeout: Duration,
) -> Result<Socks5Udp, Socks5Error> {
    time::timeout(timeout, open_udp_association(proxy, auth))
        .await
        .map_err(|_| Socks5Error::Timeout)?
}

async fn open_udp_association(
    proxy: SocketAddr,
    auth: Option<Credentials>,
) -> Result<Socks5Udp, Socks5Error> {
    let source = TargetAddr::Ip(unspecified_for(proxy), 0);
    let (control, bound) = handshake(proxy, auth, Command::UdpAssociate, source).await?;
    let relay = relay_address(bound, proxy).await?;
    let mut local = control.local_addr()?;
    if local.is_ipv4() != relay.is_ipv4() {
        local = SocketAddr::new(unspecified_for(relay), 0);
    }
    local.set_port(0);
    let socket = UdpSocket::bind(local).await?;
    socket.connect(relay).await?;
    Ok(Socks5Udp {
        control,
        relay,
        socket,
    })
}

fn unspecified_for(addr: SocketAddr) -> IpAddr {
    match addr {
        SocketAddr::V4(_) => Ipv4Addr::UNSPECIFIED.into(),
        SocketAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
    }
}

async fn relay_address(
    bound: TargetAddr,
    mut proxy: SocketAddr,
) -> Result<SocketAddr, Socks5Error> {
    match bound {
        TargetAddr::Ip(_, 0) | TargetAddr::Domain(_, 0) => Err(Socks5Error::InvalidRelay),
        TargetAddr::Ip(ip, port) if ip.is_unspecified() || ip == proxy.ip() => {
            proxy.set_port(port);
            Ok(proxy)
        }
        TargetAddr::Ip(ip, port) => Ok(SocketAddr::new(ip, port)),
        TargetAddr::Domain(name, port) => {
            let name = str::from_utf8(name.as_bytes()).map_err(|_| Socks5Error::InvalidRelay)?;
            let mut candidates = lookup_host((name, port))
                .await?
                .filter(|addr| !addr.ip().is_unspecified());
            let first = candidates.next().ok_or(Socks5Error::InvalidRelay)?;
            if first.is_ipv4() == proxy.is_ipv4() {
                return Ok(first);
            }
            Ok(candidates
                .find(|addr| addr.is_ipv4() == proxy.is_ipv4())
                .unwrap_or(first))
        }
    }
}

async fn handshake(
    proxy: SocketAddr,
    auth: Option<Credentials>,
    command: Command,
    target: TargetAddr,
) -> Result<(TcpStream, TargetAddr), Socks5Error> {
    let mut stream = TcpStream::connect(proxy).await?;
    let bound = negotiate(&mut stream, auth, command, &target).await?;
    Ok((stream, bound))
}

async fn negotiate(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    auth: Option<Credentials>,
    command: Command,
    target: &TargetAddr,
) -> Result<TargetAddr, Socks5Error> {
    let method = if auth.is_some() {
        AuthMethod::UsernamePassword
    } else {
        AuthMethod::NoAuth
    };

    stream.write_all(&method.greeting()).await?;
    let mut response = [0; 2];
    read_frame(stream, &mut response).await?;
    method.check_selection(response)?;

    if let Some(auth) = auth {
        stream.write_all(auth.auth_request()).await?;
        read_frame(stream, &mut response).await?;
        codec::check_auth_reply(response)?;
    }

    stream
        .write_all(&codec::encode_request(command, target))
        .await?;
    read_reply(stream).await
}

async fn read_reply(stream: &mut (impl AsyncRead + Unpin)) -> Result<TargetAddr, Socks5Error> {
    let mut parser = ReplyParser::new();
    let mut buffer = [0; MAX_REPLY_LEN];
    loop {
        // Never consume data sent immediately after a CONNECT reply.
        let buf = &mut buffer[..parser.bytes_needed()];
        read_frame(stream, buf).await?;
        match parser.feed(&mut &buf[..]) {
            ParseStatus::NeedMore => {}
            ParseStatus::Done(_) => return Ok(parser.finish()?),
            ParseStatus::Error(error) => return Err(error.into()),
        }
    }
}

async fn read_frame(
    stream: &mut (impl AsyncRead + Unpin),
    buffer: &mut [u8],
) -> Result<(), Socks5Error> {
    match stream.read_exact(buffer).await {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            Err(CodecError::Truncated.into())
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests;
