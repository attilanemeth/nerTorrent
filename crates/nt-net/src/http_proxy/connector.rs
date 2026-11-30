use std::{net::SocketAddr, time::Duration};

use bytes::Bytes;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time,
};

use super::{
    CodecError, Credentials, HttpProxyError, TargetAddr,
    codec::{self, ParseStatus, ReplyParser},
};

/// Open a TCP tunnel through an HTTP proxy. The timeout covers dialing and the
/// entire CONNECT handshake. Basic credentials, if supplied, are sent with the
/// request over the plain TCP connection to the proxy.
///
/// Read the returned [`Bytes`] before reading the stream. They contain any
/// tunnel data that arrived in the same read as the end of the HTTP response.
pub async fn connect(
    proxy: SocketAddr,
    target: TargetAddr,
    auth: Option<Credentials>,
    timeout: Duration,
) -> Result<(TcpStream, Bytes), HttpProxyError> {
    time::timeout(timeout, handshake(proxy, target, auth))
        .await
        .map_err(|_| HttpProxyError::Timeout)?
}

async fn handshake(
    proxy: SocketAddr,
    target: TargetAddr,
    auth: Option<Credentials>,
) -> Result<(TcpStream, Bytes), HttpProxyError> {
    let request = codec::encode_request(&target, auth.as_ref(), None)?;
    drop(auth);
    let mut stream = TcpStream::connect(proxy).await?;
    let prefetched = negotiate(&mut stream, request).await?;
    Ok((stream, prefetched))
}

async fn negotiate(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    request: Vec<u8>,
) -> Result<Bytes, HttpProxyError> {
    stream.write_all(&request).await?;
    drop(request);
    read_reply(stream).await
}

async fn read_reply(stream: &mut (impl AsyncRead + Unpin)) -> Result<Bytes, HttpProxyError> {
    let mut parser = ReplyParser::new();
    let mut buffer = [0; 4096];
    loop {
        let len = stream.read(&mut buffer).await?;
        if len == 0 {
            return Err(CodecError::Truncated.into());
        }
        let (consumed, status) = parser.feed(&buffer[..len]);
        if status != ParseStatus::NeedMore {
            parser.finish()?;
            return Ok(Bytes::copy_from_slice(&buffer[consumed..len]));
        }
    }
}

#[cfg(test)]
mod tests;
