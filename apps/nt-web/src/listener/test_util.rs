//! In-memory HTTP transport fixtures shared with daemon tests.

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream, duplex};
use tokio::sync::{mpsc, oneshot};

use super::*;

/// HTTP listener driven by in-memory streams and caller-supplied peer addresses.
#[derive(Debug)]
pub struct MemoryListener {
    accept: mpsc::Sender<(DuplexStream, SocketAddr)>,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<io::Result<()>>,
}

impl MemoryListener {
    /// Starts the production accept loop with an in-memory accept source.
    pub fn start<F>(
        dispatch: impl Fn(IpAddr, Request<Incoming>) -> F + Clone + Send + 'static,
    ) -> Self
    where
        F: Future<Output = Reply> + Send + 'static,
    {
        let (accept, mut incoming) = mpsc::channel(1);
        let (stop, shutdown) = oneshot::channel();
        let task = tokio::spawn(async move {
            listen(
                |cx| {
                    incoming
                        .poll_recv(cx)
                        .map(|stream| Ok(stream.expect("test listener is open")))
                },
                async { shutdown.await.expect("test signals shutdown") },
                dispatch,
                true,
            )
            .await
        });
        Self { accept, stop, task }
    }

    /// Queues a stream using the supplied peer address.
    pub async fn connect(&self, ip: IpAddr) -> BufReader<DuplexStream> {
        let (client, server) = duplex(4096);
        self.accept
            .send((server, SocketAddr::new(ip, 1)))
            .await
            .expect("queue connection");
        BufReader::new(client)
    }

    /// Signals listener shutdown and waits for it to return.
    pub async fn stop(self) {
        self.stop.send(()).expect("signal shutdown");
        self.task
            .await
            .expect("listener task")
            .expect("listener exits cleanly");
    }
}

/// Reads the response headers and drains any fixed-length body.
pub async fn read_reply(client: &mut BufReader<DuplexStream>) -> String {
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        assert_ne!(
            client.read_line(&mut line).await.expect("read headers"),
            0,
            "missing response"
        );
        headers.push_str(&line);
        if line == "\r\n" {
            break;
        }
    }
    if let Some(len) = headers
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
    {
        let mut body = vec![0; len.parse().expect("content length")];
        client.read_exact(&mut body).await.expect("complete body");
    }
    headers
}

/// Sends a raw request and returns its response headers.
pub async fn exchange(client: &mut BufReader<DuplexStream>, request: &str) -> String {
    client
        .write_all(request.as_bytes())
        .await
        .expect("send request");
    read_reply(client).await
}

/// Asserts that the listener closes this stream without sending further data.
pub async fn assert_closed(client: &mut BufReader<DuplexStream>) {
    assert_eq!(
        timeout(Duration::from_secs(1), client.read(&mut [0]))
            .await
            .expect("server closes promptly")
            .expect("read closed stream"),
        0,
    );
}
