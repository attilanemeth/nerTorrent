//! Owned replies keep a slow torrent actor out of the engine's read loop.

use std::future::{Future, IntoFuture};
use std::pin::Pin;

use tokio::sync::{OwnedSemaphorePermit, oneshot};
use tokio::task::JoinSet;

use super::{CommandError, CommandErrorCode, cmd_err};

pub(super) const MAX_FORWARDED_QUERIES: usize = 16;
type ReplyFuture<T> = Pin<Box<dyn Future<Output = Result<T, CommandError>> + Send>>;

pub(super) enum Response<T> {
    Ready(T),
    Pending(ReplyFuture<T>),
}

impl<T> Response<T> {
    pub(super) fn pending(
        future: impl Future<Output = Result<T, CommandError>> + Send + 'static,
    ) -> Self {
        Self::Pending(Box::pin(future))
    }
}

impl<T: Send + 'static> IntoFuture for Response<T> {
    type Output = Result<T, CommandError>;
    type IntoFuture = ReplyFuture<T>;

    fn into_future(self) -> Self::IntoFuture {
        match self {
            Self::Ready(value) => Box::pin(async move { Ok(value) }),
            Self::Pending(future) => future,
        }
    }
}

#[derive(Default)]
pub(super) struct Replies {
    jobs: JoinSet<()>,
}

impl Replies {
    pub(super) fn send<T: Send + 'static>(
        &mut self,
        response: Result<Response<T>, CommandError>,
        mut reply: oneshot::Sender<Result<T, CommandError>>,
        budget: Option<OwnedSemaphorePermit>,
    ) {
        // Finished tasks must not consume admission slots until the next actor turn.
        while self.jobs.try_join_next().is_some() {}
        if reply.is_closed() {
            return;
        }
        let future = match response {
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
            Ok(Response::Ready(value)) => {
                let _ = reply.send(Ok(value));
                return;
            }
            Ok(Response::Pending(future)) => future,
        };
        if self.jobs.len() >= MAX_FORWARDED_QUERIES {
            let _ = reply.send(Err(cmd_err(
                CommandErrorCode::Busy,
                "too many pending torrent queries; retry the query",
            )));
            return;
        }
        self.jobs.spawn(async move {
            // The request's memory admission lasts through the forwarded reply.
            let _budget = budget;
            tokio::select! {
                biased;
                _ = reply.closed() => {}
                result = future => { let _ = reply.send(result); }
            }
        });
    }

    pub(super) async fn reap(&mut self) {
        let _ = self.jobs.join_next().await;
    }

    pub(super) fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    pub(super) async fn shutdown(&mut self) {
        self.jobs.shutdown().await;
    }
}
