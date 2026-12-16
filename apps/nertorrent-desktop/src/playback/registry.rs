//! Token registry, expiry, listener ownership and ordered status publication.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use nt_api::snapshot::Snapshot;
use nt_engine::Engine;
use ntops::{MediaType, PlaybackCandidate};
use rand::{TryRng, rngs::SysRng};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, MissedTickBehavior};

use super::{FlowStatus, PlaybackError, PlaybackEvent, PlaybackList, PlaybackStatus, TorrentKey};
use super::{lanes::Lanes, server};

const MAX_STREAMS: usize = 4;
const MAX_GETS: usize = 2;
const FIRST_CONNECTION: Duration = Duration::from_secs(60);
const IDLE: Duration = Duration::from_secs(5 * 60);
const LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);
const MAILBOX: usize = 64;

pub(super) struct Stream {
    pub key: TorrentKey,
    pub stream_id: u64,
    pub engine: Arc<Engine>,
    pub info_hash: String,
    pub index: nt_api::FileIndex,
    pub length: u64,
    pub media: MediaType,
    pub stopped: watch::Receiver<bool>,
    gets: Arc<Semaphore>,
    activity: watch::Sender<Option<Instant>>,
    #[cfg(test)]
    pub open_gate: std::sync::Mutex<Option<super::tests::OpenGate>>,
}

impl Stream {
    pub fn touch(&self) {
        self.activity
            .send_modify(|last| *last = Some(Instant::now()));
    }

    pub fn admit(self: &Arc<Self>) -> Option<GetPermit> {
        let slot = Arc::clone(&self.gets).try_acquire_owned().ok()?;
        self.touch();
        Some(GetPermit {
            stream: Arc::clone(self),
            _slot: slot,
        })
    }
}

pub(super) struct GetPermit {
    stream: Arc<Stream>,
    _slot: OwnedSemaphorePermit,
}

impl Drop for GetPermit {
    fn drop(&mut self) {
        self.stream.touch();
    }
}

struct Entry {
    token: String,
    stream: Arc<Stream>,
    cancel: watch::Sender<bool>,
    created: Instant,
    resume_consent: bool,
    attempt: u64,
    status: PlaybackStatus,
}

impl Entry {
    fn expired(&self, now: Instant) -> bool {
        if now >= self.created + LIFETIME {
            return true;
        }
        // A finishing GET records activity before it releases the permit.
        // Check the permits first so a concurrent close cannot expose an old time.
        if self.stream.gets.available_permits() != MAX_GETS {
            return false;
        }
        let last = *self.stream.activity.borrow();
        match last {
            Some(last) => now >= last + IDLE,
            None => now >= self.created + FIRST_CONNECTION,
        }
    }
}

pub(super) struct Start {
    pub key: TorrentKey,
    pub engine: Arc<Engine>,
    pub info_hash: String,
    pub file: PlaybackCandidate,
    pub resume_consent: bool,
}

pub(super) struct Launch {
    pub url: String,
    pub stream: Arc<Stream>,
    pub status: PlaybackStatus,
}

type Access = Box<dyn FnOnce(&mut Registry) + Send>;

enum Message {
    Access(Access),
    Start(Start, oneshot::Sender<Result<Launch, PlaybackError>>),
    SetGeneration(Option<u64>, oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}

#[derive(Clone)]
pub(super) struct Handle(mpsc::Sender<Message>);

#[derive(Clone)]
pub(super) struct WeakHandle(mpsc::WeakSender<Message>);

impl WeakHandle {
    pub fn upgrade(&self) -> Option<Handle> {
        self.0.upgrade().map(Handle)
    }
}

impl Handle {
    pub fn downgrade(&self) -> WeakHandle {
        WeakHandle(self.0.downgrade())
    }

    pub fn spawn(
        generation: Option<u64>,
        lanes: Arc<Lanes>,
        emit: impl Fn(PlaybackEvent) + Send + 'static,
    ) -> Self {
        let (tx, rx) = mpsc::channel(MAILBOX);
        let handle = Self(tx);
        let weak = handle.downgrade();
        tokio::spawn(
            Registry {
                generation,
                streams: HashMap::new(),
                listener: None,
                revision: 0,
                emit: Box::new(emit),
            }
            .run(rx, weak, lanes),
        );
        handle
    }

    async fn access<T: Send + 'static>(
        &self,
        action: impl FnOnce(&mut Registry) -> T + Send + 'static,
    ) -> Option<T> {
        let (reply, result) = oneshot::channel();
        self.0
            .send(Message::Access(Box::new(move |registry| {
                let _ = reply.send(action(registry));
            })))
            .await
            .ok()?;
        result.await.ok()
    }

    pub async fn set_generation(&self, generation: Option<u64>) {
        let (reply, result) = oneshot::channel();
        if self
            .0
            .send(Message::SetGeneration(generation, reply))
            .await
            .is_ok()
        {
            let _ = result.await;
        }
    }

    pub async fn shutdown(&self) {
        let (reply, result) = oneshot::channel();
        if self.0.send(Message::Shutdown(reply)).await.is_ok() {
            let _ = result.await;
        }
    }

    pub async fn start(&self, start: Start) -> Result<Launch, PlaybackError> {
        let (reply, result) = oneshot::channel();
        self.0
            .send(Message::Start(start, reply))
            .await
            .map_err(|_| PlaybackError::Unavailable)?;
        result.await.map_err(|_| PlaybackError::Unavailable)?
    }

    #[cfg(test)]
    pub async fn start_on_test_transport(&self, start: Start) -> Result<Launch, PlaybackError> {
        self.access(move |registry| {
            let token = registry.new_token(start.key)?;
            Ok(registry.register(start, token, 49152))
        })
        .await
        .ok_or(PlaybackError::Unavailable)?
    }

    pub async fn stop(&self, stream_id: u64, error: Option<PlaybackError>) {
        self.access(move |registry| registry.revoke(stream_id, error))
            .await;
    }

    pub async fn revoke_torrent(&self, key: TorrentKey) {
        self.access(move |registry| {
            if let Some(id) = registry.stream_for(key) {
                registry.revoke(id, None);
            }
        })
        .await;
    }

    pub async fn list(&self) -> Option<PlaybackList> {
        self.access(|registry| {
            registry.expire(Instant::now());
            let mut playbacks: Vec<_> = registry
                .streams
                .values()
                .map(|entry| entry.status.clone())
                .collect();
            playbacks.sort_unstable_by_key(|status| status.revision);
            PlaybackList {
                revision: registry.revision,
                playbacks,
            }
        })
        .await
    }

    pub async fn reconcile(&self, generation: u64, snapshot: Arc<Snapshot>) {
        self.access(move |registry| {
            if registry.generation == Some(generation) {
                registry.revoke_where(|entry| {
                    let id = &entry.stream.key.id;
                    !snapshot.torrents.contains_key(id)
                        && !entry.stream.engine.snapshot().torrents.contains_key(id)
                });
            }
        })
        .await;
    }

    pub async fn lookup(&self, token: String, extension: String) -> Option<Arc<Stream>> {
        self.access(move |registry| {
            registry.expire(Instant::now());
            registry
                .streams
                .values()
                .find(|entry| entry.token == token && entry.stream.media.extension == extension)
                .map(|entry| Arc::clone(&entry.stream))
        })
        .await?
    }

    pub async fn begin(&self, id: u64, paused: bool) -> Result<u64, nt_api::read::ReadError> {
        self.access(move |registry| {
            registry.expire(Instant::now());
            let entry = registry
                .streams
                .get_mut(&id)
                .ok_or(nt_api::read::ReadError::Stopped)?;
            if paused && !std::mem::take(&mut entry.resume_consent) {
                return Err(nt_api::read::ReadError::Paused);
            }
            entry.attempt += 1;
            Ok(entry.attempt)
        })
        .await
        .ok_or(nt_api::read::ReadError::EngineStopped)?
    }

    pub async fn check_resume(&self, id: u64) -> Result<(), nt_api::read::ReadError> {
        use nt_api::read::ReadError;
        self.access(move |registry| {
            let entry = registry.streams.get(&id).ok_or(ReadError::Stopped)?;
            if entry.resume_consent {
                Ok(())
            } else {
                Err(ReadError::Paused)
            }
        })
        .await
        .ok_or(ReadError::EngineStopped)?
    }

    pub async fn report(&self, id: u64, attempt: u64, status: FlowStatus) {
        self.access(move |registry| registry.report(id, attempt, status))
            .await;
    }
}

struct Registry {
    generation: Option<u64>,
    streams: HashMap<u64, Entry>,
    listener: Option<server::Listener>,
    revision: u64,
    emit: Box<dyn Fn(PlaybackEvent) + Send>,
}

impl Registry {
    async fn run(
        mut self,
        mut messages: mpsc::Receiver<Message>,
        weak: WeakHandle,
        lanes: Arc<Lanes>,
    ) {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                message = messages.recv() => match message {
                    Some(Message::Access(work)) => work(&mut self),
                    Some(Message::Start(start, reply)) => {
                        if !reply.is_closed() {
                            let launch = self.start(start, weak.clone(), Arc::clone(&lanes)).await;
                            if let Err(Ok(launch)) = reply.send(launch) {
                                self.revoke(launch.stream.stream_id, None);
                            }
                        }
                    }
                    Some(Message::SetGeneration(generation, reply)) => {
                        self.set_generation(generation).await;
                        let _ = reply.send(());
                    }
                    Some(Message::Shutdown(reply)) => {
                        self.set_generation(None).await;
                        let _ = reply.send(());
                        return;
                    }
                    None => break,
                },
                _ = tick.tick() => {
                    self.expire(Instant::now());
                    if self.streams.is_empty() {
                        self.stop_listener().await;
                    }
                }
            }
        }
        self.set_generation(None).await;
    }

    async fn start(
        &mut self,
        start: Start,
        weak: WeakHandle,
        lanes: Arc<Lanes>,
    ) -> Result<Launch, PlaybackError> {
        let token = self.new_token(start.key)?;
        if self
            .listener
            .as_ref()
            .is_none_or(server::Listener::is_finished)
        {
            self.listener = Some(server::Listener::start(weak, lanes).await?);
        }
        let port = self
            .listener
            .as_ref()
            .ok_or(PlaybackError::Unavailable)?
            .port();
        Ok(self.register(start, token, port))
    }

    fn new_token(&mut self, key: TorrentKey) -> Result<String, PlaybackError> {
        if self.generation != Some(key.generation) {
            return Err(PlaybackError::StaleGeneration);
        }
        self.expire(Instant::now());
        if self.stream_for(key).is_none() && self.streams.len() >= MAX_STREAMS {
            return Err(PlaybackError::StreamLimit);
        }
        let mut bytes = [0; 32];
        SysRng
            .try_fill_bytes(&mut bytes)
            .map_err(|_| PlaybackError::Unavailable)?;
        let token = URL_SAFE_NO_PAD.encode(bytes);
        if self.streams.values().any(|entry| entry.token == token) {
            return Err(PlaybackError::Unavailable);
        }
        Ok(token)
    }

    fn register(&mut self, start: Start, token: String, port: u16) -> Launch {
        if let Some(previous) = self.stream_for(start.key) {
            self.revoke(previous, None);
        }

        self.revision += 1;
        let stream_id = self.revision;
        let (cancel, stopped) = watch::channel(false);
        let stream = Arc::new(Stream {
            key: start.key,
            stream_id,
            engine: start.engine,
            info_hash: start.info_hash,
            index: start.file.index,
            length: start.file.length,
            media: start.file.media,
            stopped,
            gets: Arc::new(Semaphore::new(MAX_GETS)),
            activity: watch::channel(None).0,
            #[cfg(test)]
            open_gate: std::sync::Mutex::new(None),
        });
        let status = PlaybackStatus::new(&stream, self.revision, FlowStatus::StartingPlayer);
        let url = format!(
            "http://127.0.0.1:{port}/stream/{token}/media.{}",
            stream.media.extension
        );
        self.streams.insert(
            stream_id,
            Entry {
                token,
                stream: Arc::clone(&stream),
                cancel,
                created: Instant::now(),
                resume_consent: start.resume_consent,
                attempt: 0,
                status: status.clone(),
            },
        );
        (self.emit)(status.clone());
        Launch {
            url,
            stream,
            status,
        }
    }

    fn stream_for(&self, key: TorrentKey) -> Option<u64> {
        self.streams
            .values()
            .find(|entry| entry.stream.key == key)
            .map(|entry| entry.stream.stream_id)
    }

    fn expire(&mut self, now: Instant) {
        self.revoke_where(|entry| entry.expired(now));
    }

    fn revoke_where(&mut self, predicate: impl Fn(&Entry) -> bool) {
        let expired: Vec<_> = self
            .streams
            .iter()
            .filter(|(_, entry)| predicate(entry))
            .map(|(&id, _)| id)
            .collect();
        for id in expired {
            self.revoke(id, None);
        }
    }

    fn revoke(&mut self, id: u64, error: Option<PlaybackError>) {
        if let Some(entry) = self.streams.remove(&id) {
            entry.cancel.send_replace(true);
            self.revision += 1;
            let flow = error.map_or(FlowStatus::Stopped, FlowStatus::Error);
            let mut status = PlaybackStatus::new(&entry.stream, self.revision, flow);
            status.active = false;
            (self.emit)(status);
        }
    }

    fn report(&mut self, id: u64, attempt: u64, flow: FlowStatus) {
        if let Some(entry) = self.streams.get_mut(&id)
            && entry.attempt == attempt
            && entry.status.flow != flow
        {
            self.revision += 1;
            entry.status = PlaybackStatus::new(&entry.stream, self.revision, flow);
            (self.emit)(entry.status.clone());
        }
    }

    async fn set_generation(&mut self, generation: Option<u64>) {
        self.generation = generation;
        self.revoke_where(|_| true);
        self.stop_listener().await;
    }

    async fn stop_listener(&mut self) {
        if let Some(listener) = self.listener.take() {
            listener.stop().await;
        }
    }
}
