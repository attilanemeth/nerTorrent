//! Test helpers: a real engine on a temp state directory with every network feature off.

use std::path::PathBuf;
use std::sync::Arc;

use nt_engine::{Engine, EngineConfig, EngineSettings, ProxyKind, ProxySettings};

use crate::rpc::{Context, Rpc};
use crate::state::LiveSettings;

/// Engine settings that open no outside connection: random loopback-only-capable port, no
/// DHT, LSD, port mapping or trackers.
pub(crate) fn offline_settings() -> EngineSettings {
    EngineSettings {
        listen_port: 0,
        enable_portmap: false,
        enable_dht: false,
        enable_lsd: false,
        enable_trackers: false,
        worker_threads: Some(2),
        ..EngineSettings::default()
    }
}

pub(crate) struct TestDaemon {
    dir: tempfile::TempDir,
    ctx: Arc<Context>,
}

impl TestDaemon {
    pub(crate) fn start() -> Self {
        Self::start_in(tempfile::tempdir().expect("temp dir"))
    }

    pub(crate) fn start_without_sockets() -> Self {
        Self::start_with_settings(
            tempfile::tempdir().expect("temp dir"),
            EngineSettings {
                // Force-proxy mode disables listeners. With no peer endpoints or
                // trackers, the engine never connects to this address.
                proxy: ProxySettings {
                    kind: ProxyKind::Socks5,
                    host: "127.0.0.1".into(),
                    port: 1,
                    force_proxy: true,
                    ..ProxySettings::default()
                },
                ..offline_settings()
            },
        )
    }

    pub(crate) fn start_in(dir: tempfile::TempDir) -> Self {
        Self::start_with_settings(dir, offline_settings())
    }

    pub(crate) fn start_with_settings(dir: tempfile::TempDir, settings: EngineSettings) -> Self {
        let state_dir = dir.path().join("state");
        let download_dir = dir.path().join("downloads");
        std::fs::create_dir_all(&download_dir).expect("download dir");
        let engine = Engine::start(EngineConfig {
            state_dir: state_dir.clone(),
            settings: settings.clone(),
        })
        .expect("engine starts");
        let ctx = Context::new(
            Arc::new(engine),
            settings,
            state_dir,
            download_dir,
            Vec::new(),
            LiveSettings::default(),
        );
        Self { dir, ctx }
    }

    pub(crate) fn rpc(&self) -> Rpc {
        Rpc::new(Arc::clone(&self.ctx))
    }

    pub(crate) fn context(&self) -> &Arc<Context> {
        &self.ctx
    }

    pub(crate) fn state_dir(&self) -> PathBuf {
        self.dir.path().join("state")
    }

    pub(crate) fn download_dir(&self) -> PathBuf {
        self.dir.path().join("downloads")
    }

    pub(crate) async fn stop(self) {
        self.ctx.engine.shutdown().await;
    }
}
