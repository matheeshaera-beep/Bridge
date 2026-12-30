//! Embedded native Rust `ngrok` SDK (`ngrok-rs`) reverse-proxy transport.
//!
//! Runs directly inside DroidBridge's Tokio runtime with zero Go runtime, zero separate child
//! process, and no inactivity timer—eliminating the ~5 mAh background Go runtime overhead of the
//! standalone `ngrok` CLI while keeping all OAuth 2.1, PIN, and MCP authority in Rust.

use ngrok::prelude::*;
use reqwest::Url;
use std::{
    io,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NgrokState {
    Connecting,
    Connected { origin: String },
    Failed(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NgrokRoute {
    pub authtoken: String,
    /// Optional reserved domain (e.g. `my-phone.ngrok-free.app`). Empty uses an ephemeral domain.
    pub domain: String,
    /// Loopback target URL (e.g. `http://127.0.0.1:8765`).
    pub target: String,
}

struct Shared {
    state: NgrokState,
    ended: Option<Duration>,
    stopping: bool,
}

pub struct NgrokHandle {
    route: NgrokRoute,
    shared: Arc<Mutex<Shared>>,
    shutdown: watch::Sender<bool>,
    owned_runtime: Option<tokio::runtime::Runtime>,
}

impl NgrokHandle {
    pub fn start(
        route: NgrokRoute,
        on_running: Arc<dyn Fn() + Send + Sync>,
        on_exit: Box<dyn FnOnce(Duration) + Send>,
    ) -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_keep_alive(Duration::from_secs(5))
            .thread_name("droidbridge-ngrok")
            .enable_all()
            .build()?;
        let handle = runtime.handle().clone();
        Ok(Self::start_inner(route, Some(runtime), handle, on_running, on_exit))
    }

    pub fn start_on(
        route: NgrokRoute,
        runtime_handle: tokio::runtime::Handle,
        on_running: Arc<dyn Fn() + Send + Sync>,
        on_exit: Box<dyn FnOnce(Duration) + Send>,
    ) -> Self {
        Self::start_inner(route, None, runtime_handle, on_running, on_exit)
    }

    fn start_inner(
        route: NgrokRoute,
        owned_runtime: Option<tokio::runtime::Runtime>,
        runtime_handle: tokio::runtime::Handle,
        on_running: Arc<dyn Fn() + Send + Sync>,
        on_exit: Box<dyn FnOnce(Duration) + Send>,
    ) -> Self {
        let shared = Arc::new(Mutex::new(Shared {
            state: NgrokState::Connecting,
            ended: None,
            stopping: false,
        }));
        let (shutdown, mut shutdown_rx) = watch::channel(false);
        let shared_task = Arc::clone(&shared);
        let task_route = route.clone();
        let started = Instant::now();

        runtime_handle.spawn(async move {
            let outcome = run_ngrok(&task_route, &shared_task, &mut shutdown_rx, on_running).await;
            let ran = started.elapsed();
            let unasked = {
                let mut guard = shared_task
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Err(err) = outcome {
                    eprintln!("DroidBridge: embedded ngrok failed: {err}");
                    guard.state = NgrokState::Failed(err);
                }
                guard.ended = Some(ran);
                !guard.stopping
            };
            if unasked {
                // Run off the Tokio worker thread: on_exit triggers reconcile, which drops this
                // NgrokHandle and shuts down its owned Tokio runtime.
                let _ = std::thread::Builder::new()
                    .name("droidbridge-ngrok-exit".to_owned())
                    .spawn(move || on_exit(ran));
            }
        });

        Self {
            route,
            shared,
            shutdown,
            owned_runtime,
        }
    }

    pub fn route(&self) -> &NgrokRoute {
        &self.route
    }

    pub fn state(&self) -> NgrokState {
        self.shared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .state
            .clone()
    }

    pub fn running_origin(&self) -> Option<String> {
        match self.state() {
            NgrokState::Connected { origin } => Some(origin),
            _ => None,
        }
    }

    pub fn ended_after(&self) -> Option<Duration> {
        self.shared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .ended
    }
}

impl Drop for NgrokHandle {
    fn drop(&mut self) {
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.stopping = true;
        }
        let _ = self.shutdown.send(true);
        if let Some(runtime) = self.owned_runtime.take() {
            runtime.shutdown_timeout(Duration::from_secs(2));
        }
    }
}

async fn run_ngrok(
    route: &NgrokRoute,
    shared: &Arc<Mutex<Shared>>,
    shutdown: &mut watch::Receiver<bool>,
    on_running: Arc<dyn Fn() + Send + Sync>,
) -> Result<(), String> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let target = Url::parse(&route.target).map_err(|e| format!("invalid target URL: {e}"))?;

    let mut session = ngrok::Session::builder()
        .authtoken(&route.authtoken)
        .metadata("droidbridge")
        .connect()
        .await
        .map_err(|e| format!("ngrok connect failed: {e}"))?;

    let mut builder = session.http_endpoint();
    if !route.domain.is_empty() {
        builder.domain(&route.domain);
    }

    let mut forwarder = builder
        .listen_and_forward(target)
        .await
        .map_err(|e| format!("ngrok forward failed: {e}"))?;

    let origin = forwarder.url().trim_end_matches('/').to_owned();
    {
        let mut guard = shared.lock().unwrap_or_else(PoisonError::into_inner);
        guard.state = NgrokState::Connected { origin };
    }
    let _ = std::thread::Builder::new()
        .name("droidbridge-ngrok-ready".to_owned())
        .spawn(move || on_running());

    tokio::select! {
        _ = shutdown.changed() => {
            let _ = forwarder.close().await;
            let _ = session.close().await;
            Ok(())
        }
        res = forwarder.join() => {
            let _ = session.close().await;
            match res {
                Ok(Ok(())) => Err("ngrok tunnel closed".to_owned()),
                Ok(Err(e)) => Err(format!("ngrok tunnel ended: {e}")),
                Err(e) => Err(format!("ngrok forwarder task failed: {e}")),
            }
        }
    }
}
