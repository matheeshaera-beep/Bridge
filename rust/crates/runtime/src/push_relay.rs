//! Ephemeral Wake-on-Push WebSocket reverse relay client (Strategy 1: true ~0.00 mAh idle drain).
//!
//! When configured for `RemoteTransport::OnDemandPush`, the daemon holds **zero** outbound sockets,
//! **zero** background tasks, and **zero** keepalive timers while idle. When an inbound MCP or
//! OAuth request hits the Cloudflare Workers Free relay (`relay/`), the relay holds the HTTP
//! request open and sends a high-priority FCM push. Android wakes the app, starts a brief
//! foreground-service notification, and calls [`PushRelayHandle::wake`].
//!
//! The daemon then opens a single outbound WebSocket (`wss://<origin>/_relay/connect`) on its
//! existing Tokio runtime, forwards tunneled HTTP/SSE requests to the local loopback
//! [`crate::McpListener`], and cleanly closes the WebSocket after [`DEFAULT_IDLE_SLEEP`] without
//! traffic—returning to 0 open sockets and 0 idle battery drain.

use base64::Engine;
use bytes::Bytes;
use reqwest::{
    Method, Url,
    header::{HeaderName, HeaderValue},
};
use rustls::pki_types::ServerName;
use serde::{Deserialize, Serialize};
use std::{
    io,
    pin::Pin,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU8, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
    sync::{mpsc, watch},
};
use tokio_rustls::TlsConnector;
use uuid::Uuid;

/// How long an awake ephemeral relay session stays open after the last MCP request before
/// automatically closing the WebSocket and returning to 0 mAh sleep.
pub const DEFAULT_IDLE_SLEEP: Duration = Duration::from_secs(180);

/// Maximum WebSocket frame payload accepted from the relay (matches MCP body ceiling + base64).
const MAX_WS_FRAME_BYTES: usize = 32 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const LOCAL_FORWARD_TIMEOUT: Duration = Duration::from_secs(50);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum PushRelayState {
    /// Dormant: zero sockets, zero timers, zero keepalives.
    Sleeping = 0,
    /// Connecting to the Cloud Wake Relay after an FCM wake.
    Waking = 1,
    /// Connected over WebSocket and actively proxying requests.
    Awake = 2,
}

impl PushRelayState {
    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Waking,
            2 => Self::Awake,
            _ => Self::Sleeping,
        }
    }

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Sleeping => "sleeping",
            Self::Waking => "waking",
            Self::Awake => "awake",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PushRelayConfig {
    /// Public HTTPS origin of the Cloudflare Workers relay (e.g. `https://droidbridge-relay.you.workers.dev`).
    pub origin: String,
    /// Shared Bearer secret (`RELAY_SECRET`) authenticating `/_relay/register` and `/_relay/connect`.
    pub relay_secret: String,
    /// Local loopback `McpListener` port to forward tunneled requests to.
    pub local_port: u16,
    /// Idle duration after the last request before auto-sleeping.
    pub idle_sleep: Duration,
}

impl PushRelayConfig {
    pub fn new(origin: String, relay_secret: String, local_port: u16) -> Self {
        Self {
            origin,
            relay_secret,
            local_port,
            idle_sleep: DEFAULT_IDLE_SLEEP,
        }
    }
}

struct ActiveSession {
    shutdown: watch::Sender<bool>,
    keep_warm: mpsc::UnboundedSender<()>,
}

struct Inner {
    config: PushRelayConfig,
    state: AtomicU8,
    last_error: Mutex<Option<String>>,
    session: Mutex<Option<ActiveSession>>,
    on_state_change: Arc<dyn Fn(PushRelayState) + Send + Sync>,
}

/// Supervises the ephemeral wake-on-push relay session.
///
/// Constructing a [`PushRelayHandle`] opens **no** sockets and spawns **no** background tasks;
/// it stays completely dormant until [`PushRelayHandle::wake`] is invoked.
pub struct PushRelayHandle {
    inner: Arc<Inner>,
    owned_runtime: Option<tokio::runtime::Runtime>,
    runtime_handle: tokio::runtime::Handle,
}

impl PushRelayHandle {
    /// Creates a dormant handle using an existing Tokio runtime handle (zero extra threads).
    pub fn new_on(
        config: PushRelayConfig,
        runtime_handle: tokio::runtime::Handle,
        on_state_change: Arc<dyn Fn(PushRelayState) + Send + Sync>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                config,
                state: AtomicU8::new(PushRelayState::Sleeping as u8),
                last_error: Mutex::new(None),
                session: Mutex::new(None),
                on_state_change,
            }),
            owned_runtime: None,
            runtime_handle,
        }
    }

    /// Creates a dormant handle backed by a lightweight single-threaded Tokio runtime.
    pub fn new(
        config: PushRelayConfig,
        on_state_change: Arc<dyn Fn(PushRelayState) + Send + Sync>,
    ) -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_keep_alive(Duration::from_secs(5))
            .thread_name("droidbridge-push-relay")
            .enable_all()
            .build()?;
        let handle = runtime.handle().clone();
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                state: AtomicU8::new(PushRelayState::Sleeping as u8),
                last_error: Mutex::new(None),
                session: Mutex::new(None),
                on_state_change,
            }),
            owned_runtime: Some(runtime),
            runtime_handle: handle,
        })
    }

    pub fn config(&self) -> &PushRelayConfig {
        &self.inner.config
    }

    pub fn state(&self) -> PushRelayState {
        PushRelayState::from_u8(self.inner.state.load(Ordering::SeqCst))
    }

    pub fn last_error(&self) -> Option<String> {
        self.inner
            .last_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Wakes the ephemeral relay session (or extends its idle timer if already awake).
    pub fn wake(&self) {
        let mut guard = self
            .inner
            .session
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(active) = guard.as_ref()
            && active.keep_warm.send(()).is_ok()
        {
            return;
        }
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (warm_tx, warm_rx) = mpsc::unbounded_channel();
        *guard = Some(ActiveSession {
            shutdown: shutdown_tx,
            keep_warm: warm_tx,
        });
        drop(guard);

        self.inner.set_state(PushRelayState::Waking);
        let inner = Arc::clone(&self.inner);
        self.runtime_handle.spawn(async move {
            run_ephemeral_session(inner, shutdown_rx, warm_rx).await;
        });
    }

    /// Immediately closes any active WebSocket session and returns to dormant sleep.
    pub fn sleep(&self) {
        let active = self
            .inner
            .session
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(active) = active {
            let _ = active.shutdown.send(true);
        }
        self.inner.set_state(PushRelayState::Sleeping);
    }

    /// Registers or refreshes the device's FCM token with the Cloud Wake Relay (`POST /_relay/register`).
    pub fn register_fcm_token(&self, fcm_token: String) {
        let inner = Arc::clone(&self.inner);
        self.runtime_handle.spawn(async move {
            if let Err(err) = post_fcm_token(&inner.config, &fcm_token).await {
                *inner
                    .last_error
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(err);
            } else {
                *inner
                    .last_error
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = None;
            }
        });
    }
}

impl Drop for PushRelayHandle {
    fn drop(&mut self) {
        self.sleep();
        if let Some(runtime) = self.owned_runtime.take() {
            runtime.shutdown_timeout(Duration::from_secs(2));
        }
    }
}

impl Inner {
    fn set_state(&self, next: PushRelayState) {
        let prev = self.state.swap(next as u8, Ordering::SeqCst);
        if prev != next as u8 {
            let cb = Arc::clone(&self.on_state_change);
            let _ = std::thread::Builder::new()
                .name("droidbridge-push-state".to_owned())
                .spawn(move || cb(next));
        }
    }
}

async fn post_fcm_token(config: &PushRelayConfig, fcm_token: &str) -> Result<(), String> {
    let base = Url::parse(&config.origin).map_err(|_| "invalid relay origin".to_owned())?;
    let register_url = base
        .join("/_relay/register")
        .map_err(|_| "invalid register URL".to_owned())?;
    let _ = rustls::crypto::ring::default_provider().install_default();
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(Duration::from_secs(15))
        .tls_backend_preconfigured(crate::network_tls_client_config().as_ref().clone())
        .build()
        .map_err(|e| format!("cannot build HTTP client: {e}"))?;
    let response = client
        .post(register_url)
        .bearer_auth(&config.relay_secret)
        .json(&serde_json::json!({ "fcm_token": fcm_token }))
        .send()
        .await
        .map_err(|e| format!("FCM token registration failed: {e}"))?;
    if !response.status().is_success() {
        return Err(format!(
            "FCM token registration refused (HTTP {})",
            response.status().as_u16()
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Wire frames shared with relay/src/index.ts
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum InboundRelayFrame {
    HttpRequest {
        id: String,
        method: String,
        path: String,
        #[serde(default)]
        headers: Vec<(String, String)>,
        #[serde(default)]
        body_b64: String,
    },
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum OutboundPhoneFrame {
    HttpResponse {
        id: String,
        status: u16,
        headers: Vec<(String, String)>,
        body_b64: String,
    },
    HttpResponseStart {
        id: String,
        status: u16,
        headers: Vec<(String, String)>,
    },
    HttpResponseChunk {
        id: String,
        chunk_b64: String,
    },
    HttpResponseEnd {
        id: String,
    },
    Sleep,
}

// ---------------------------------------------------------------------------
// Ephemeral WebSocket session runner
// ---------------------------------------------------------------------------

async fn run_ephemeral_session(
    inner: Arc<Inner>,
    mut shutdown: watch::Receiver<bool>,
    mut keep_warm: mpsc::UnboundedReceiver<()>,
) {
    let connect_result =
        tokio::time::timeout(CONNECT_TIMEOUT, connect_websocket(&inner.config)).await;
    let mut stream = match connect_result {
        Ok(Ok(stream)) => stream,
        Ok(Err(err)) => {
            *inner
                .last_error
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(err.to_string());
            clear_session_and_sleep(&inner);
            return;
        }
        Err(_) => {
            *inner
                .last_error
                .lock()
                .unwrap_or_else(PoisonError::into_inner) =
                Some("relay WebSocket connect timed out".to_owned());
            clear_session_and_sleep(&inner);
            return;
        }
    };

    *inner
        .last_error
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    inner.set_state(PushRelayState::Awake);

    let _ = rustls::crypto::ring::default_provider().install_default();
    let local_client = match reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(LOCAL_FORWARD_TIMEOUT)
        .tls_backend_preconfigured(crate::network_tls_client_config().as_ref().clone())
        .build()
    {
        Ok(c) => c,
        Err(err) => {
            *inner
                .last_error
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(err.to_string());
            clear_session_and_sleep(&inner);
            return;
        }
    };

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<WsOutbound>();
    let idle_duration = inner.config.idle_sleep;
    let idle_deadline = tokio::time::sleep(idle_duration);
    tokio::pin!(idle_deadline);

    loop {
        tokio::select! {
            _ = &mut idle_deadline => {
                // Idle timeout expired: tell relay we are sleeping and close cleanly.
                if let Ok(text) = serde_json::to_string(&OutboundPhoneFrame::Sleep) {
                    let _ = write_ws_frame(&mut stream, OPCODE_TEXT, text.as_bytes()).await;
                }
                let _ = write_ws_frame(&mut stream, OPCODE_CLOSE, &1000u16.to_be_bytes()).await;
                break;
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    if let Ok(text) = serde_json::to_string(&OutboundPhoneFrame::Sleep) {
                        let _ = write_ws_frame(&mut stream, OPCODE_TEXT, text.as_bytes()).await;
                    }
                    let _ = write_ws_frame(&mut stream, OPCODE_CLOSE, &1000u16.to_be_bytes()).await;
                    break;
                }
            }
            Some(()) = keep_warm.recv() => {
                idle_deadline.as_mut().reset(tokio::time::Instant::now() + idle_duration);
            }
            Some(msg) = out_rx.recv() => {
                idle_deadline.as_mut().reset(tokio::time::Instant::now() + idle_duration);
                let result = match msg {
                    WsOutbound::Text(text) => write_ws_frame(&mut stream, OPCODE_TEXT, text.as_bytes()).await,
                    WsOutbound::Pong(payload) => write_ws_frame(&mut stream, OPCODE_PONG, &payload).await,
                };
                if result.is_err() {
                    break;
                }
            }
            frame = read_ws_frame(&mut stream) => {
                match frame {
                    Ok(WsInbound::Text(text)) => {
                        idle_deadline.as_mut().reset(tokio::time::Instant::now() + idle_duration);
                        if let Ok(InboundRelayFrame::HttpRequest { id, method, path, headers, body_b64 }) =
                            serde_json::from_str::<InboundRelayFrame>(&text)
                        {
                            let client = local_client.clone();
                            let config = inner.config.clone();
                            let tx = out_tx.clone();
                            let req = TunneledHttpRequest {
                                id,
                                method,
                                path,
                                headers,
                                body_b64,
                            };
                            tokio::spawn(async move {
                                forward_local_request(client, config, tx, req).await;
                            });
                        }
                    }
                    Ok(WsInbound::Ping(payload)) => {
                        let _ = out_tx.send(WsOutbound::Pong(payload));
                    }
                    Ok(WsInbound::Pong) => {}
                    Ok(WsInbound::Close) | Err(_) => break,
                }
            }
        }
    }

    clear_session_and_sleep(&inner);
}

fn clear_session_and_sleep(inner: &Inner) {
    *inner
        .session
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    inner.set_state(PushRelayState::Sleeping);
}

struct TunneledHttpRequest {
    id: String,
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body_b64: String,
}

async fn forward_local_request(
    client: reqwest::Client,
    config: PushRelayConfig,
    out_tx: mpsc::UnboundedSender<WsOutbound>,
    request: TunneledHttpRequest,
) {
    let TunneledHttpRequest {
        id,
        method,
        path,
        headers,
        body_b64,
    } = request;
    let target = format!(
        "http://127.0.0.1:{}{}",
        config.local_port,
        if path.starts_with('/') {
            path
        } else {
            format!("/{path}")
        }
    );
    let Ok(method) = Method::from_bytes(method.as_bytes()) else {
        send_error_response(&out_tx, id, 400, "invalid HTTP method");
        return;
    };
    let body = match base64::engine::general_purpose::STANDARD.decode(body_b64.as_bytes()) {
        Ok(bytes) => bytes,
        Err(_) => {
            send_error_response(&out_tx, id, 400, "invalid request body encoding");
            return;
        }
    };

    let mut req = client.request(method, &target);
    let mut has_host = false;
    for (k, v) in headers {
        let lower = k.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "connection" | "keep-alive" | "transfer-encoding" | "upgrade" | "content-length"
        ) {
            continue;
        }
        if lower == "host" {
            has_host = true;
        }
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            req = req.header(name, val);
        }
    }
    if !has_host
        && let Ok(parsed) = Url::parse(&config.origin)
        && let Some(host) = parsed.host_str()
    {
        let host_header = match parsed.port() {
            Some(p) => format!("{host}:{p}"),
            None => host.to_owned(),
        };
        req = req.header("host", host_header);
    }
    if !body.is_empty() {
        req = req.body(Bytes::from(body));
    }

    let mut response = match req.send().await {
        Ok(resp) => resp,
        Err(err) => {
            send_error_response(&out_tx, id, 502, &format!("local MCP unreachable: {err}"));
            return;
        }
    };

    let status = response.status().as_u16();
    let is_sse = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"));
    let resp_headers: Vec<(String, String)> = response
        .headers()
        .iter()
        .filter_map(|(k, v)| {
            let lower = k.as_str().to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "connection" | "keep-alive" | "transfer-encoding"
            ) {
                return None;
            }
            Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned()))
        })
        .collect();

    if is_sse {
        let start = OutboundPhoneFrame::HttpResponseStart {
            id: id.clone(),
            status,
            headers: resp_headers,
        };
        if let Ok(text) = serde_json::to_string(&start) {
            let _ = out_tx.send(WsOutbound::Text(text));
        }
        while let Ok(Some(chunk)) = response.chunk().await {
            if chunk.is_empty() {
                continue;
            }
            let frame = OutboundPhoneFrame::HttpResponseChunk {
                id: id.clone(),
                chunk_b64: base64::engine::general_purpose::STANDARD.encode(&chunk),
            };
            if let Ok(text) = serde_json::to_string(&frame)
                && out_tx.send(WsOutbound::Text(text)).is_err()
            {
                break;
            }
        }
        if let Ok(text) = serde_json::to_string(&OutboundPhoneFrame::HttpResponseEnd { id }) {
            let _ = out_tx.send(WsOutbound::Text(text));
        }
        return;
    }

    let resp_body = response.bytes().await.unwrap_or_default();
    let frame = OutboundPhoneFrame::HttpResponse {
        id,
        status,
        headers: resp_headers,
        body_b64: base64::engine::general_purpose::STANDARD.encode(&resp_body),
    };
    if let Ok(text) = serde_json::to_string(&frame) {
        let _ = out_tx.send(WsOutbound::Text(text));
    }
}

fn send_error_response(
    out_tx: &mpsc::UnboundedSender<WsOutbound>,
    id: String,
    status: u16,
    message: &str,
) {
    let frame = OutboundPhoneFrame::HttpResponse {
        id,
        status,
        headers: vec![("content-type".to_owned(), "text/plain".to_owned())],
        body_b64: base64::engine::general_purpose::STANDARD.encode(message.as_bytes()),
    };
    if let Ok(text) = serde_json::to_string(&frame) {
        let _ = out_tx.send(WsOutbound::Text(text));
    }
}

// ---------------------------------------------------------------------------
// Minimal RFC 6455 WebSocket client over tokio TcpStream / tokio-rustls
// ---------------------------------------------------------------------------

const OPCODE_TEXT: u8 = 0x1;
const OPCODE_CLOSE: u8 = 0x8;
const OPCODE_PING: u8 = 0x9;
const OPCODE_PONG: u8 = 0xA;

enum WsOutbound {
    Text(String),
    Pong(Vec<u8>),
}

enum WsInbound {
    Text(String),
    Ping(Vec<u8>),
    Pong,
    Close,
}

enum RelayStream {
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    Plain(TcpStream),
}

impl AsyncRead for RelayStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => Pin::new(s).poll_read(cx, buf),
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for RelayStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tls(s) => Pin::new(s).poll_write(cx, buf),
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => Pin::new(s).poll_flush(cx),
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => Pin::new(s).poll_shutdown(cx),
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

async fn connect_websocket(config: &PushRelayConfig) -> io::Result<RelayStream> {
    let parsed = Url::parse(&config.origin)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid relay origin"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "relay origin missing host"))?;
    let use_tls = match parsed.scheme() {
        "https" | "wss" => true,
        "http" | "ws" if host == "127.0.0.1" || host == "localhost" => false,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "relay origin must use HTTPS",
            ));
        }
    };
    let port = parsed.port_or_known_default().unwrap_or(if use_tls { 443 } else { 80 });
    let tcp = TcpStream::connect((host, port)).await?;
    let _ = tcp.set_nodelay(true);

    let mut stream = if use_tls {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let connector = TlsConnector::from(crate::network_tls_client_config());
        let server_name = ServerName::try_from(host.to_owned())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid TLS server name"))?;
        let tls = connector.connect(server_name, tcp).await?;
        RelayStream::Tls(Box::new(tls))
    } else {
        RelayStream::Plain(tcp)
    };

    let key = base64::engine::general_purpose::STANDARD.encode(Uuid::new_v4().as_bytes());
    let host_header = match parsed.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.to_owned(),
    };
    let handshake = format!(
        "GET /_relay/connect HTTP/1.1\r\n\
         Host: {host_header}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Authorization: Bearer {}\r\n\
         Sec-WebSocket-Key: {key}\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n",
        config.relay_secret
    );
    stream.write_all(handshake.as_bytes()).await?;
    stream.flush().await?;

    // Read HTTP 101 response headers (bounded to 8 KiB).
    let mut header_buf = Vec::with_capacity(512);
    let mut byte = [0u8; 1];
    while !header_buf.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).await?;
        header_buf.push(byte[0]);
        if header_buf.len() > 8192 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WebSocket handshake headers too large",
            ));
        }
    }
    let response_head = String::from_utf8_lossy(&header_buf);
    let status_line = response_head.lines().next().unwrap_or_default();
    if !status_line.contains(" 101 ") {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("WebSocket upgrade rejected: {status_line}"),
        ));
    }
    Ok(stream)
}

async fn write_ws_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    opcode: u8,
    payload: &[u8],
) -> io::Result<()> {
    let mut header = Vec::with_capacity(14);
    header.push(0x80 | (opcode & 0x0f)); // FIN = 1
    let len = payload.len();
    if len <= 125 {
        header.push(0x80 | (len as u8)); // MASK = 1 (required for client frames)
    } else if len <= 65_535 {
        header.push(0x80 | 126);
        header.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        header.push(0x80 | 127);
        header.extend_from_slice(&(len as u64).to_be_bytes());
    }
    let mask = *Uuid::new_v4().as_bytes();
    let mask_key = [mask[0], mask[1], mask[2], mask[3]];
    header.extend_from_slice(&mask_key);

    let mut masked = Vec::with_capacity(len);
    for (i, b) in payload.iter().enumerate() {
        masked.push(b ^ mask_key[i & 3]);
    }
    writer.write_all(&header).await?;
    writer.write_all(&masked).await?;
    writer.flush().await
}

async fn read_ws_frame<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<WsInbound> {
    let mut assembled = Vec::new();
    let mut message_opcode = None;

    loop {
        let mut head = [0u8; 2];
        reader.read_exact(&mut head).await?;
        let fin = (head[0] & 0x80) != 0;
        let opcode = head[0] & 0x0f;
        let masked = (head[1] & 0x80) != 0;
        let len_code = head[1] & 0x7f;

        let payload_len: usize = if len_code <= 125 {
            len_code as usize
        } else if len_code == 126 {
            let mut ext = [0u8; 2];
            reader.read_exact(&mut ext).await?;
            u16::from_be_bytes(ext) as usize
        } else {
            let mut ext = [0u8; 8];
            reader.read_exact(&mut ext).await?;
            usize::try_from(u64::from_be_bytes(ext))
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "frame too large"))?
        };
        if payload_len > MAX_WS_FRAME_BYTES || assembled.len().saturating_add(payload_len) > MAX_WS_FRAME_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WebSocket frame exceeds limit",
            ));
        }
        let mask_key = if masked {
            let mut m = [0u8; 4];
            reader.read_exact(&mut m).await?;
            Some(m)
        } else {
            None
        };
        let mut payload = vec![0u8; payload_len];
        if payload_len > 0 {
            reader.read_exact(&mut payload).await?;
        }
        if let Some(mask) = mask_key {
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= mask[i & 3];
            }
        }

        match opcode {
            OPCODE_PING => return Ok(WsInbound::Ping(payload)),
            OPCODE_PONG => return Ok(WsInbound::Pong),
            OPCODE_CLOSE => return Ok(WsInbound::Close),
            OPCODE_TEXT | 0x0 => {
                if opcode != 0x0 {
                    message_opcode = Some(opcode);
                }
                assembled.extend_from_slice(&payload);
                if fin {
                    if message_opcode == Some(OPCODE_TEXT) {
                        let text = String::from_utf8(assembled).map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidData, "invalid UTF-8 WS frame")
                        })?;
                        return Ok(WsInbound::Text(text));
                    }
                    return Ok(WsInbound::Pong);
                }
            }
            _ => {
                if fin {
                    return Ok(WsInbound::Pong);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    async fn write_unmasked_server_frame<W: AsyncWrite + Unpin>(
        writer: &mut W,
        opcode: u8,
        payload: &[u8],
    ) {
        let mut header = Vec::new();
        header.push(0x80 | opcode);
        let len = payload.len();
        if len <= 125 {
            header.push(len as u8);
        } else if len <= 65_535 {
            header.push(126);
            header.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            header.push(127);
            header.extend_from_slice(&(len as u64).to_be_bytes());
        }
        writer.write_all(&header).await.unwrap();
        writer.write_all(payload).await.unwrap();
        writer.flush().await.unwrap();
    }

    #[tokio::test]
    async fn wake_proxies_http_request_and_auto_sleeps_on_idle() {
        // 1. Start a tiny local HTTP echo server simulating McpListener.
        let local_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_port = local_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut sock, _) = local_listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf).await.unwrap();
            let body = r#"{"ok":true}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        });

        // 2. Start a mock Cloudflare Worker WebSocket relay.
        let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_port = relay_listener.local_addr().unwrap().port();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<(String, bool)>();
        tokio::spawn(async move {
            let (mut sock, _) = relay_listener.accept().await.unwrap();
            let mut req_head = Vec::new();
            let mut b = [0u8; 1];
            while !req_head.ends_with(b"\r\n\r\n") {
                sock.read_exact(&mut b).await.unwrap();
                req_head.push(b[0]);
            }
            let head_str = String::from_utf8_lossy(&req_head);
            assert!(head_str.contains("Authorization: Bearer test-secret"));
            sock.write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n",
            )
            .await
            .unwrap();

            // Send an http_request frame to the woken phone.
            let frame = serde_json::json!({
                "type": "http_request",
                "id": "req-1",
                "method": "POST",
                "path": "/mcp",
                "headers": [["content-type", "application/json"]],
                "body_b64": base64::engine::general_purpose::STANDARD.encode(b"{}"),
            });
            write_unmasked_server_frame(&mut sock, OPCODE_TEXT, frame.to_string().as_bytes()).await;

            // Read the http_response frame.
            let resp_text = match read_ws_frame(&mut sock).await.unwrap() {
                WsInbound::Text(t) => t,
                _ => panic!("expected text response frame"),
            };

            // Wait for the auto-sleep frame after idle timeout.
            let saw_sleep = match read_ws_frame(&mut sock).await.unwrap() {
                WsInbound::Text(t) => t.contains("\"sleep\""),
                _ => false,
            };
            let _ = done_tx.send((resp_text, saw_sleep));
        });

        // 3. Create dormant PushRelayHandle and wake it.
        let states = Arc::new(Mutex::new(Vec::new()));
        let states_clone = Arc::clone(&states);
        let mut config = PushRelayConfig::new(
            format!("http://127.0.0.1:{relay_port}"),
            "test-secret".to_owned(),
            local_port,
        );
        config.idle_sleep = Duration::from_millis(200);

        let handle = PushRelayHandle::new_on(
            config,
            tokio::runtime::Handle::current(),
            Arc::new(move |s| states_clone.lock().unwrap().push(s)),
        );
        assert_eq!(handle.state(), PushRelayState::Sleeping);

        handle.wake();
        let (resp_text, saw_sleep) = tokio::time::timeout(Duration::from_secs(5), done_rx)
            .await
            .unwrap()
            .unwrap();

        let parsed: serde_json::Value = serde_json::from_str(&resp_text).unwrap();
        assert_eq!(parsed["type"], "http_response");
        assert_eq!(parsed["id"], "req-1");
        assert_eq!(parsed["status"], 200);
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(parsed["body_b64"].as_str().unwrap())
            .unwrap();
        assert_eq!(decoded, br#"{"ok":true}"#);
        assert!(saw_sleep, "relay client should send sleep frame on idle");

        // Confirm state returned to Sleeping.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(handle.state(), PushRelayState::Sleeping);
    }
}
