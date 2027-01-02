//! The root edition's daemon. It owns its canonical store under `/data/adb/droidbridge`, is the
//! only Runtime host that store ever has, serves MCP itself and answers the frontend App, which
//! only shows and changes this daemon's state.

use crate::{
    ModuleIdentity, ModuleObservation,
    frontend::{self, Handler, error_payload},
    magisk_host::{HostSubmitter, MagiskHost, VERSION_CODE, fixed_property, observe_module},
    recycle::Recycle,
    unix_transport::{bind_abstract, connect_abstract},
    volume_stop::VOLUME_STOP,
};
use contract::{ErrorCode, RuntimeHost, UuidV4};
use domain::DomainError;
use persistence::{
    CanonicalState, FaultFileStore, MaintenanceBlocker, ProcFacts, RuntimeOwner,
    RuntimeResetIntent, StagedIdentity, StagedModule, StateStore, read_boot_id,
};
use runtime::{AgentConnections, ConnectionsConfig};
use serde_json::{Value, json};
use std::{
    ffi::CString,
    fs,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

/// The waits before another activation attempt after a failed one.
const ACTIVATION_DELAYS_SECONDS: [u64; 9] = [1, 2, 4, 8, 16, 30, 60, 120, 300];
/// How long a cleared stranded execution waits for an instance that still holds the live lock.
const STRANDED_CLEAR_WAIT: Duration = Duration::from_secs(20);
const LIVE_LOCK_RELEASE_WAIT: Duration = Duration::from_secs(5);
/// The S-SEC-005 bound on one fault file.
const FAULT_FILE_LIMIT_BYTES: u64 = 65_536;

pub fn main() -> ExitCode {
    // Magisk starts services with umask 0; everything this daemon creates is its own alone.
    unsafe { libc::umask(0o077) };
    match Daemon::discover().and_then(|daemon| Arc::new(daemon).run()) {
        Ok(()) => ExitCode::SUCCESS,
        // The supervisor records only the exit code; the reason goes to the daemon's stderr log.
        Err(error) => {
            eprintln!("droidbridged: exiting: {:?} {}", error.code, error.reason);
            ExitCode::from(1)
        }
    }
}

struct Daemon {
    identity: ModuleIdentity,
    module_root: PathBuf,
    base: PathBuf,
    sdk_int: u32,
    store: Arc<StateStore>,
    recycle: Arc<Recycle>,
    host: Mutex<HostSlot>,
    connections: AgentConnections<HostSubmitter>,
    frontend_connected: AtomicBool,
    /// None once the supervisor could not replace the module: the update then waits for the boot.
    staged: Option<StagedModule>,
}

struct HostSlot {
    host: Option<MagiskHost>,
    observation: Option<ModuleObservation>,
    failure: Option<DomainError>,
    failures: usize,
    retry_at: Instant,
}

impl Daemon {
    fn discover() -> Result<Self, DomainError> {
        let executable = fs::canonicalize(
            std::env::current_exe().map_err(|_| io_error("cannot resolve daemon executable"))?,
        )
        .map_err(|_| io_error("cannot canonicalize daemon executable"))?;
        let module_root = executable
            .parent()
            .and_then(Path::parent)
            .ok_or_else(|| io_error("daemon is outside a module root"))?
            .to_path_buf();
        let identity = build_identity();
        if executable != module_root.join("bin").join("droidbridged")
            || module_root.file_name().and_then(|value| value.to_str()) != Some(identity.module_id)
        {
            return Err(DomainError::new(
                ErrorCode::PermissionDenied,
                "daemon executable is outside its fixed module identity",
            ));
        }
        let sdk_int = fixed_property("ro.build.version.sdk")?
            .parse()
            .ok()
            .filter(|value| (33..=37).contains(value))
            .ok_or_else(|| {
                DomainError::new(
                    ErrorCode::CapabilityUnavailable,
                    "device SDK has no fixed helper",
                )
            })?;
        let base = identity.state_base();
        let store = Arc::new(initialize_store(&base)?);
        let port = if identity.module_id == ModuleIdentity::debug().module_id {
            runtime::MCP_ROOT_DEBUG_PORT
        } else {
            runtime::MCP_ROOT_STABLE_PORT
        };
        let connections = AgentConnections::new(ConnectionsConfig {
            base: base.clone(),
            port,
            product_version: env!("CARGO_PKG_VERSION").to_owned(),
            tunnel_key_seal: None,
            tsnet_binary: Some(module_root.join("bin").join("droidbridge-tsnet")),
            cloudflared: crate::cloudflared::host(module_root.join("bin").join("cloudflared")),
        });
        connections.attach(None);
        Ok(Self {
            identity,
            staged: std::env::var_os(persistence::UPDATE_AT_BOOT)
                .is_none()
                .then(|| StagedModule::of(&module_root))
                .flatten(),
            module_root,
            connections,
            base,
            sdk_int,
            store,
            recycle: Arc::default(),
            host: Mutex::new(HostSlot {
                host: None,
                observation: None,
                failure: None,
                failures: 0,
                retry_at: Instant::now(),
            }),
            frontend_connected: AtomicBool::new(false),
        })
    }

    /// Ends well only to let the supervisor put a staged module version in this one's place.
    fn run(self: Arc<Self>) -> Result<(), DomainError> {
        let mut staged = None;
        let daemon = Arc::downgrade(&self);
        VOLUME_STOP.install(move || {
            let Some(daemon) = daemon.upgrade() else {
                return;
            };
            match daemon.stop_main_screen_agent() {
                Ok(()) => frontend::MAIN_SCREEN_WINDOW.close(),
                Err(error) => eprintln!("droidbridged: not stopped: {}", error.reason),
            }
        });
        // Passive frontend socket listener: 0 wakeups at idle, <0.5 ms connect when app opens.
        self.spawn_frontend_listener();
        // One-shot outbound connect in case the frontend was already open before a live update.
        self.connect_frontend();
        // On-demand NETLINK_ROUTE watcher: only opens the netlink multicast socket while a
        // built-in tunnel or remote access is enabled, yielding 0 idle kernel wakeups otherwise.
        let net_watcher = {
            let daemon_dns = Arc::downgrade(&self);
            let daemon_change = Arc::downgrade(&self);
            Arc::new(crate::network::DefaultInterfaceWatcher::spawn(
                move || {
                    daemon_dns
                        .upgrade()
                        .is_some_and(|daemon| daemon.connections.wants_dns_updates())
                },
                move |interface| {
                    let Some(daemon) = daemon_change.upgrade() else {
                        return;
                    };
                    if daemon.connections.wants_dns_updates() {
                        daemon.connections.update_dns(read_android_dns_servers());
                    }
                    daemon.connections.default_network(interface);
                },
            ))
        };
        {
            let watcher = Arc::clone(&net_watcher);
            self.connections
                .on_network_watch_changed(move |enabled| watcher.set_enabled(enabled));
        }
        // Event-driven inotify watcher on module & staged update paths: 0 wakeups at idle.
        spawn_module_watcher(&self.module_root, Arc::clone(&self.recycle));

        loop {
            let wake_gen = self.recycle.wake_generation();
            let staged_deadline = self.update_ready(&mut staged);
            if staged_deadline.is_some_and(|at| Instant::now() >= at) {
                self.end_host(0);
                return Ok(());
            }
            if self.recycle.due() {
                self.end_host(1);
                return Err(DomainError::new(
                    ErrorCode::IoError,
                    "execution cleanup is unverified; the supervisor restarts the daemon",
                ));
            }
            let host_deadline = self.maintain_host();
            let next_wake = match (staged_deadline, host_deadline) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            self.recycle.wait_until(next_wake, wake_gen);
        }
    }

    fn end_host(&self, exit_code: i32) {
        Recycle::bound_shutdown(exit_code);
        let host = self.slot().host.take();
        self.connections.attach(None);
        if let Some(host) = host {
            host.shutdown();
        }
    }

    /// Returns the instant at which a staged module becomes quiet enough to hand over, or `None`
    /// when no staged update is present.
    fn update_ready(&self, seen: &mut Option<(StagedIdentity, Instant)>) -> Option<Instant> {
        let Some(identity) = self.staged.as_ref().and_then(StagedModule::identity) else {
            *seen = None;
            return None;
        };
        match seen {
            Some((known, since)) if *known == identity => Some(*since + persistence::STAGED_QUIET),
            _ => {
                let now = Instant::now();
                *seen = Some((identity, now));
                Some(now + persistence::STAGED_QUIET)
            }
        }
    }

    /// Activates the host when its retry is due and refreshes runtime facts on demand.
    /// Returns the next deadline requiring a wakeup, or `None` when healthy and idle.
    fn maintain_host(&self) -> Option<Instant> {
        let mut slot = self.slot();
        let now = Instant::now();
        if slot.host.is_none() {
            if now >= slot.retry_at {
                self.activate(&mut slot);
            }
            if slot.host.is_none() {
                return Some(slot.retry_at);
            }
        }
        let observed = observe_module(&self.module_root, &self.identity);
        let module_ready = observed
            .as_ref()
            .is_ok_and(|observation| observation.readiness(&self.identity, VERSION_CODE).is_ok());
        slot.observation = observed.ok();
        if let Some(host) = slot.host.as_mut() {
            if let Err(error) =
                host.refresh_runtime_facts(&self.module_root, self.sdk_int, module_ready)
            {
                eprintln!(
                    "droidbridged: runtime fact refresh failed: {:?} {}",
                    error.code, error.reason
                );
            }
            return host.next_refresh_deadline();
        }
        None
    }

    fn activate(&self, slot: &mut HostSlot) {
        let power_enabled = self.connections.is_power_enabled();
        let activated = (|| {
            let observation = observe_module(&self.module_root, &self.identity)?;
            slot.observation = Some(observation.clone());
            observation.readiness(&self.identity, VERSION_CODE)?;
            if self.base.join("runtime-reset-intent.json").exists() {
                self.finish_recorded_reset()?;
            }
            let owner = self.store.read_owner()?;
            if owner.host != RuntimeHost::MagiskBackend {
                return Err(DomainError::new(
                    ErrorCode::StaleAuthority,
                    "the canonical store belongs to another host",
                ));
            }
            MagiskHost::activate(crate::magisk_host::MagiskActivation {
                store: Arc::clone(&self.store),
                identity: &self.identity,
                module_root: &self.module_root,
                canonical_base: &self.base,
                sdk_int: self.sdk_int,
                owner,
                recycle: Arc::clone(&self.recycle),
                power_enabled,
            })
        })();
        match activated {
            Ok(mut host) => {
                if !power_enabled {
                    host.suspend_for_power_off();
                }
                self.connections.attach(Some(host.submitter()));
                slot.host = Some(host);
                slot.failure = None;
                slot.failures = 0;
                StagedModule::prove(&self.base);
            }
            Err(error) => {
                eprintln!(
                    "droidbridged: Runtime activation failed: {:?} {}",
                    error.code, error.reason
                );
                let delay = ACTIVATION_DELAYS_SECONDS
                    [slot.failures.min(ACTIVATION_DELAYS_SECONDS.len() - 1)];
                slot.failures += 1;
                slot.retry_at = Instant::now() + Duration::from_secs(delay);
                slot.failure = Some(error);
            }
        }
    }

    /// Passively listens on the daemon's abstract socket so the frontend connects immediately on
    /// demand with zero polling wakeups while the app is closed.
    fn spawn_frontend_listener(self: &Arc<Self>) {
        let Ok(listener) = bind_abstract(self.identity.daemon_socket_name) else {
            return;
        };
        let daemon = Arc::clone(self);
        let _ = thread::Builder::new()
            .name("droidbridge-frontend-listen".to_owned())
            .spawn(move || {
                for stream in listener.incoming().flatten() {
                    let daemon = Arc::clone(&daemon);
                    daemon.frontend_connected.store(true, Ordering::Release);
                    let _ = thread::Builder::new()
                        .name("droidbridge-frontend-serve".to_owned())
                        .spawn(move || {
                            let handler: Handler = {
                                let daemon = Arc::clone(&daemon);
                                Arc::new(move |operation, payload| daemon.handle(operation, payload))
                            };
                            if let Err(error) = frontend::serve(stream, &daemon.identity, handler) {
                                eprintln!(
                                    "droidbridged: frontend connection ended: {:?} {}",
                                    error.code, error.reason
                                );
                            }
                            daemon.frontend_connected.store(false, Ordering::Release);
                        });
                }
            });
    }

    /// Connects a frontend that is already listening (e.g. across a live module handover).
    fn connect_frontend(self: &Arc<Self>) {
        if self.frontend_connected.load(Ordering::Acquire) {
            return;
        }
        let Ok(stream) = connect_abstract(self.identity.socket_name) else {
            return;
        };
        self.frontend_connected.store(true, Ordering::Release);
        let daemon = Arc::clone(self);
        thread::spawn(move || {
            let handler: Handler = {
                let daemon = Arc::clone(&daemon);
                Arc::new(move |operation, payload| daemon.handle(operation, payload))
            };
            if let Err(error) = frontend::serve(stream, &daemon.identity, handler) {
                // The only record of a frontend connection that ended or was refused.
                eprintln!(
                    "droidbridged: frontend connection ended: {:?} {}",
                    error.code, error.reason
                );
            }
            daemon.frontend_connected.store(false, Ordering::Release);
        });
    }

    fn handle(&self, operation: &str, payload: &Value) -> Value {
        if let Some(answered) = self.connections.handle(operation, payload) {
            if operation == runtime::STOP_CONTROLS_SET
                && let Some(host) = &self.slot().host
                && let Err(error) = host.submitter().stop_choice_changed()
            {
                return error_payload(&error);
            }
            if operation == runtime::POWER_SET_ENABLED
                && let Some(enabled) = answered.get("enabled").and_then(Value::as_bool)
            {
                self.apply_power_state(enabled);
            }
            return answered;
        }
        let flag = |name: &str| payload.get(name).and_then(Value::as_bool);
        let answered = match operation {
            "status" => Ok(self.status()),
            "submit" => self.submit(payload),
            "stop_main_screen_agent" => self.stop_main_screen_agent().map(|()| json!({})),
            "main_screen_window" => flag("shown")
                .map(|shown| json!({"aside": frontend::MAIN_SCREEN_WINDOW.shown(shown)}))
                .ok_or_else(invalid_payload),
            "main_screen_window_moved" => payload
                .get("move")
                .and_then(Value::as_u64)
                .map(|number| frontend::MAIN_SCREEN_WINDOW.moved(number))
                .map(|()| json!({}))
                .ok_or_else(invalid_payload),
            "diagnostics_snapshot" => Ok(self.diagnostics_snapshot()),
            "maintenance_state" => self.maintenance_state(),
            "fault_files" => Ok(self.fault_files()),
            "reset_runtime_data" => Ok(self.reset_runtime_data()),
            "stranded_executions" => persistence::stranded_execution_count(&self.base)
                .map(|count| json!({"count": count})),
            "clear_stranded_executions" => Ok(self.clear_stranded_executions()),
            _ => Err(DomainError::new(
                ErrorCode::ProtocolIncompatible,
                "unknown frontend operation",
            )),
        };
        answered.unwrap_or_else(|error| error_payload(&error))
    }

    /// Suspends or resumes host helpers and invokes an optional root-owned external power hook
    /// (`/data/adb/droidbridge/on-power.sh <on|off>`) so external tunnels (e.g. ngrok) stop/start
    /// alongside DroidBridge's Home toggle.
    fn apply_power_state(&self, enabled: bool) {
        if let Some(host) = self.slot().host.as_mut() {
            if enabled {
                host.resume_from_power_off();
            } else {
                host.suspend_for_power_off();
            }
        }
        self.recycle.wake();
        run_power_hook_async(enabled);
    }

    fn stop_main_screen_agent(&self) -> Result<(), DomainError> {
        self.slot()
            .host
            .as_ref()
            .map_or(Ok(()), |host| host.submitter().stop_main_screen_agent())
    }

    fn root_provider(&self) -> &'static str {
        match fs::read_to_string(self.module_root.join("root-provider"))
            .unwrap_or_default()
            .trim()
        {
            "magisk" => "magisk",
            "kernelsu" => "kernelsu",
            "apatch" => "apatch",
            _ => "unknown",
        }
    }

    fn status(&self) -> Value {
        let slot = self.slot();
        let mut status = json!({
            "schema_version": 1,
            "module_id": self.identity.module_id,
            "root_provider": self.root_provider(),
            "version_name": env!("CARGO_PKG_VERSION"),
            "version_code": VERSION_CODE,
            "started": slot.host.is_some(),
            "power_enabled": self.connections.is_power_enabled(),
            "updating": self.staged.as_ref().is_some_and(|staged| staged.identity().is_some()),
        });
        if let Some(host) = &slot.host {
            status["runtime_instance_id"] = Value::from(host.instance_id().as_str());
            status["root_guard_ready"] = Value::from(host.guard_ready());
            status["helper_ready"] = Value::from(host.helper_ready());
        }
        if let Some(observation) = &slot.observation {
            status["module_version_code"] = Value::from(observation.module_version_code);
        }
        if let Some(error) = &slot.failure {
            status["start_failure"] = error_payload(error)["error"].clone();
        }
        status
    }

    fn submit(&self, payload: &Value) -> Result<Value, DomainError> {
        let envelope = payload
            .get("envelope")
            .filter(|value| value.is_object())
            .ok_or_else(invalid_payload)?;
        let submitter = self
            .slot()
            .host
            .as_ref()
            .map(MagiskHost::submitter)
            .ok_or_else(|| {
                DomainError::new(
                    ErrorCode::CapabilityUnavailable,
                    "Magisk Runtime is not started",
                )
            })?;
        let encoded = serde_json::to_vec(envelope).map_err(|_| invalid_payload())?;
        let response = submitter.submit_blocking(encoded)?;
        serde_json::from_slice(&response)
            .map_err(|_| io_error("Magisk Runtime response is invalid"))
    }

    /// The Runtime session plus a full status read, as the frontend's diagnostics show them.
    fn diagnostics_snapshot(&self) -> Value {
        let status = self.submit(&json!({"envelope": {
            "protocol_version": 1,
            "request_id": uuid::Uuid::new_v4().hyphenated().to_string(),
            "payload": {"tool": "context", "action": "status", "input": {"detail": "full"}},
        }}));
        let started = self.slot().host.is_some();
        let mut snapshot = json!({
            "schema_version": 1,
            "session": {
                "started": started,
                "host": "magisk_backend",
                "root_provider": self.root_provider(),
            },
        });
        if let Ok(response) = status
            && response.get("outcome").and_then(Value::as_str) == Some("success")
            && let Some(result) = response.get("result")
        {
            snapshot["status"] = result.clone();
        }
        snapshot["tunnel"] = self.connections.tunnel_diagnostics();
        snapshot
    }

    /// The S-SEC-005 fault files as stored, for the frontend's diagnostics export to validate.
    fn fault_files(&self) -> Value {
        let mut files = serde_json::Map::new();
        for role in ["runtime", "host", "supervisor", "maintenance"] {
            let path = self.base.join("diagnostics").join(format!("{role}.json"));
            let read = fs::File::open(&path).and_then(|file| {
                let mut bytes = Vec::new();
                std::io::Read::read_to_end(
                    &mut std::io::Read::take(file, FAULT_FILE_LIMIT_BYTES + 1),
                    &mut bytes,
                )?;
                Ok(bytes)
            });
            let entry = match read {
                Ok(bytes) if bytes.len() as u64 <= FAULT_FILE_LIMIT_BYTES => {
                    match String::from_utf8(bytes) {
                        Ok(content) => json!({"content": content}),
                        Err(_) => json!({"status": "corrupt"}),
                    }
                }
                Ok(_) => json!({"status": "corrupt"}),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    json!({"status": "missing"})
                }
                Err(_) => json!({"status": "unreadable"}),
            };
            files.insert(role.to_owned(), entry);
        }
        Value::Object(files)
    }

    fn maintenance_state(&self) -> Result<Value, DomainError> {
        let blocker = self.store.maintenance_blocker()?;
        let cleanup =
            persistence::guard_cleanup_verified(&self.base, &read_boot_id()?, &ProcFacts)?;
        Ok(json!({
            "schema_version": 1,
            "blocker": blocker.token(),
            "cleanup": if cleanup { "verified" } else { "unverified" },
        }))
    }

    /// Empties the store into a fresh generation of this same host, then starts that host. A
    /// live host is reset only once it holds no work; without one, only a corrupt store or owner
    /// qualifies.
    fn reset_runtime_data(&self) -> Value {
        let mut slot = self.slot();
        let reset = (|| -> Result<(), DomainError> {
            if let Some(host) = slot.host.as_ref() {
                let owner = self.store.read_owner()?;
                host.record_reset_intent(&reset_intent_for(&owner)?)?;
                self.connections.attach(None);
                if let Some(host) = slot.host.take() {
                    host.shutdown();
                }
            } else {
                let cleanup =
                    persistence::guard_cleanup_verified(&self.base, &read_boot_id()?, &ProcFacts)?;
                match self.store.maintenance_blocker()? {
                    MaintenanceBlocker::OwnerCorrupt => {
                        self.store.reset_malformed_owner(
                            new_uuid()?,
                            RuntimeHost::MagiskBackend,
                            cleanup,
                        )?;
                        return Ok(());
                    }
                    MaintenanceBlocker::StoreCorrupt => {
                        let owner = self.store.read_owner()?;
                        self.store.record_corrupt_store_reset_intent(
                            &reset_intent_for(&owner)?,
                            cleanup,
                        )?;
                    }
                    MaintenanceBlocker::None
                        if !self.base.join("runtime-reset-intent.json").exists() =>
                    {
                        return Err(DomainError::new(
                            ErrorCode::HostTransitionPending,
                            "reset needs the started Runtime or a corrupt store",
                        ));
                    }
                    MaintenanceBlocker::None => {}
                }
            }
            self.finish_recorded_reset()
        })();
        if let Err(error) = reset {
            return error_payload(&error);
        }
        let remote = self.connections.clear_for_reset();
        slot.failures = 0;
        self.activate(&mut slot);
        match &slot.failure {
            // Remote access and the activity log are Runtime data too: a reset that could not clear
            // them did not finish.
            None if remote.get("error").is_some() => remote,
            None => json!({"reset": true}),
            Some(error) => error_payload(error),
        }
    }

    /// Carries a recorded reset through. It stays recorded until everything that belongs to it is
    /// gone, remote access included, so an interrupted one goes on at the next activation.
    fn finish_recorded_reset(&self) -> Result<(), DomainError> {
        await_live_lock_release(&self.base)?;
        let cleanup =
            persistence::guard_cleanup_verified(&self.base, &read_boot_id()?, &ProcFacts)?;
        if self.connections.clear_for_reset().get("error").is_some() {
            return Err(DomainError::new(
                ErrorCode::IoError,
                "remote access or the activity log was not cleared",
            ));
        }
        self.store.recover_confirmed_reset(cleanup).map(|_| ())
    }

    /// Settles the executions a lost instance left running, which keep this host from starting,
    /// then starts it. Refused while the host is started, since its executions are not stranded.
    fn clear_stranded_executions(&self) -> Value {
        let mut slot = self.slot();
        if slot.host.is_some() {
            return error_payload(&DomainError::new(
                ErrorCode::StaleAuthority,
                "the started Runtime owns its executions",
            ));
        }
        let cleared = runtime::AutomationClock::wall(&runtime::BoottimeClock).and_then(
            |(ended_at, now_ms)| {
                persistence::clear_stranded_executions(
                    &self.base,
                    &ended_at,
                    now_ms,
                    STRANDED_CLEAR_WAIT,
                )
            },
        );
        match cleared {
            Ok(cleared) => {
                slot.failures = 0;
                self.activate(&mut slot);
                json!({"cleared": cleared})
            }
            Err(error) => error_payload(&error),
        }
    }

    fn slot(&self) -> MutexGuard<'_, HostSlot> {
        self.host.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Creates the daemon's root-only state directory and, on first start, a store this host owns.
fn initialize_store(base: &Path) -> Result<StateStore, DomainError> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(base)
        .map_err(|error| {
            DomainError::os(
                ErrorCode::IoError,
                "cannot create the state directory",
                &error,
            )
        })?;
    fs::set_permissions(base, fs::Permissions::from_mode(0o700)).map_err(|error| {
        DomainError::os(
            ErrorCode::IoError,
            "cannot protect the state directory",
            &error,
        )
    })?;
    let store = StateStore::new(base.to_path_buf());
    if !base.join("runtime-owner.json").exists() && !base.join("runtime-state.json").exists() {
        store.initialize(
            &RuntimeOwner {
                schema_version: 1,
                runtime_epoch: new_uuid()?,
                host: RuntimeHost::MagiskBackend,
                host_generation: 1,
            },
            &CanonicalState::default(),
        )?;
    }
    FaultFileStore::initialize_all_by_apk(base)?;
    Ok(store)
}

fn reset_intent_for(owner: &RuntimeOwner) -> Result<RuntimeResetIntent, DomainError> {
    Ok(RuntimeResetIntent {
        schema_version: 1,
        reset_id: new_uuid()?,
        runtime_epoch: owner.runtime_epoch.clone(),
        source_host_generation: owner.host_generation,
        target_host: owner.host,
        target_host_generation: owner.host_generation.checked_add(1).ok_or_else(|| {
            DomainError::new(ErrorCode::ResourceLimit, "host generation exhausted")
        })?,
    })
}

/// Waits a bounded time for the released instance's live lock, so a lingering reference fails the
/// reset explicitly, leaving its intent for the next attempt.
fn await_live_lock_release(base: &Path) -> Result<(), DomainError> {
    let deadline = Instant::now() + LIVE_LOCK_RELEASE_WAIT;
    loop {
        if persistence::FileLock::try_acquire(&base.join("runtime-live.lock"))?.is_some() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(DomainError::new(
                ErrorCode::IoError,
                "the released Runtime instance still holds the live lock",
            ));
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn new_uuid() -> Result<UuidV4, DomainError> {
    UuidV4::parse(uuid::Uuid::new_v4().hyphenated().to_string())
        .map_err(|_| DomainError::new(ErrorCode::InternalError, "UUID generation failed"))
}

fn invalid_payload() -> DomainError {
    DomainError::invalid("invalid frontend request payload")
}

fn read_android_dns_servers() -> Vec<String> {
    let mut servers = Vec::new();
    for key in ["net.dns1", "net.dns2", "net.dns3", "net.dns4"] {
        if let Ok(value) = fixed_property(key) {
            let trimmed = value.trim();
            if !trimmed.is_empty() && !servers.iter().any(|s| s == trimmed) {
                servers.push(trimmed.to_owned());
            }
        }
    }
    servers
}

/// Watches the module directory and Magisk's staged-update parent directory via `inotify` so
/// disable/remove flags and module updates wake the daemon main loop immediately with 0 idle polls
/// and zero wakeups from unrelated Magisk modules or runtime sockets.
fn spawn_module_watcher(module_root: &Path, recycle: Arc<Recycle>) {
    let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC) };
    if fd < 0 {
        return;
    }
    let mask = libc::IN_CREATE
        | libc::IN_DELETE
        | libc::IN_MOVED_FROM
        | libc::IN_MOVED_TO
        | libc::IN_CLOSE_WRITE
        | libc::IN_DELETE_SELF
        | libc::IN_MOVE_SELF;
    let mut add_watch = |path: &Path| -> Option<i32> {
        let c_path = CString::new(path.as_os_str().as_encoded_bytes()).ok()?;
        let wd = unsafe { libc::inotify_add_watch(fd, c_path.as_ptr(), mask) };
        (wd >= 0).then_some(wd)
    };
    let module_wd = add_watch(module_root);
    let parent_wd = module_root.parent().and_then(&mut add_watch);
    let update_dir = Path::new("/data/adb/modules_update");
    let update_parent_wd = add_watch(update_dir);
    let update_self_wd = module_root
        .file_name()
        .and_then(|name| add_watch(&update_dir.join(name)));
    if module_wd.is_none()
        && parent_wd.is_none()
        && update_parent_wd.is_none()
        && update_self_wd.is_none()
    {
        unsafe { libc::close(fd) };
        return;
    }
    let watches = ModuleWatches {
        module_wd,
        parent_wd,
        update_parent_wd,
        update_self_wd,
    };
    let _ = thread::Builder::new()
        .name("droidbridge-module-watch".to_owned())
        .spawn(move || {
            let mut buffer = [0u8; 4096];
            loop {
                let n = unsafe { libc::read(fd, buffer.as_mut_ptr().cast(), buffer.len()) };
                if n > 0 {
                    if inotify_batch_relevant(&buffer[..n as usize], &watches) {
                        recycle.wake();
                    }
                } else if n < 0 {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    break;
                } else {
                    break;
                }
            }
            unsafe { libc::close(fd) };
        });
}

struct ModuleWatches {
    module_wd: Option<i32>,
    parent_wd: Option<i32>,
    update_parent_wd: Option<i32>,
    update_self_wd: Option<i32>,
}

fn inotify_batch_relevant(bytes: &[u8], watches: &ModuleWatches) -> bool {
    let header_len = std::mem::size_of::<libc::inotify_event>();
    let mut offset = 0usize;
    while offset + header_len <= bytes.len() {
        let event = unsafe {
            std::ptr::read_unaligned(bytes[offset..].as_ptr().cast::<libc::inotify_event>())
        };
        let name_len = event.len as usize;
        let next = offset.saturating_add(header_len).saturating_add(name_len);
        if next > bytes.len() {
            return true;
        }
        let name_bytes = &bytes[offset + header_len..next];
        let name_end = name_bytes
            .iter()
            .position(|&byte| byte == 0)
            .unwrap_or(name_bytes.len());
        let name = std::str::from_utf8(&name_bytes[..name_end]).ok();
        if inotify_event_relevant(event.wd, event.mask, name, watches) {
            return true;
        }
        offset = next;
    }
    false
}

fn inotify_event_relevant(wd: i32, mask: u32, name: Option<&str>, watches: &ModuleWatches) -> bool {
    if mask & (libc::IN_Q_OVERFLOW | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF) != 0 {
        return true;
    }
    if watches.module_wd == Some(wd) {
        return matches!(
            name,
            Some("disable" | "remove" | "update" | "module.prop") | None
        );
    }
    if watches.parent_wd == Some(wd) || watches.update_parent_wd == Some(wd) {
        return matches!(name, Some("droidbridge" | "droidbridge_debug"));
    }
    watches.update_self_wd == Some(wd)
}

/// Runs `/data/adb/droidbridge/on-power.sh <on|off>` asynchronously if installed and safely owned
/// by root (`uid == 0`, not group- or world-writable). This lets users wire external tunnels such
/// as `ngrok-ctl.sh` directly to the Home master power toggle.
fn run_power_hook_async(enabled: bool) {
    use std::os::unix::fs::MetadataExt;
    const POWER_HOOK: &str = "/data/adb/droidbridge/on-power.sh";
    let path = Path::new(POWER_HOOK);
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if !meta.file_type().is_file() || meta.uid() != 0 || (meta.mode() & 0o022) != 0 {
        return;
    }
    let arg = if enabled { "on" } else { "off" };
    let _ = thread::Builder::new()
        .name("droidbridge-power-hook".to_owned())
        .spawn(move || {
            let _ = std::process::Command::new("/system/bin/sh")
                .arg(POWER_HOOK)
                .arg(arg)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status();
        });
}

const fn io_error(reason: &'static str) -> DomainError {
    DomainError::new(ErrorCode::IoError, reason)
}

#[cfg(feature = "debug-module")]
pub(crate) const fn build_identity() -> ModuleIdentity {
    ModuleIdentity::debug()
}

#[cfg(not(feature = "debug-module"))]
pub(crate) const fn build_identity() -> ModuleIdentity {
    ModuleIdentity::stable()
}

#[cfg(test)]
mod tests {
    use super::{ModuleWatches, inotify_event_relevant};

    #[test]
    fn inotify_filter_ignores_unrelated_files_and_modules() {
        let watches = ModuleWatches {
            module_wd: Some(1),
            parent_wd: Some(2),
            update_parent_wd: Some(3),
            update_self_wd: Some(4),
        };
        assert!(inotify_event_relevant(1, libc::IN_CREATE, Some("disable"), &watches));
        assert!(inotify_event_relevant(1, libc::IN_DELETE, Some("remove"), &watches));
        assert!(inotify_event_relevant(1, libc::IN_CLOSE_WRITE, Some("module.prop"), &watches));
        assert!(!inotify_event_relevant(1, libc::IN_CREATE, Some("run"), &watches));
        assert!(!inotify_event_relevant(1, libc::IN_CLOSE_WRITE, Some("other.txt"), &watches));

        assert!(inotify_event_relevant(2, libc::IN_CREATE, Some("droidbridge_debug"), &watches));
        assert!(!inotify_event_relevant(2, libc::IN_CREATE, Some("zygisk_other"), &watches));
        assert!(!inotify_event_relevant(3, libc::IN_CREATE, Some("unrelated_mod"), &watches));
        assert!(inotify_event_relevant(3, libc::IN_CREATE, Some("droidbridge"), &watches));
        assert!(inotify_event_relevant(4, libc::IN_CLOSE_WRITE, Some("module.prop"), &watches));
        assert!(inotify_event_relevant(99, libc::IN_Q_OVERFLOW, None, &watches));
    }
}
