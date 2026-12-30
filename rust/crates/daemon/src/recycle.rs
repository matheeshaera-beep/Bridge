use crate::{magisk_guard_recovery::terminate_orphaned_groups, magisk_host::new_uuid};
use contract::UuidV4;
use domain::DomainError;
use persistence::{
    GuardProofDirectory, GuardRecoveryPlan, LifetimeLease, ProcFacts, StateStore,
    build_guard_recovery_plan,
};
use runtime::ApkCapabilityPort;
use std::{
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

/// How long a requested recycle waits before the main loop exits, so the settlement that
/// requested it commits and answers first.
const SETTLE_WINDOW: Duration = Duration::from_secs(2);

/// The bound on the orderly shutdown of a recycling daemon; work that outlives it is ended by
/// the exit, and the guards' lifetime pipes turn that into owner-lost cleanup.
const SHUTDOWN_BOUND: Duration = Duration::from_secs(10);

/// Initial and maximum intervals for watching unresolved guard proofs.
const WATCH_POLL_INITIAL: Duration = Duration::from_secs(1);
const WATCH_POLL_MAX: Duration = Duration::from_secs(30);

/// This daemon's decision to replace itself, plus event-driven wakeups for the daemon main loop.
/// An execution whose cleanup it cannot prove leaves the instance unable to admit work again,
/// so it exits and the supervisor starts a fresh one, whose startup recovery reads the guard
/// proofs the exit let settle.
#[derive(Default)]
pub(crate) struct Recycle {
    state: Mutex<RecycleInner>,
    wake: Condvar,
}

#[derive(Default)]
struct RecycleInner {
    phase: State,
    wake_generation: u64,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum State {
    #[default]
    Serving,
    Settling,
    Due,
}

impl Recycle {
    pub(crate) fn request(self: &Arc<Self>) {
        {
            let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if inner.phase != State::Serving {
                return;
            }
            inner.phase = State::Settling;
        }
        let recycle = Arc::clone(self);
        thread::spawn(move || {
            thread::sleep(SETTLE_WINDOW);
            {
                let mut inner = recycle.state.lock().unwrap_or_else(PoisonError::into_inner);
                inner.phase = State::Due;
                inner.wake_generation = inner.wake_generation.wrapping_add(1);
            }
            recycle.wake.notify_all();
        });
    }

    /// Wakes the daemon main loop immediately for an event (helper exit, module change, power toggle).
    pub(crate) fn wake(&self) {
        let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        inner.wake_generation = inner.wake_generation.wrapping_add(1);
        self.wake.notify_all();
    }

    pub(crate) fn wake_generation(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .wake_generation
    }

    pub(crate) fn due(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .phase
            == State::Due
    }

    /// Sleeps at most [duration], returning early once a requested recycle is due.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn sleep(&self, duration: Duration) {
        let inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = self
            .wake
            .wait_timeout_while(inner, duration, |inner| inner.phase != State::Due);
    }

    /// Waits with zero periodic wakeups until `deadline` (or indefinitely if `None`), returning
    /// early if `wake()` or `request()` fired since `seen_generation`.
    pub(crate) fn wait_until(&self, deadline: Option<Instant>, seen_generation: u64) {
        let inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let should_wait =
            |inner: &mut RecycleInner| inner.phase != State::Due && inner.wake_generation == seen_generation;
        match deadline {
            None => {
                drop(self.wake.wait_while(inner, should_wait));
            }
            Some(at) => {
                let remaining = at.saturating_duration_since(Instant::now());
                if !remaining.is_zero() {
                    let _ = self.wake.wait_timeout_while(inner, remaining, should_wait);
                }
            }
        }
    }

    /// Bounds the orderly shutdown that follows: the process exits once it is done or, with
    /// [exit_code], once [SHUTDOWN_BOUND] has passed.
    pub(crate) fn bound_shutdown(exit_code: i32) {
        thread::spawn(move || {
            thread::sleep(SHUTDOWN_BOUND);
            eprintln!("droidbridged: shutdown exceeded its bound; exiting");
            std::process::exit(exit_code);
        });
    }
}

/// Resolves this instance's lost readiness from the guard proofs alone (S-EXEC-001). It reads
/// them exactly as a fresh instance's startup recovery would: once that recovery would be clean,
/// this instance is replaced. Until then readiness says whether every unproven guard is still
/// alive to write its verdict, or whether one died without it; such an execution is proven clean
/// once the process group its guard recorded is empty, which this watch hastens where it can.
#[derive(Clone)]
pub(crate) struct CleanupWatch {
    store: Arc<StateStore>,
    lease: Arc<LifetimeLease>,
    canonical_base: PathBuf,
    boot_id: UuidV4,
    capabilities: ApkCapabilityPort,
    recycle: Arc<Recycle>,
    watching: Arc<AtomicBool>,
}

impl CleanupWatch {
    pub(crate) fn new(
        store: Arc<StateStore>,
        lease: Arc<LifetimeLease>,
        canonical_base: PathBuf,
        boot_id: UuidV4,
        capabilities: ApkCapabilityPort,
        recycle: Arc<Recycle>,
    ) -> Self {
        Self {
            store,
            lease,
            canonical_base,
            boot_id,
            capabilities,
            recycle,
            watching: Arc::default(),
        }
    }

    /// Withdraws readiness under the reason the proofs support now and keeps reading them.
    pub(crate) fn start(&self) -> Result<(), DomainError> {
        self.capabilities
            .withdraw_readiness_as(reason(self.fresh_plan().as_ref()))?;
        if self.watching.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let watch = self.clone();
        thread::spawn(move || {
            let mut delay = WATCH_POLL_INITIAL;
            loop {
                let plan = watch.fresh_plan();
                if plan
                    .as_ref()
                    .is_some_and(GuardRecoveryPlan::guards_are_clean)
                {
                    watch.recycle.request();
                    return;
                }
                if let Some(plan) = plan.as_ref() {
                    terminate_orphaned_groups(plan);
                }
                let _ = watch
                    .capabilities
                    .withdraw_readiness_as(reason(plan.as_ref()));
                thread::sleep(delay);
                delay = (delay * 2).min(WATCH_POLL_MAX);
            }
        });
        Ok(())
    }

    /// Whether the readiness of this instance now follows the guard proofs.
    pub(crate) fn active(&self) -> bool {
        self.watching.load(Ordering::Acquire)
    }

    /// The startup recovery plan of an instance that does not exist yet, so every proof is read
    /// as one a replacement would inherit.
    fn fresh_plan(&self) -> Option<GuardRecoveryPlan> {
        let state = self.store.load(&self.lease).ok()?;
        build_guard_recovery_plan(
            &state,
            &new_uuid().ok()?,
            &self.boot_id,
            &GuardProofDirectory::new(&self.canonical_base),
            &ProcFacts,
        )
        .ok()
    }
}

fn reason(plan: Option<&GuardRecoveryPlan>) -> &'static str {
    if plan.is_some_and(GuardRecoveryPlan::may_settle) {
        "EXECUTOR_RECOVERING"
    } else {
        "CLEANUP_UNVERIFIED"
    }
}

#[cfg(test)]
mod tests {
    use super::Recycle;
    use std::{
        sync::Arc,
        time::{Duration, Instant},
    };

    #[test]
    fn a_request_becomes_due_after_the_settle_window_and_wakes_a_sleeping_loop() {
        let recycle = Arc::new(Recycle::default());
        recycle.request();
        recycle.request();
        assert!(!recycle.due());
        let started = Instant::now();
        recycle.sleep(Duration::from_secs(30));
        assert!(recycle.due());
        assert!(started.elapsed() >= Duration::from_secs(2));
        assert!(started.elapsed() < Duration::from_secs(10));
    }
}
