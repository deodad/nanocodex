use super::diagnostics::{CompletionError, CompletionErrorCode};
use super::durable::{self, RestoreReport, SubagentStore};
use super::{
    capacity::{Capacity, TurnCapacity, Waiter},
    harness::{self, HarnessHandle},
    message::MessageThreads,
    model::{
        AgentContext, AgentDescriptor, AgentId, AgentMessage, AgentMessageUpdate, AgentStatus,
        AgentThread, AgentUpdate, MessageDeliveryState, MessageDisposition, MessageId,
        MessagePriority, MessagePurpose, MessageSender, ScopedAgentUpdate, SubagentRuntimeId,
        ThreadId,
    },
    platform::{self, Task, timeout_at},
    task_tree::TaskTree,
};
use nanocode_agent_core::usage::{UsdAmount, usd_number};
use nanocode_agent_core::{
    Agent, AgentEvents, AgentHandle, AgentUsage, ExecutionPolicyDisposition, ModelSelection,
    NanocodeError, PromptRoute, ReasoningMode, Result as AgentResult, SessionCheckpoint,
    SteerReceiptStatus, Thinking, TurnResult, TurnUsage, WeakAgent,
    events::{AgentEventKind, RunStatus},
};
use nanocode_durability_core::StoreError;
use nanocode_platform::Instant;
use nanocode_schema::Validator;
use nanocode_sync::{Atom, Signal};
use nanocode_sync::{mpsc, oneshot, watch};
use nanocode_tool_contracts::ToolReceipt;
use nanocode_trace::Instrument;
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    fmt::Write as _,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    time::Duration,
};

#[cfg(not(target_family = "wasm"))]
pub(crate) type RegistryFuture<'a, T> = nanocode_sync::future::BoxFuture<'a, T>;

#[cfg(target_family = "wasm")]
pub(crate) type RegistryFuture<'a, T> = nanocode_sync::future::LocalBoxFuture<'a, T>;

pub type ProvidersLoader = Arc<dyn Fn() -> RegistryFuture<'static, ()> + Send + Sync>;

mod activity;
mod completion;
mod delivery;
mod focus;
mod journal;
mod lifecycle;
mod restore;
pub use restore::resumable_sessions;

pub use activity::{Restoration, SubagentActivity};
pub use completion::{RunningSubagents, SubagentCompletion};

type AgentMap<V> = nanocode_sync::Map<(String, AgentId), V>;

type MissingRuntime = (
    AgentId,
    Option<AgentId>,
    String,
    Option<SessionCheckpoint>,
    Option<Arc<str>>,
    Arc<Value>,
    String,
    Option<UsdAmount>,
    bool,
);

pub(super) enum Residency {
    Detached,
    Resident(HarnessHandle),
    Evicted,
}

#[derive(Clone)]
pub(super) enum StoredRuntime {
    None,
    Checkpoint(Box<SessionCheckpoint>),
    Journaled,
    Unstarted(Arc<durable::Unstarted>),
}

impl StoredRuntime {
    pub(super) const fn recoverable(&self) -> bool {
        !matches!(self, Self::None)
    }

    pub(super) const fn checkpoint(&self) -> Option<&SessionCheckpoint> {
        match self {
            Self::Checkpoint(checkpoint) => Some(checkpoint),
            Self::None | Self::Journaled | Self::Unstarted(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Completion {
    #[default]
    None,
    Pending {
        revision: u64,
        attempt: u32,
    },
    Parked {
        revision: u64,
        attempt: u32,
    },
}

impl Completion {
    pub(super) const fn journaled(revision: Option<u64>, attempt: u32, parked: bool) -> Self {
        match (revision, parked) {
            (None, _) => Self::None,
            (Some(revision), false) => Self::Pending { revision, attempt },
            (Some(revision), true) => Self::Parked { revision, attempt },
        }
    }

    pub(super) const fn revision(self) -> Option<u64> {
        match self {
            Self::None => None,
            Self::Pending { revision, .. } | Self::Parked { revision, .. } => Some(revision),
        }
    }

    pub(super) const fn attempt(self) -> u32 {
        match self {
            Self::None => 0,
            Self::Pending { attempt, .. } | Self::Parked { attempt, .. } => attempt,
        }
    }

    pub(super) const fn parked(self) -> bool {
        matches!(self, Self::Parked { .. })
    }

    pub(super) const fn awaits(self, revision: u64) -> bool {
        matches!(self.revision(), Some(pending) if pending == revision)
    }

    const fn next_attempt(&mut self) {
        match self {
            Self::None => {}
            Self::Pending { attempt, .. } | Self::Parked { attempt, .. } => {
                *attempt = attempt.saturating_add(1);
            }
        }
    }

    const fn park(&mut self) {
        if let Self::Pending { revision, attempt } = *self {
            *self = Self::Parked { revision, attempt };
        }
    }

    const fn unpark(&mut self) -> Option<u64> {
        match *self {
            Self::Parked { revision, attempt } => {
                *self = Self::Pending {
                    revision,
                    attempt: attempt.saturating_add(1),
                };
                Some(revision)
            }
            _ => None,
        }
    }
}

pub(super) struct UnstartedState {
    pub(super) runtime: durable::Unstarted,
    pub(super) start: bool,
    pub(super) usage: AgentUsage,
}

pub(super) struct UnstartedChild {
    pub(super) _claim: Claimed,
    pub(super) descriptor: AgentDescriptor,
    pub(super) parent_session: String,
    pub(super) host_context: Option<Arc<str>>,
    pub(super) output_schema: Arc<Value>,
    pub(super) unstarted: Arc<durable::Unstarted>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum ResidencyClaim {
    #[default]
    Free,
    Starting,
    Moving,
    Pinned(std::num::NonZeroU32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ClaimKind {
    Start,
    Move,
    Pin,
}

impl ResidencyClaim {
    const fn admits(self, kind: ClaimKind) -> bool {
        matches!(
            (self, kind),
            (Self::Free, _) | (Self::Pinned(_), ClaimKind::Pin)
        )
    }

    fn take(&mut self, kind: ClaimKind) {
        assert!(self.admits(kind), "a {kind:?} claim over {self:?}");
        *self = match (*self, kind) {
            (Self::Pinned(holders), ClaimKind::Pin) => Self::Pinned(
                holders
                    .checked_add(1)
                    .expect("residency pins are counted in u32"),
            ),
            (_, ClaimKind::Pin) => Self::Pinned(std::num::NonZeroU32::MIN),
            (_, ClaimKind::Move) => Self::Moving,
            (_, ClaimKind::Start) => Self::Starting,
        };
    }

    fn release(&mut self, kind: ClaimKind) {
        *self = match (*self, kind) {
            (Self::Pinned(holders), ClaimKind::Pin) => {
                std::num::NonZeroU32::new(holders.get() - 1).map_or(Self::Free, Self::Pinned)
            }
            (Self::Moving, ClaimKind::Move) | (Self::Starting, ClaimKind::Start) => Self::Free,
            (claim, kind) => panic!("a {kind:?} claim released from {claim:?}"),
        };
    }
}

pub(super) struct Claimed {
    state: StateMailbox,
    root: String,
    held: Vec<(AgentId, ClaimKind)>,
}

impl Claimed {
    fn pin(mut self, id: AgentId) -> Self {
        let held = std::mem::take(&mut self.held);
        assert!(
            held.iter().any(|(claimed, _)| *claimed == id),
            "agent {id} is pinned only from a claim it holds"
        );
        let root = std::mem::take(&mut self.root);
        let scoped = root.clone();
        self.state.send(move |state| {
            let Some(scope) = state.scopes.get_mut(&scoped) else {
                return;
            };
            for (claimed, kind) in held {
                if let Some(claim) = scope.sessions.claim_mut(&claimed) {
                    claim.release(kind);
                    if claimed == id {
                        claim.take(ClaimKind::Pin);
                    }
                }
            }
            scope.residency_released();
        });
        Self {
            state: self.state.clone(),
            root,
            held: vec![(id, ClaimKind::Pin)],
        }
    }
}

impl Drop for Claimed {
    fn drop(&mut self) {
        if self.held.is_empty() {
            return;
        }
        let root = std::mem::take(&mut self.root);
        let held = std::mem::take(&mut self.held);
        self.state.send(move |state| {
            let Some(scope) = state.scopes.get_mut(&root) else {
                return;
            };
            for (claimed, kind) in held {
                if let Some(claim) = scope.sessions.claim_mut(&claimed) {
                    claim.release(kind);
                }
            }
            scope.residency_released();
        });
    }
}

pub(super) struct ChildSession {
    pub(super) descriptor: AgentDescriptor,

    pub(super) binding_task: String,
    pub(super) host_context: Option<Arc<str>>,
    pub(super) event_task: Option<Task<()>>,
    pub(super) residency: Residency,
    pub(super) harness_task: Option<Task<()>>,
    pub(super) status: AgentStatus,
    pub(super) turn: Option<ActiveTurn>,
    pub(super) output_validator: Arc<Validator>,
    pub(super) output_schema: Arc<Value>,
    pub(super) stored_runtime: StoredRuntime,
    pub(super) next_instruction_revision: u64,
    pub(super) last_output: Option<Value>,
    pub(super) follow_up_output: Option<Value>,
    pub(super) delegated_turn: bool,
    pub(super) last_used: u64,

    pub(super) resume_attempts: u32,

    pub(super) in_flight_calls: Vec<durable::InFlightCall>,

    pub(super) in_flight_omitted: u32,

    pub(super) completion: Completion,

    pub(super) cancelled_revision: Option<u64>,

    pub(super) in_spawning_turn: bool,

    pub(super) settled_revision: Option<u64>,

    pub(super) usage: AgentUsage,

    pub(super) in_flight_progress: durable::OmittedProgress,

    pub(super) hibernated: Option<Hibernated>,

    pub(super) hibernations: u64,

    claim: ResidencyClaim,

    marks: Arc<AgentMarks>,

    changes: Option<watch::Sender<u64>>,

    announce: bool,

    journal_generation: u64,

    pub(super) conversation: bool,

    pub(super) waited: Vec<durable::Waited>,

    pub(super) sent: Vec<durable::Sent>,

    pub(super) spawned: Option<durable::Spawned>,
}

pub(super) struct ActiveTurn {
    pub(super) revision: u64,
    pub(super) stage: TurnStage,
    pub(super) interrupted: bool,
    pub(super) resumed: bool,
    pub(super) reminded: bool,
}

pub(super) enum TurnStage {
    Working,
    Steering,
    Submitted(Value),
}

static JOURNAL_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn next_generation() -> u64 {
    JOURNAL_GENERATION.fetch_add(1, Ordering::Relaxed)
}

#[derive(Default)]
pub(super) struct Sessions {
    sessions: HashMap<AgentId, Box<ChildSession>>,
    changed: HashSet<AgentId>,
    stale: HashSet<AgentId>,
    resident: HashSet<AgentId>,
    idle: BTreeSet<(u64, AgentId)>,
    idle_at: HashMap<AgentId, u64>,
    parked: HashSet<AgentId>,
    active_direct: HashSet<AgentId>,
    spawning: HashSet<AgentId>,
    unsettled: HashSet<AgentId>,
    by_context: HashMap<Arc<str>, HashSet<AgentId>>,
    by_spawn: HashMap<durable::Spawned, AgentId>,
}

impl Sessions {
    pub(super) fn get(&self, id: &AgentId) -> Option<&ChildSession> {
        self.sessions.get(id).map(Box::as_ref)
    }

    pub(super) fn get_mut(&mut self, id: &AgentId) -> Option<&mut ChildSession> {
        let session = self.sessions.get_mut(id)?;
        self.stale.insert(*id);
        session.journal_generation = next_generation();
        if let Some(changes) = &session.changes {
            if changes.receiver_count() > 0 {
                changes.send_modify(|version| *version = version.wrapping_add(1));
            } else {
                session.changes = None;
            }
        }
        self.changed.insert(*id);
        Some(session)
    }

    fn claim_mut(&mut self, id: &AgentId) -> Option<&mut ResidencyClaim> {
        self.sessions.get_mut(id).map(|session| &mut session.claim)
    }

    fn subscribe(&mut self, id: &AgentId) -> Option<watch::Receiver<u64>> {
        let session = self.sessions.get_mut(id)?;
        Some(
            session
                .changes
                .get_or_insert_with(|| watch::Sender::new(0))
                .subscribe(),
        )
    }

    fn insert(&mut self, id: AgentId, mut session: ChildSession) {
        session.journal_generation = next_generation();
        self.changed.insert(id);
        self.stale.insert(id);
        if session.descriptor.parent.is_none()
            && let Some(context) = &session.host_context
        {
            self.by_context
                .entry(Arc::clone(context))
                .or_default()
                .insert(id);
        }
        if let Some(spawned) = &session.spawned {
            self.by_spawn.insert(spawned.clone(), id);
        }
        self.sessions.insert(id, Box::new(session));
    }

    fn spawned_by(&self, spawned: &durable::Spawned) -> Option<AgentId> {
        self.by_spawn.get(spawned).copied()
    }

    fn remove(&mut self, id: &AgentId) -> Option<Box<ChildSession>> {
        let session = self.sessions.remove(id)?;
        self.changed.remove(id);
        self.stale.remove(id);
        self.resident.remove(id);
        if let Some(at) = self.idle_at.remove(id) {
            self.idle.remove(&(at, *id));
        }
        self.parked.remove(id);
        self.active_direct.remove(id);
        self.spawning.remove(id);
        self.unsettled.remove(id);
        if let Some(context) = &session.host_context
            && let Some(children) = self.by_context.get_mut(context)
        {
            children.remove(id);
            if children.is_empty() {
                self.by_context.remove(context);
            }
        }
        Some(session)
    }

    fn insert_stored(&mut self, id: AgentId, session: ChildSession) -> u64 {
        self.insert(id, session);
        self.changed.remove(&id);
        self.sessions
            .get(&id)
            .map_or(0, |session| session.journal_generation)
    }

    fn take_changed(&mut self) -> HashSet<AgentId> {
        std::mem::take(&mut self.changed)
    }

    fn settled(&self, leaf: u64) -> bool {
        durable::leaf_ids(leaf).all(|id| self.get(&id).is_some_and(ChildSession::settled))
    }

    fn refresh(&mut self) {
        for id in std::mem::take(&mut self.stale) {
            let Some(session) = self.sessions.get(&id) else {
                continue;
            };
            if session.completion.parked() {
                self.parked.insert(id);
            } else {
                self.parked.remove(&id);
            }
            if session.descriptor.parent.is_none() && session.status.is_active() {
                self.active_direct.insert(id);
            } else {
                self.active_direct.remove(&id);
            }
            if session.descriptor.parent.is_none() && session.in_spawning_turn {
                self.spawning.insert(id);
            } else {
                self.spawning.remove(&id);
            }
            if session.unsettled() {
                self.unsettled.insert(id);
            } else {
                self.unsettled.remove(&id);
            }
            let resident = session.harness().is_some();
            if resident {
                self.resident.insert(id);
            } else {
                self.resident.remove(&id);
            }
            let idle = resident
                && !session.active()
                && !matches!(session.status, AgentStatus::Pending)
                && session.status.can_start_turn();
            let at = idle.then_some(session.last_used);
            let previous = match at {
                Some(at) => self.idle_at.insert(id, at),
                None => self.idle_at.remove(&id),
            };
            if previous != at {
                if let Some(previous) = previous {
                    self.idle.remove(&(previous, id));
                }
                if let Some(at) = at {
                    self.idle.insert((at, id));
                }
            }
        }
    }

    fn any_parked(&mut self) -> bool {
        self.refresh();
        !self.parked.is_empty()
    }

    fn any_active_direct(&mut self) -> bool {
        self.refresh();
        !self.active_direct.is_empty()
    }

    fn parked_ids(&mut self) -> Vec<AgentId> {
        self.refresh();
        let mut ids = self.parked.iter().copied().collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    fn active_direct_ids(&mut self) -> Vec<AgentId> {
        self.refresh();
        self.active_direct.iter().copied().collect()
    }

    fn spawned_in(&mut self, contexts: &[&str]) -> Vec<AgentId> {
        self.refresh();
        let mut ids = self.spawning.iter().copied().collect::<HashSet<_>>();
        for context in contexts {
            ids.extend(self.by_context.get(*context).into_iter().flatten().copied());
        }
        ids.into_iter().collect()
    }

    fn holds_root_watch(&mut self) -> bool {
        self.refresh();
        !self.parked.is_empty() || !self.active_direct.is_empty()
    }

    fn quiescent(&mut self) -> bool {
        self.refresh();
        self.unsettled.is_empty()
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &AgentId> {
        self.sessions.keys()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (AgentId, &ChildSession)> {
        self.sessions
            .iter()
            .map(|(id, session)| (*id, session.as_ref()))
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &ChildSession> {
        self.sessions.values().map(Box::as_ref)
    }

    fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }
}

impl std::ops::Index<&AgentId> for Sessions {
    type Output = ChildSession;

    fn index(&self, id: &AgentId) -> &ChildSession {
        &self.sessions[id]
    }
}

pub(super) struct OutputContract {
    validator: Arc<Validator>,
    schema: String,
    value: Arc<Value>,
}

type CompiledContract = (std::sync::Weak<Validator>, std::sync::Weak<Value>);

impl OutputContract {
    pub(super) fn into_schema(self) -> String {
        self.schema
    }

    pub(super) fn compile(schema: &Value) -> std::io::Result<Self> {
        static COMPILED: std::sync::OnceLock<Atom<HashMap<String, CompiledContract>>> =
            std::sync::OnceLock::new();
        let rendered = serde_json::to_string(schema)
            .map_err(|error| std::io::Error::other(format!("could not render schema: {error}")))?;
        let compiled = COMPILED.get_or_init(Atom::default);
        if let Some((validator, value)) = compiled.read(|compiled| {
            let (validator, value) = compiled.get(&rendered)?;
            Some((validator.upgrade()?, value.upgrade()?))
        }) {
            return Ok(Self {
                validator,
                schema: rendered,
                value,
            });
        }
        let validator =
            Arc::new(nanocode_schema::validator_for(schema).map_err(|error| {
                std::io::Error::other(format!("invalid output_schema: {error}"))
            })?);
        let value = Arc::new(schema.clone());
        compiled.update(|compiled| {
            compiled.retain(|_, (validator, value)| {
                validator.strong_count() > 0 && value.strong_count() > 0
            });
            compiled.insert(
                rendered.clone(),
                (Arc::downgrade(&validator), Arc::downgrade(&value)),
            );
        });
        Ok(Self {
            validator,
            schema: rendered,
            value,
        })
    }
}

pub const COMPLETION_INSTRUCTIONS_LEAD: &str = "Before finishing, call `submit_result`";

pub(super) fn completion_instructions(schema: &str) -> String {
    format!(
        "{COMPLETION_INSTRUCTIONS_LEAD} with `{{ output: ... }}` and a JSON value \
         matching the output schema below. Pass objects and arrays directly as JSON values. Use the callable entry in your actual tool catalog; \
         do not assume a Code Mode binding exists unless that catalog exposes it. \
         If validation rejects the value, correct it and retry. If the result is superseded, \
         incorporate the pending instructions and submit an updated result without repeating \
         completed task side effects. Finish after acceptance. A turn that ends without an \
         accepted result fails.\n\nOutput schema:\n{schema}"
    )
}

pub(super) fn completion_reminder() -> String {
    format!(
        "{COMPLETION_INSTRUCTIONS_LEAD} with output matching the output schema from your \
         assignment."
    )
}

pub(super) fn follow_up_reminder() -> String {
    format!(
        "{COMPLETION_INSTRUCTIONS_LEAD} again only if this changes your result; otherwise your \
         accepted result stands, so finish with a brief final assistant message."
    )
}

pub(super) struct StartedTurn {
    pub(super) revision: u64,
    pub(super) keeps_result: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SubmissionOutcome {
    Accepted { decoded_json_text: bool },
    Superseded,
}

#[derive(Clone)]
struct RestoredWork {
    messages: Vec<AgentMessage>,
    unstarted: Vec<AgentId>,
}

#[derive(Clone)]
enum RestorationState {
    Loading,
    Resuming,
    Ready,
    Failed(String),
}

type RestorationOutcome = watch::Receiver<RestorationState>;

type PendingFacts = (AgentHandle, Arc<watch::Sender<RestorationState>>);

type Reply = Box<dyn std::any::Any + Send>;
type Job = Box<dyn FnOnce(&mut RegistryState) -> Reply + Send>;

#[derive(Clone, Default)]
struct StateMailbox(nanocode_sync::Mailbox<RegistryState>);

impl StateMailbox {
    fn send(&self, job: impl FnOnce(&mut RegistryState) + Send + 'static) {
        self.0.send(job);
    }

    fn call<R, F>(&self, job: F) -> impl Future<Output = R> + Send + use<R, F>
    where
        R: Send + 'static,
        F: FnOnce(&mut RegistryState) -> R + Send + 'static,
    {
        replied(self.ask(Box::new(move |state| -> Reply { Box::new(job(state)) })))
    }

    fn ask(&self, job: Job) -> impl Future<Output = Reply> + Send + use<> {
        self.0.call(job)
    }
}

async fn replied<R: 'static>(reply: impl Future<Output = Reply>) -> R {
    match reply.await.downcast::<R>() {
        Ok(output) => *output,
        Err(_) => unreachable!("a registry job replies with its own type"),
    }
}

pub struct Registry {
    session_handles: Atom<nanocode_sync::Map<String, AgentHandle>>,
    roots: Atom<nanocode_sync::Map<String, String>>,
    spawn_router: Atom<Option<Arc<dyn crate::SpawnRouter>>>,
    providers_loader: Atom<Option<ProvidersLoader>>,
    id: SubagentRuntimeId,
    state: StateMailbox,
    pub(super) updates: mpsc::UnboundedSender<ScopedAgentUpdate>,
    revision: watch::Sender<u64>,
    capacity: Capacity,
    queue_spawns: AtomicBool,
    unstarted: mpsc::UnboundedSender<(Arc<str>, AgentId)>,
    unstarted_queue: nanocode_sync::Slot<mpsc::UnboundedReceiver<(Arc<str>, AgentId)>>,
    max_resident: AtomicUsize,

    max_resident_explicit: std::sync::atomic::AtomicBool,

    hibernation: AtomicBool,
    scope_locks: Atom<HashMap<String, Arc<ScopeLocks>>>,
    store: Atom<Option<Arc<dyn SubagentStore>>>,

    journals: Atom<nanocode_sync::Map<String, Arc<dyn SubagentStore>>>,

    claims: Atom<JournalClaims>,

    journal_writer: std::sync::atomic::AtomicBool,

    journal_writers: Atom<HashMap<String, mpsc::UnboundedSender<JournalRequest>>>,

    steer_watchers: Atom<HashMap<String, mpsc::UnboundedSender<SteerWatch>>>,
    checkpoints: Atom<AgentMap<durable::JournalCheckpoint>>,

    checkpoint_changes: Atom<nanocode_sync::Map<String, nanocode_sync::OrdSet<AgentId>>>,

    pending_resume: Atom<nanocode_sync::Map<String, nanocode_sync::OrdSet<AgentId>>>,

    manual_resume: std::sync::atomic::AtomicBool,

    deferred_restore: AtomicBool,

    pending_restores: Atom<HashMap<String, Arc<watch::Sender<RestorationState>>>>,

    gate_facts: Atom<Option<Arc<crate::facts::Host>>>,

    remote_reruns: AtomicBool,

    pending_facts: Atom<HashMap<String, PendingFacts>>,

    journal_version: std::sync::atomic::AtomicU32,

    deferred_resume: Atom<nanocode_sync::Map<String, nanocode_sync::OrdSet<AgentId>>>,

    deferred_work: Atom<nanocode_sync::Map<String, RestoredWork>>,

    wait_reported: Atom<AgentMap<WaitReport>>,

    idle_waits: Atom<HashMap<String, (Vec<AgentId>, u32)>>,

    this: std::sync::OnceLock<Weak<Self>>,

    completion_retries: Atom<AgentMap<(u32, bool)>>,
    completion_batches: Atom<nanocode_sync::Map<String, mpsc::UnboundedSender<(AgentId, u64)>>>,
    completion_routes: Atom<AgentMap<u64>>,
    completion_wakes: Atom<HashMap<String, (Instant, Instant)>>,
    result_readers: Atom<AgentMap<Readers>>,
    root_watches: Atom<HashSet<String>>,
    running_roots: Atom<HashSet<String>>,

    parent_resolver: Atom<Option<ParentResolver>>,
    coordination: Atom<Option<Arc<dyn crate::coordination::Coordination>>>,

    session_released: Atom<Option<SessionReleased>>,
    pending_turns: Atom<Option<PendingTurnResolver>>,
    remote_reattach: Atom<Option<RemoteReattachResolver>>,

    pub(super) spawn_policy: Atom<crate::SpawnPolicy>,
}

#[derive(Clone, Default)]
struct JournalClaims {
    restored: nanocode_sync::Map<String, RestorationOutcome>,
    reserved: nanocode_sync::Map<String, nanocode_agent_core::backend::ChildJournal>,
    facts: nanocode_sync::Map<String, ()>,
    remote: nanocode_sync::Map<String, ()>,
    hosts: nanocode_sync::Map<String, Arc<crate::facts::Host>>,
    sends: nanocode_sync::Map<(String, MessageId), (String, String)>,
    open: nanocode_sync::Map<String, (String, serde_json::Value)>,
    delivered: nanocode_sync::Map<String, Arc<std::collections::BTreeSet<(String, String, String)>>>,
    spawn_ops: nanocode_sync::Map<String, u64>,
}

pub type ParentResolver = Arc<dyn Fn(&str) -> Option<Agent> + Send + Sync>;

pub type SessionReleased = Arc<dyn Fn(&str) + Send + Sync>;

pub type PendingTurnResolver = Arc<
    dyn Fn(
            &str,
        ) -> Option<
            durable::SubagentStoreFuture<
                'static,
                std::io::Result<Option<(String, serde_json::Value)>>,
            >,
        > + Send
        + Sync,
>;

pub type RemoteReattachResolver = Arc<
    dyn Fn(&str, &str) -> Option<durable::SubagentStoreFuture<'static, std::io::Result<bool>>>
        + Send
        + Sync,
>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompletionStatus {
    Completed,
    Failed,
    Interrupted,
}

impl CompletionStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompletionPrompt<'a> {
    pub agent_id: AgentId,
    pub status: CompletionStatus,
    pub detail: &'a str,
}

pub fn parse_completion_prompt<'a>(
    request_id: &str,
    text: &'a str,
) -> Option<CompletionPrompt<'a>> {
    if !request_id.starts_with(crate::COMPLETION_REQUEST_PREFIX) {
        return None;
    }
    let marker = "<subagent_completion agent_id=\"";
    let trimmed = text.trim_end();
    let start = trimmed.rfind(marker)?;
    let (id, status) = trimmed[start + marker.len()..]
        .strip_suffix("\" />")?
        .split_once("\" status=\"")?;
    if id.is_empty() || !id.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let status = match status {
        "completed" => CompletionStatus::Completed,
        "failed" => CompletionStatus::Failed,
        "interrupted" => CompletionStatus::Interrupted,
        _ => return None,
    };
    Some(CompletionPrompt {
        agent_id: id.parse().ok()?,
        status,
        detail: text[..start].trim(),
    })
}

pub fn completion_continuation_prompt(id: AgentId, status: &AgentStatus) -> String {
    match status {
        AgentStatus::Failed { error } => format!(
            "Subagent {id} failed: {error}\n\nContinue the current task: decide whether to retry, \
             recover, or report the failure, perform any remaining work, and then respond to the \
             user. Do not repeat side effects the subagent already completed.\n\n\
             <subagent_completion agent_id=\"{id}\" status=\"failed\" />"
        ),
        AgentStatus::Completed { output } => format!(
            "Subagent {id} completed with this structured result:\n{output}\n\nContinue the \
             current task using only the result fields needed for the next step. Integrate or \
             verify them as appropriate, perform any remaining work, and then respond to the \
             user. Do not merely repeat the raw result.\n\n<subagent_completion \
             agent_id=\"{id}\" status=\"completed\" />"
        ),
        _ => format!(
            "Subagent {id} was interrupted before finishing. Continue the current task: call \
             list_agents with include_completed=true to inspect agent {id}, decide whether to \
             resume it with a message, replace it, or finish without it, and then respond to the \
             user.\n\n<subagent_completion agent_id=\"{id}\" status=\"interrupted\" />"
        ),
    }
}

fn completion_batch_prompt(completions: &[(AgentId, &AgentStatus)]) -> String {
    let mut prompt = format!("{} subagents finished:\n", completions.len());
    for (id, status) in completions {
        let line = match status {
            AgentStatus::Failed { error } => writeln!(prompt, "Subagent {id} failed: {error}"),
            AgentStatus::Completed { output } => {
                writeln!(prompt, "Subagent {id} completed: {output}")
            }
            _ => writeln!(prompt, "Subagent {id} was interrupted before finishing."),
        };
        line.expect("writing to a String does not fail");
    }
    prompt.push('\n');
    prompt.push_str(
        "Continue the current task using only the result fields needed for the next step. \
         Integrate or verify them as appropriate. For a failed subagent, decide whether to \
         retry, recover, or report the failure. For an interrupted subagent, call list_agents \
         with include_completed=true to inspect it, and decide whether to resume it with a \
         message, replace it, or finish without it. Perform any remaining work, and then \
         respond to the user. Do not merely repeat the raw results, and do not repeat side \
         effects the subagents already completed.\n",
    );
    if let Some((id, status)) = completions.last() {
        let status = match status {
            AgentStatus::Failed { .. } => "failed",
            AgentStatus::Completed { .. } => "completed",
            _ => "interrupted",
        };
        write!(
            prompt,
            "\n<subagent_completion agent_id=\"{id}\" status=\"{status}\" />"
        )
        .expect("writing to a String does not fail");
    }
    prompt
}

fn completion_request_id(session_id: &str, revision: u64, attempt: u32) -> String {
    match attempt {
        0 => format!(
            "{}{session_id}:{revision}",
            crate::COMPLETION_REQUEST_PREFIX
        ),
        attempt => format!(
            "{}{session_id}:{revision}:{attempt}",
            crate::COMPLETION_REQUEST_PREFIX
        ),
    }
}

pub fn completion_retry_delay(attempt: u32) -> Duration {
    Duration::from_millis(1000_u64 << attempt.clamp(1, 9)).min(Duration::from_secs(300))
}

struct SteerWatch {
    injected: Arc<Signal>,
    request_id: String,
    prompt: String,
    outcome: oneshot::Sender<NoticeOutcome>,
}

enum Routed {
    Skipped,
    Started,
    Steered(Arc<Signal>),
}

#[derive(Clone, Copy)]
enum NoticeOutcome {
    Read,
    Unread,
    Undelivered,
    Pending,
    Cancelled,
    Stopped,
}

impl NoticeOutcome {
    fn of_turn(result: AgentResult<TurnResult>) -> Self {
        let Err(error) = result else {
            return Self::Read;
        };
        match (&error, error.execution_policy_disposition()) {
            (NanocodeError::TurnCancelled, _) => Self::Cancelled,
            (NanocodeError::AgentStopped | NanocodeError::TurnStopped, _)
            | (_, Some(ExecutionPolicyDisposition::Reopen)) => Self::Stopped,
            (_, Some(ExecutionPolicyDisposition::Retry)) => Self::Pending,
            (NanocodeError::Response(failure), _) if failure.retryable() => Self::Pending,
            _ => Self::Cancelled,
        }
    }

    async fn of_route(
        route: PromptRoute,
        steered: oneshot::Receiver<Self>,
        parent: &WeakAgent,
        request_id: String,
        prompt: String,
    ) -> Self {
        match route {
            PromptRoute::Started(turn) => {
                drop(steered);
                Self::of_turn(turn.result().await)
            }
            PromptRoute::Steered => {
                let mut steered = steered;
                loop {
                    let Some(agent) = parent.upgrade() else {
                        return steered.await.unwrap_or(Self::Stopped);
                    };
                    if agent.turn_controls().is_empty() {
                        drop(steered);
                        return Self::of_receipt(agent.steer_receipt(request_id, prompt).await);
                    }
                    let settled = agent.requests_settled();
                    drop(agent);
                    nanocode_sync::select! {
                        outcome = &mut steered => return outcome.unwrap_or(Self::Stopped),
                        () = settled => {}
                    }
                }
            }
        }
    }

    fn of_receipt(receipt: AgentResult<SteerReceiptStatus>) -> Self {
        match receipt {
            Ok(SteerReceiptStatus::Accepted) => Self::Read,
            _ => Self::Unread,
        }
    }

    async fn of_steers(
        mut events: AgentEvents,
        parent: WeakAgent,
        mut steers: mpsc::UnboundedReceiver<SteerWatch>,
    ) {
        let mut watched = BTreeMap::<String, (SteerWatch, Option<String>)>::new();
        loop {
            let event = nanocode_sync::select! {
                steer = steers.recv() => match steer {
                    Some(steer) => {
                        watched.insert(steer.request_id.clone(), (steer, None));
                        continue;
                    }
                    None => return,
                },
                event = events.recv() => match event {
                    Some(event) => event,
                    None => return,
                },
            };
            let steered = event.kind == AgentEventKind::RunSteered;
            if !steered
                && !matches!(
                    event.kind,
                    AgentEventKind::RunCompleted | AgentEventKind::RunFailed
                )
            {
                continue;
            }
            let Ok(run) = event.decode_payload::<RootRunEvent>() else {
                continue;
            };
            if steered {
                if let Some((steer, carrier)) =
                    run.message_id.as_deref().and_then(|id| watched.get_mut(id))
                {
                    *carrier = run.turn_id;
                    steer.injected.fire();
                }
                continue;
            }
            let ended = watched
                .iter()
                .filter(|(_, (_, carrier))| carrier.is_none() || *carrier == run.turn_id)
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            for id in ended {
                let Some((steer, carrier)) = watched.remove(&id) else {
                    continue;
                };
                if steer.outcome.is_closed() {
                    continue;
                }
                let outcome = match run.status {
                    Some(RunStatus::Completed) if carrier.is_some() => Self::Read,
                    Some(RunStatus::Completed) => {
                        let parent = parent.clone();
                        drop(platform::spawn(async move {
                            let outcome = match parent.upgrade() {
                                Some(parent) => Self::of_receipt(
                                    parent.steer_receipt(steer.request_id, steer.prompt).await,
                                ),
                                None => Self::Unread,
                            };
                            let _ = steer.outcome.send(outcome);
                        }));
                        continue;
                    }
                    Some(RunStatus::Cancelled) => Self::Cancelled,
                    _ => Self::Unread,
                };
                let _ = steer.outcome.send(outcome);
            }
        }
    }

    async fn of_tool_output(
        mut events: AgentEvents,
        readers: &Readers,
        carriage: Carriage<'_>,
    ) -> Self {
        let mut carried: Vec<(String, Option<String>)> = Vec::new();
        let mut carrying_call = None;
        while let Some(event) = events.recv().await {
            match event.kind {
                AgentEventKind::ToolResult => {
                    let Ok(result) = event.decode_payload::<ToolResultCall>() else {
                        continue;
                    };
                    let turn = result.turn_id.as_deref();
                    if !bound(readers, |carrier| {
                        carrier.call_id.as_ref() == result.call_id
                            && carrier.turn_id.as_deref().is_none_or(|id| Some(id) == turn)
                    }) {
                        continue;
                    }
                    if !result.intact()
                        && !crate::sim::mutated(crate::sim::Mutation::WaitReadsCutCarrier)
                    {
                        if !matches!(carriage, Carriage::Watched)
                            || readers.read(|readers| readers.len() <= 1)
                        {
                            return Self::Undelivered;
                        }
                        continue;
                    }
                    carried.push((result.call_id, result.turn_id));
                    carrying_call = None;
                }
                AgentEventKind::ModelCallStarted => {
                    if let Ok(call) = event.decode_payload::<ModelCall>()
                        && carried.iter().any(|(_, tid)| tid == &call.turn_id)
                    {
                        carrying_call = Some((call.call_index, call.turn_id));
                    }
                }
                AgentEventKind::ModelCallCompleted if carrying_call.is_some() => {
                    if let Ok(call) = event.decode_payload::<ModelCallCompleted>()
                        && carrying_call
                            .as_ref()
                            .is_some_and(|(idx, tid)| *idx == call.call_index && tid == &call.turn_id)
                    {
                        let received = carried.iter().any(|(cid, tid)| {
                            tid == &call.turn_id && call.tool_results.iter().any(|id| id == cid)
                        }) || crate::sim::mutated(crate::sim::Mutation::WaitReadsOmittedCarrier);
                        if received {
                            return Self::Read;
                        }
                        carrying_call = None;
                    }
                }
                AgentEventKind::RunCompleted | AgentEventKind::RunFailed => {
                    let run = event.decode_payload::<RootRunEvent>().ok();
                    let turn = run.as_ref().and_then(|run| run.turn_id.as_deref());
                    let own = carriage.owns(readers, turn);
                    if matches!(carriage, Carriage::Carrier) && !own {
                        continue;
                    }
                    let cancelled = run.is_some_and(|run| run.status == Some(RunStatus::Cancelled));
                    return if cancelled && own {
                        Self::Cancelled
                    } else if crate::sim::mutated(crate::sim::Mutation::WaitDropsUnread) {
                        Self::Read
                    } else {
                        Self::Undelivered
                    };
                }
                _ => {}
            }
        }
        Self::Stopped
    }

    async fn of_admitted(
        events: AgentEvents,
        readers: &Readers,
        parent: &WeakAgent,
        origin: Option<Arc<str>>,
    ) -> Self {
        let retired = async {
            while let Some(agent) = parent.upgrade() {
                if agent.turn_controls().is_empty() {
                    return;
                }
                let settled = agent.requests_settled();
                drop(agent);
                settled.await;
            }
        };
        let carriage = Carriage::Admitted {
            origin: origin.as_deref(),
        };
        nanocode_sync::select! {
            outcome = Self::of_tool_output(events, readers, carriage) => match outcome {
                Self::Stopped => Self::Undelivered,
                outcome => outcome,
            },
            () = retired, if !crate::sim::mutated(crate::sim::Mutation::WaitKeepsRetiredClaim) => {
                if crate::sim::mutated(crate::sim::Mutation::WaitDropsUnread) {
                    Self::Read
                } else {
                    Self::Undelivered
                }
            }
        }
    }
}

struct ResultReceipt {
    reader: ResultReader,
    origin_turn: Option<Arc<str>>,
    unread: Option<Arc<Signal>>,
}

struct BoundResult {
    call_id: Arc<str>,
    turn_id: Option<Arc<str>>,
}

#[derive(Clone, Copy)]
pub(super) struct WaitCall<'a> {
    pub(super) call_id: &'a str,
    pub(super) turn_id: Option<&'a str>,
    pub(super) deferred: bool,
}

impl<'a> WaitCall<'a> {
    fn direct(call_id: &'a str) -> Self {
        Self {
            call_id,
            turn_id: None,
            deferred: false,
        }
    }
}

struct WaitCarrier {
    unread: Arc<Signal>,
    receipt: Arc<ResultReceipt>,
}

type ResultReader = Arc<Atom<Option<BoundResult>>>;

type Readers = Arc<Atom<Vec<ResultReader>>>;

type Held = Vec<(AgentId, Option<u64>, Arc<AgentMarks>)>;

type InterruptRequest = (String, Vec<AgentId>, Held);

#[derive(Default)]
struct Told {
    stopped: HashSet<AgentId>,
    woken: HashSet<AgentId>,
}

impl ResultReceipt {
    fn new(call: WaitCall<'_>, unread: Option<Arc<Signal>>) -> Self {
        let origin_turn = call.turn_id.map(Arc::from);
        Self {
            reader: Arc::new(Atom::new((!call.deferred).then(|| BoundResult {
                call_id: Arc::from(call.call_id),
                turn_id: origin_turn.clone(),
            }))),
            origin_turn,
            unread,
        }
    }
}

impl ToolReceipt for ResultReceipt {
    fn carried_by(&self, call_id: Option<&str>) {
        self.reader.set(call_id.map(|call_id| BoundResult {
            call_id: Arc::from(call_id),
            turn_id: self.origin_turn.clone(),
        }));
    }

    fn carried_by_in_turn(&self, call_id: &str, turn_id: Option<&str>) {
        if crate::sim::mutated(crate::sim::Mutation::WaitKeepsOriginTurn) {
            self.carried_by(Some(call_id));
            return;
        }
        self.reader.set(Some(BoundResult {
            call_id: Arc::from(call_id),
            turn_id: turn_id.map(Arc::from),
        }));
    }
}

impl Drop for ResultReceipt {
    fn drop(&mut self) {
        if let Some(unread) = &self.unread
            && self.reader.read(Option::is_none)
            && !crate::sim::mutated(crate::sim::Mutation::WaitForgetsDiscard)
        {
            unread.fire();
        }
    }
}

#[derive(serde::Deserialize)]
struct ToolResultCall {
    call_id: String,
    turn_id: Option<String>,
    status: Option<String>,
    truncated: Option<bool>,
}

impl ToolResultCall {
    fn intact(&self) -> bool {
        self.truncated != Some(true)
            && self
                .status
                .as_deref()
                .is_none_or(|status| status == "completed")
    }
}

#[derive(Clone, Copy)]
enum Carriage<'a> {
    Watched,
    Carrier,
    Admitted { origin: Option<&'a str> },
}

impl Carriage<'_> {
    fn owns(self, readers: &Readers, turn: Option<&str>) -> bool {
        match self {
            Self::Watched => true,
            Self::Carrier => bound(readers, |carrier| {
                carrier.turn_id.as_deref().is_none_or(|id| Some(id) == turn)
            }),
            Self::Admitted { origin } => {
                turn.is_some_and(|turn| {
                    origin == Some(turn)
                        || bound(readers, |carrier| carrier.turn_id.as_deref() == Some(turn))
                }) || crate::sim::mutated(crate::sim::Mutation::WaitParksAnyCancel)
            }
        }
    }
}

fn bound(readers: &Readers, carries: impl Fn(&BoundResult) -> bool) -> bool {
    readers.read(|readers| {
        readers
            .iter()
            .any(|reader| reader.read(|carrier| carrier.as_ref().is_some_and(&carries)))
    })
}

#[derive(serde::Deserialize)]
struct ModelCall {
    call_index: u32,
    turn_id: Option<String>,
}

#[derive(serde::Deserialize)]
struct ModelCallCompleted {
    call_index: u32,
    turn_id: Option<String>,
    #[serde(default)]
    tool_results: Vec<String>,
}

#[derive(serde::Deserialize)]
struct RootRunEvent {
    #[serde(default)]
    turn_id: Option<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    request_id: Option<String>,
    #[serde(default)]
    message_id: Option<String>,
    #[serde(default)]
    status: Option<RunStatus>,
}

impl RootRunEvent {
    fn starts_user_turn(&self) -> bool {
        self.kind.as_deref() == Some("prompt")
            && self
                .request_id
                .as_deref()
                .is_none_or(|id| !id.starts_with(crate::COMPLETION_REQUEST_PREFIX))
    }
}

#[derive(Default)]
pub(super) struct RegistryState {
    root_by_session: HashMap<String, String>,
    scopes: HashMap<String, AgentScope>,
    next_access: u64,
}

#[derive(Default)]
struct AgentScope {
    topology: TaskTree,
    sessions: Sessions,
    messages: MessageThreads,
    life: ScopeLife,

    paused: usize,

    cold: nanocode_sync::OrdMap<u64, durable::ColdLeaf>,

    cold_contexts: BTreeMap<AgentId, String>,

    cold_direct: BTreeSet<AgentId>,

    cold_pending: BTreeMap<u64, Arc<durable::LeafPending>>,

    pins: HashMap<u64, usize>,

    recheck: BTreeSet<u64>,

    thawing: BTreeSet<u64>,

    residency: watch::Sender<u64>,
}

#[derive(Clone, Copy, Default)]
enum ScopeLife {
    #[default]
    Open,
    Closing,
    Frozen,
    Released,
}

impl ScopeLife {
    const fn closing(self) -> bool {
        !matches!(self, Self::Open)
    }

    const fn frozen(self) -> bool {
        matches!(self, Self::Frozen | Self::Released)
    }

    const fn released(self) -> bool {
        matches!(self, Self::Released)
    }
}

struct CommittedCalls {
    revision: u64,
    call_ids: Vec<String>,
    omitted: u32,
}

#[derive(Default)]
pub(super) struct AgentMarks {
    statuses: StatusLane,
    captured: AtomicBool,
    completed_tool: AtomicBool,
    capturing: Rerun,
}

impl AgentMarks {
    fn unobserved(&self) -> bool {
        self.statuses.idle() && self.capturing.idle()
    }
}

#[derive(Default)]
struct StatusLane {
    jobs: nanocode_sync::Inbox<OrderedJob>,
    running: AtomicBool,
}

impl StatusLane {
    fn idle(&self) -> bool {
        !self.running.load(Ordering::Acquire) && self.jobs.is_empty()
    }
}

#[derive(Default)]
struct Rerun(AtomicU8);

impl Rerun {
    const IDLE: u8 = 0;
    const RUNNING: u8 = 1;
    const AGAIN: u8 = 2;

    fn start(&self) -> bool {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                Some(if state == Self::IDLE {
                    Self::RUNNING
                } else {
                    Self::AGAIN
                })
            })
            == Ok(Self::IDLE)
    }

    fn finish(&self) -> bool {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                Some(if state == Self::AGAIN {
                    Self::RUNNING
                } else {
                    Self::IDLE
                })
            })
            != Ok(Self::AGAIN)
    }

    fn idle(&self) -> bool {
        self.0.load(Ordering::Acquire) == Self::IDLE
    }
}

#[derive(Clone)]
enum OrderedJob {
    Status(AgentStatus),

    Completion {
        status: AgentStatus,
        revision: u64,
    },

    Settle {
        status: AgentStatus,
        completion: Option<u64>,
        harness: Option<HarnessHandle>,
    },
}

impl OrderedJob {
    fn notification(status: AgentStatus, completion: Option<u64>) -> Self {
        match completion {
            Some(revision) => Self::Completion { status, revision },
            None => Self::Status(status),
        }
    }
}

const fn settled_update(id: AgentId, status: AgentStatus, completion: Option<u64>) -> AgentUpdate {
    match completion {
        Some(revision) => AgentUpdate::Completion {
            id,
            status,
            revision,
        },
        None => AgentUpdate::Status { id, status },
    }
}

struct JournalWrite {
    payload: String,
    records: Vec<(Arc<str>, Arc<str>)>,
    acknowledged: Vec<(AgentId, Arc<str>)>,
}

enum JournalRequest {
    Stored(Box<durable::JournalCache>),
    Warmed(Vec<(AgentId, durable::CachedAgent)>),
    Persist {
        scope: bool,
        done: oneshot::Sender<std::io::Result<()>>,
    },
    Final {
        write: JournalWrite,
        done: oneshot::Sender<std::io::Result<()>>,
    },
}

pub(super) type ScopeJob = Box<
    dyn FnOnce(Arc<Registry>) -> RegistryFuture<'static, Option<RegistryFuture<'static, ()>>>
        + Send,
>;

#[derive(Clone, Copy, Debug)]
pub(super) enum Footprint {
    Agent(AgentId),
    Scope,
}

pub(super) enum Staged<T> {
    Done(T),
    Stopping(RegistryFuture<'static, T>),
}

#[derive(Default)]
pub(super) struct ScopeLocks {
    closer: std::sync::OnceLock<mpsc::UnboundedSender<(Footprint, ScopeJob)>>,
    thawed: watch::Sender<u64>,
    pub(super) pending_checkpoints: AtomicUsize,
    evicting: Rerun,
}

pub(super) struct Warm {
    state: StateMailbox,
    registry: Weak<Registry>,
    root: String,
    leaves: Vec<u64>,
}

impl Drop for Warm {
    fn drop(&mut self) {
        let root = std::mem::take(&mut self.root);
        let leaves = std::mem::take(&mut self.leaves);
        let registry = std::mem::take(&mut self.registry);
        self.state.send(move |state| {
            if let Some(scope) = state.scopes.get_mut(&root)
                && scope.unpin(&leaves)
                && let Some(registry) = registry.upgrade()
            {
                registry.changed();
            }
        });
    }
}

pub(super) struct Thawing {
    state: StateMailbox,
    root: String,
    leaves: Vec<u64>,
    thawed: watch::Sender<u64>,
}

impl Drop for Thawing {
    fn drop(&mut self) {
        let root = std::mem::take(&mut self.root);
        let leaves = std::mem::take(&mut self.leaves);
        self.state.send(move |state| {
            if let Some(scope) = state.scopes.get_mut(&root) {
                for leaf in &leaves {
                    scope.thawing.remove(leaf);
                }
            }
        });
        self.thawed
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }
}

pub(super) struct MessagePause {
    state: StateMailbox,
    root: String,
    registry: Option<Weak<Registry>>,
}

impl Drop for MessagePause {
    fn drop(&mut self) {
        let root = std::mem::take(&mut self.root);
        let registry = self.registry.take();
        self.state.send(move |state| {
            if let Some(scope) = state.scopes.get_mut(&root) {
                scope.paused = scope.paused.saturating_sub(1);
            }
            if let Some(registry) = registry.and_then(|registry| registry.upgrade()) {
                registry.changed();
            }
        });
    }
}

fn copy_error(error: &std::io::Error) -> std::io::Error {
    if is_fenced(error) {
        return std::io::Error::other(StoreError::Fenced);
    }
    std::io::Error::new(error.kind(), error.to_string())
}

fn is_fenced(error: &std::io::Error) -> bool {
    error
        .get_ref()
        .and_then(|error| error.downcast_ref::<StoreError>())
        .is_some_and(|error| matches!(error, StoreError::Fenced))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JournalSave {
    Idle,
    Saved,
    Failed,
    Fenced,
}

type Filled = (nanocode_agent_core::backend::JournalCommit, Saving);

type Resumed = Vec<(AgentId, std::io::Result<MessageReceipt>)>;

type Saving = Vec<(AgentId, Arc<str>)>;

fn acknowledge_deferred(
    registry: Weak<Registry>,
    root_session_id: &str,
    waiters: Vec<oneshot::Sender<std::io::Result<()>>>,
    filled: Option<Filled>,
) {
    if waiters.is_empty() && filled.as_ref().is_none_or(|(_, saving)| saving.is_empty()) {
        return;
    }
    let root_session_id = root_session_id.to_owned();
    drop(platform::spawn(async move {
        let interrupted = || std::io::Error::other("subagent journal write was interrupted");
        let result = match filled {
            Some((commit, saving)) => {
                let result = commit.await.unwrap_or_else(|_| Err(interrupted()));
                if let Some(registry) = registry.upgrade() {
                    registry.settle_saving(&root_session_id, &saving, result.is_ok());
                }
                result
            }
            None => Err(interrupted()),
        };
        for done in waiters {
            let _ = done.send(match &result {
                Ok(()) => Ok(()),
                Err(error) => Err(copy_error(error)),
            });
        }
    }));
}

async fn refill(
    open: nanocode_agent_core::backend::DeferredJournal,
    payload: String,
) -> Option<Filled> {
    let (fill, commit) = open.await.ok()?;
    fill.send((payload, Vec::new())).ok()?;
    Some((commit, Vec::new()))
}

#[inline(never)]
fn journal_writer<'a>(
    registry: Weak<Registry>,
    root_session_id: String,
    mut requests: mpsc::UnboundedReceiver<JournalRequest>,
    mut revision: watch::Receiver<u64>,
) -> RegistryFuture<'a, ()> {
    Box::pin(async move {
        let mut saved = None;
        let mut recorded = HashMap::new();
        let mut cache = durable::JournalCache::default().written_as(
            registry
                .upgrade()
                .map_or(durable::JOURNAL_VERSION, |registry| {
                    registry.journal_version.load(Ordering::Relaxed)
                }),
        );
        let mut pending = Vec::new();
        let mut failures = 0_u32;
        let mut fenced = false;
        let mut slot: Option<nanocode_agent_core::backend::DeferredJournal> = None;
        let mut deferrable = true;
        let mut deferred = Vec::new();
        loop {
            for _ in 0..requests.len() {
                if let Ok(request) = requests.try_recv() {
                    pending.push(request);
                }
            }
            let Some(live) = registry.upgrade() else {
                return;
            };
            let (finished, save) = live
                .write_journal(
                    &root_session_id,
                    std::mem::take(&mut pending),
                    &mut saved,
                    &mut recorded,
                    &mut cache,
                    fenced,
                    &mut slot,
                    &mut deferrable,
                    &mut deferred,
                )
                .await;
            match save {
                JournalSave::Fenced if !fenced => {
                    fenced = true;
                    nanocode_trace::info!(
                        %root_session_id,
                        "another process owns the subagent journal now; this process stops saving it"
                    );
                }
                JournalSave::Saved => fenced = false,
                JournalSave::Idle | JournalSave::Failed | JournalSave::Fenced => {}
            }
            failures = if save == JournalSave::Failed {
                failures.saturating_add(1)
            } else {
                0
            };
            if finished {
                while let Ok(request) = requests.try_recv() {
                    pending.push(request);
                }
                if pending.is_empty() {
                    if let Some(open) = slot.take() {
                        let filled = match saved.clone() {
                            Some(payload) => refill(open, payload).await,
                            None => None,
                        };
                        acknowledge_deferred(
                            registry.clone(),
                            &root_session_id,
                            std::mem::take(&mut deferred),
                            filled,
                        );
                    }
                    requests.close();
                    live.journal_writers.update(|writers| {
                        if writers
                            .get(&root_session_id)
                            .is_some_and(mpsc::UnboundedSender::is_closed)
                        {
                            writers.remove(&root_session_id);
                        }
                    });
                    while let Some(request) = requests.recv().await {
                        live.send_journal(&root_session_id, Some(request));
                    }
                    return;
                }
                continue;
            }
            drop(live);
            if cache.settles() {
                continue;
            }
            let retry = async {
                match failures {
                    0 => std::future::pending().await,
                    attempt => platform::sleep(completion_retry_delay(attempt)).await,
                }
            };
            let mut retry = std::pin::pin!(retry);
            loop {
                let taken = async {
                    match slot.as_mut() {
                        Some(open) => open.await.ok(),
                        None => std::future::pending().await,
                    }
                };
                nanocode_sync::select! {
                    fill = taken => {
                        slot = None;
                        let filled = match (fill, registry.upgrade()) {
                            (Some((fill, commit)), Some(live)) => live
                                .fill_with(&root_session_id, fill, &mut saved, &mut recorded, &mut cache)
                                .await
                                .map(|saving| (commit, saving)),
                            _ => None,
                        };
                        acknowledge_deferred(
                            registry.clone(),
                            &root_session_id,
                            std::mem::take(&mut deferred),
                            filled,
                        );
                    }
                    changed = revision.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        break;
                    }
                    request = requests.recv() => match request {
                        Some(request) => {
                            pending.push(request);
                            break;
                        }
                        None => return,
                    },
                    () = &mut retry => break,
                }
            }
        }
    })
}

impl AgentScope {
    fn claim(&mut self, wants: BTreeMap<AgentId, ClaimKind>) -> Option<Vec<(AgentId, ClaimKind)>> {
        let wants = wants
            .into_iter()
            .filter(|(id, _)| self.sessions.get(id).is_some())
            .collect::<Vec<_>>();
        let admitted = wants.iter().all(|(id, kind)| {
            self.sessions
                .get(id)
                .is_some_and(|session| session.claim.admits(*kind))
        });
        if !admitted {
            return None;
        }
        for (id, kind) in &wants {
            if let Some(claim) = self.sessions.claim_mut(id) {
                claim.take(*kind);
            }
        }
        Some(wants)
    }

    fn residency_released(&self) {
        self.residency
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    fn insert_cold_leaf(
        &mut self,
        leaf: u64,
        cold: durable::ColdLeaf,
        stubs: &[durable::AgentStub],
    ) {
        if let Some(pending) = &cold.pending {
            for stub in stubs
                .iter()
                .filter(|stub| pending.unstarted.contains(&stub.id))
            {
                if stub.parent.is_none() {
                    self.cold_direct.insert(stub.id);
                }
                if let Some(context) = &stub.context {
                    self.cold_contexts.insert(stub.id, context.clone());
                }
            }
            self.cold_pending.insert(leaf, Arc::clone(pending));
        }
        self.cold.insert(leaf, cold);
    }

    fn remove_cold_leaf(&mut self, leaf: u64) {
        self.cold.remove(&leaf);
        if self.cold_pending.remove(&leaf).is_some() {
            for id in durable::leaf_ids(leaf) {
                self.cold_direct.remove(&id);
                self.cold_contexts.remove(&id);
            }
        }
    }

    fn cold_spawned_in(&self, contexts: &[&str]) -> Vec<AgentId> {
        self.cold_contexts
            .iter()
            .filter(|(_, context)| contexts.contains(&context.as_str()))
            .map(|(id, _)| *id)
            .collect()
    }

    fn cold_pending_ids(&self) -> Vec<AgentId> {
        self.cold_pending
            .values()
            .flat_map(|pending| pending.ids())
            .collect()
    }

    fn warming(&self, ids: &[AgentId]) -> BTreeSet<u64> {
        let mut leaves = BTreeSet::new();
        let mut pending = Vec::new();
        for id in ids {
            let leaf = durable::leaf_of(*id);
            if self.topology.contains(*id) && leaves.insert(leaf) && self.cold.contains_key(&leaf) {
                pending.push(leaf);
            }
        }
        while let Some(leaf) = pending.pop() {
            for id in durable::leaf_ids(leaf) {
                let mut parent = self.topology.parent(id);
                while let Some(above) = parent {
                    let leaf = durable::leaf_of(above);
                    if !self.cold.contains_key(&leaf) || !leaves.insert(leaf) {
                        break;
                    }
                    pending.push(leaf);
                    parent = self.topology.parent(above);
                }
            }
        }
        leaves
    }

    fn unpin(&mut self, leaves: &[u64]) -> bool {
        let mut released = false;
        for leaf in leaves {
            let Some(count) = self.pins.get_mut(leaf) else {
                continue;
            };
            *count -= 1;
            if *count == 0 {
                self.pins.remove(leaf);
                if self.sessions.settled(*leaf) {
                    self.recheck.insert(*leaf);
                    released = true;
                }
            }
        }
        released
    }

    fn coolable(
        &self,
        root_session_id: &str,
        id: AgentId,
        cache: &durable::JournalCache,
        checkpoints: &AgentMap<durable::JournalCheckpoint>,
    ) -> bool {
        let Some(session) = self.sessions.get(&id) else {
            return false;
        };
        let key = (root_session_id.to_owned(), id);
        let checkpoint = checkpoints.get(&key);
        let leaf = durable::leaf_of(id);
        session.settled()
            && !self.messages.has_pending_for(id)
            && self.topology.children(id).all(|child| {
                let below = durable::leaf_of(child);
                below == leaf || self.cold.contains_key(&below)
            })
            && checkpoint.is_none_or(|checkpoint| {
                matches!(checkpoint.payload, durable::Payload::Stored)
                    && checkpoint.checkpoint.is_none()
            })
            && cache.written(
                id,
                session.journal_generation,
                checkpoint.map(|checkpoint| &checkpoint.key),
            )
            && session.marks.unobserved()
    }

    fn cool(
        &mut self,
        root_session_id: &str,
        registry: &Registry,
        cache: &mut durable::JournalCache,
    ) {
        let mut candidates = cache.take_settled();
        candidates.append(&mut self.recheck);
        if candidates.is_empty() || !cache.stubs() || self.life.frozen() {
            return;
        }
        let checkpoints = registry.checkpoints.get();
        let mut cooled = Vec::new();
        while let Some(leaf) = candidates.pop_first() {
            if self.cold.contains_key(&leaf) || self.pins.contains_key(&leaf) {
                continue;
            }
            let Some(stored) = cache.cold(leaf).filter(|cold| cold.pending.is_none()) else {
                continue;
            };
            if !durable::leaf_ids(leaf)
                .all(|id| self.coolable(root_session_id, id, cache, &checkpoints))
            {
                continue;
            }
            for id in durable::leaf_ids(leaf) {
                let Some(session) = self.sessions.remove(&id) else {
                    continue;
                };
                if let Some(parent) = session.descriptor.parent {
                    let above = durable::leaf_of(parent);
                    if above != leaf {
                        candidates.insert(above);
                    }
                }
                let waiters = session
                    .waited
                    .iter()
                    .map(|waited| waited.session.clone())
                    .collect::<Vec<_>>();
                cooled.push((id, waiters));
            }
            cache.cool(leaf);
            self.cold.insert(leaf, stored);
        }
        registry.forget(root_session_id, &cooled);
    }

    fn holds_descendants(&self, id: AgentId) -> Option<bool> {
        Some(
            self.topology.has_children(id)
                && self
                    .topology
                    .subtree_postorder(id)
                    .ok()?
                    .into_iter()
                    .any(|descendant| {
                        descendant != id
                            && (self.sessions.resident.contains(&descendant)
                                || self.sessions.get(&descendant).is_some_and(|session| {
                                    matches!(session.status, AgentStatus::Pending)
                                }))
                    }),
        )
    }

    fn journal_snapshot(
        &mut self,
        root_session_id: &str,
        checkpoints: &AgentMap<durable::JournalCheckpoint>,
        cache: &durable::JournalCache,
    ) -> std::io::Result<durable::JournalSnapshot> {
        let (next_message_id, messages, logged, pending) = self.messages.snapshot(cache);
        let quiescent = self.sessions.quiescent() && self.cold_pending.is_empty();
        let fold = cache.folds(messages.kept.is_some(), quiescent);
        let groups = match cache.tracked(fold, || {
            let mut ids = self.sessions.keys().copied().collect::<Vec<_>>();
            ids.sort_unstable();
            ids
        }) {
            durable::Tracked::Leaves(leaves) => leaves
                .into_iter()
                .map(|leaf| (leaf, durable::leaf_agents(leaf).collect::<Vec<_>>()))
                .collect::<Vec<_>>(),
            durable::Tracked::Agents(ids) => vec![(0, ids)],
        };
        let mut records = Vec::new();
        let mut acknowledged = Vec::new();
        let mut agents = Vec::with_capacity(groups.len());
        let root = root_session_id.to_owned();
        for (leaf, ids) in groups {
            let mut entries = Vec::new();
            for id in ids {
                let Some(session) = self.sessions.get(&id) else {
                    continue;
                };
                let checkpoint = checkpoints.get(&(root.clone(), id));
                let pending = checkpoint.is_some_and(|checkpoint| checkpoint.unsaved().is_some());
                let checkpoint_key = checkpoint.map(|checkpoint| &checkpoint.key);
                let cached = cache.agent(id, session.journal_generation, checkpoint_key);
                if !fold && !pending && cached.is_some() {
                    continue;
                }
                if let Some(checkpoint) = checkpoint
                    && pending
                {
                    acknowledged.push((id, Arc::clone(&checkpoint.key)));
                }
                let checkpoint_ref = match cached {
                    Some(cached) => {
                        if let Some(checkpoint) = checkpoint
                            && let Some(json) = checkpoint.unsaved()
                        {
                            records.push((Arc::clone(&checkpoint.key), Arc::clone(json)));
                        }
                        cached.checkpoint_ref.clone()
                    }
                    None => durable::checkpoint_ref(session, checkpoint, &mut records)?,
                };
                entries.push((
                    id,
                    durable::AgentEntry {
                        generation: session.journal_generation,
                        checkpoint: checkpoint_key.cloned(),
                        unchanged: cached.is_some(),
                        agent: durable::persist_agent(session, checkpoint_ref, cache.deltas()),
                    },
                ));
            }
            agents.push((leaf, entries));
        }
        Ok(durable::JournalSnapshot {
            fold,
            cold: self.cold.clone(),
            agents,
            messages,
            logged,
            next_message_id,
            pending,
            records,
            acknowledged,
        })
    }

    fn journal_payload(
        &mut self,
        root_session_id: &str,
        checkpoints: &AgentMap<durable::JournalCheckpoint>,
        version: u32,
    ) -> std::io::Result<JournalWrite> {
        let cache = durable::JournalCache::default().written_as(version);
        let encoded = self
            .journal_snapshot(root_session_id, checkpoints, &cache)?
            .encode(&cache)?;
        Ok(JournalWrite {
            payload: encoded.payload,
            records: encoded.records,
            acknowledged: encoded.acknowledged,
        })
    }
}

pub(super) struct AgentReservation {
    pub(super) root_session_id: String,
    pub(super) id: AgentId,
    pub(super) parent: Option<AgentId>,
    warm: Option<Arc<Warm>>,
}

pub(super) struct CloseRequest {
    pub(super) root_session_id: String,
    pub(super) ids: Vec<AgentId>,
    pub(super) harnesses: Vec<HarnessHandle>,
    pub(super) status_updates: Vec<(AgentId, AgentStatus, Arc<AgentMarks>)>,
}

pub(super) struct ClosedSessions {
    pub(super) summaries: Vec<AgentSummary>,
    pub(super) harness_tasks: Vec<Task<()>>,
    pub(super) event_tasks: Vec<Task<()>>,
}

pub(super) struct BatchStartup {
    registry: Arc<Registry>,
    cleanup: Option<(String, Vec<AgentId>)>,
}

impl BatchStartup {
    pub(super) fn track(&mut self, root_session_id: &str, id: AgentId) {
        let (_, ids) = self
            .cleanup
            .get_or_insert_with(|| (root_session_id.to_owned(), Vec::new()));
        ids.push(id);
    }

    pub(super) async fn rollback(mut self) -> std::io::Result<()> {
        let cleanup = self.cleanup.take();
        let registry = Arc::clone(&self.registry);
        drop(self);
        if let Some((root_session_id, ids)) = cleanup {
            registry.close_batch(&root_session_id, ids).await?;
        }
        Ok(())
    }

    pub(super) async fn fail(self, error: std::io::Error) -> std::io::Error {
        match self.rollback().await {
            Ok(()) => error,
            Err(cleanup) => std::io::Error::other(format!(
                "{error}; subagent startup cleanup failed: {cleanup}"
            )),
        }
    }

    pub(super) async fn commit(mut self) -> std::io::Result<()> {
        if let Some((root_session_id, _)) = &self.cleanup
            && self.registry.store_for(root_session_id).is_some()
            && let Err(error) = self.registry.persist_durably(root_session_id).await
        {
            return Err(self.fail(error).await);
        }
        self.cleanup = None;
        Ok(())
    }
}

impl Drop for BatchStartup {
    fn drop(&mut self) {
        let Some((root_session_id, ids)) = self.cleanup.take() else {
            return;
        };
        let registry = Arc::clone(&self.registry);
        drop(platform::spawn(async move {
            let _ = registry.close_batch(&root_session_id, ids).await;
        }));
    }
}

#[derive(Clone, Serialize)]
pub struct AgentSummary {
    pub agent_id: AgentId,
    pub role: String,
    pub task: String,
    pub parent_agent_id: Option<AgentId>,
    pub status: AgentStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelSelection>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking: Option<Thinking>,
    pub reasoning_mode: ReasoningMode,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "usd_number::serialize"
    )]
    pub budget_usd: Option<UsdAmount>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_output: Option<Value>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion_revision: Option<u64>,

    #[serde(skip_serializing_if = "AgentUsage::is_empty")]
    pub usage: AgentUsage,
}

#[derive(Serialize)]
pub struct AgentDirectoryEntry {
    pub agent_id: AgentId,
    pub role: String,
    pub task: String,
    pub parent_agent_id: Option<AgentId>,
    pub status: AgentStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_output: Option<Value>,
    pub can_message: bool,
    pub can_manage: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelSelection>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking: Option<Thinking>,
    pub reasoning_mode: ReasoningMode,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "usd_number::serialize"
    )]
    pub budget_usd: Option<UsdAmount>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion_revision: Option<u64>,

    #[serde(skip_serializing_if = "AgentUsage::is_empty")]
    pub usage: AgentUsage,

    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub resuming: bool,
}

#[derive(Clone)]
pub(super) struct ListedAgent {
    pub(super) budget_usd: Option<UsdAmount>,
    pub(super) completion_revision: Option<u64>,
    pub(super) id: AgentId,
    pub(super) last_output: Option<Value>,
    pub(super) model: Option<ModelSelection>,
    pub(super) parent: Option<AgentId>,
    pub(super) reasoning_mode: ReasoningMode,
    pub(super) recoverable: bool,
    pub(super) role: String,
    pub(super) status: AgentStatus,
    pub(super) task: String,
    pub(super) thinking: Option<Thinking>,
    pub(super) usage: AgentUsage,
}

impl ListedAgent {
    fn of(id: AgentId, session: &ChildSession) -> Self {
        Self {
            budget_usd: session.descriptor.budget_usd,
            completion_revision: session.completion_revision(),
            id,
            last_output: if matches!(session.status, AgentStatus::Completed { .. }) {
                None
            } else {
                session.last_output.clone()
            },
            model: session.descriptor.model.clone(),
            parent: session.descriptor.parent,
            reasoning_mode: session.descriptor.reasoning_mode,
            recoverable: session.harness().is_some() || session.stored_runtime.recoverable(),
            role: bounded_summary(&session.descriptor.role),
            status: session.status.clone(),
            task: bounded_summary(&session.descriptor.task),
            thinking: session.descriptor.thinking,
            usage: session.usage.clone(),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct MessageReceipt {
    pub message_id: MessageId,
    pub thread_id: ThreadId,
    pub from: MessageSender,
    pub to_agent_id: AgentId,
    pub disposition: MessageDisposition,
}

struct PreparedMessage {
    root_session_id: String,
    message: AgentMessage,
    harness: HarnessHandle,
}

pub(super) struct DelegationChange {
    target: AgentId,
    previous_task: String,
}

pub(super) struct TurnSteer {
    id: AgentId,
    previous_revision: u64,
    revision: u64,
}

pub(super) struct Hibernated {
    pub(super) call: Arc<dyn nanocode_agent_core::backend::ParkedCall>,
    pub(super) capacity: Option<TurnCapacity>,
    pub(super) urgent: VecDeque<AgentMessage>,
    pub(super) deferred: VecDeque<AgentMessage>,
}

struct ResidentEviction {
    id: AgentId,
    harness: HarnessHandle,
    marks: Arc<AgentMarks>,
    _lock: Claimed,
}

impl TurnSteer {
    pub(super) const fn revision(&self) -> u64 {
        self.revision
    }
}

impl RegistryState {
    const fn next_access(&mut self) -> u64 {
        self.next_access = self.next_access.wrapping_add(1);
        self.next_access
    }

    fn insert_restored(
        &mut self,
        root_session_id: &str,
        session: ChildSession,
        stored: bool,
    ) -> std::io::Result<u64> {
        let id = session.descriptor.id;
        let session_id = session.descriptor.session_id.clone();
        self.scope_mut(root_session_id).topology.insert(
            id,
            session_id.clone(),
            session.descriptor.parent,
        )?;
        self.root_by_session
            .insert(session_id, root_session_id.to_owned());
        let last_used = self.next_access();
        let mut session = session;
        session.last_used = last_used;
        let sessions = &mut self.scope_mut(root_session_id).sessions;
        if stored {
            return Ok(sessions.insert_stored(id, session));
        }
        sessions.insert(id, session);
        Ok(0)
    }

    fn insert_cold(
        &mut self,
        root_session_id: &str,
        stub: &durable::AgentStub,
    ) -> std::io::Result<()> {
        let scope = self.scope_mut(root_session_id);
        scope
            .topology
            .insert(stub.id, stub.session.clone(), stub.parent)?;
        if let Some(spawned) = &stub.spawned {
            scope.sessions.by_spawn.insert(spawned.clone(), stub.id);
        }
        self.root_by_session
            .insert(stub.session.clone(), root_session_id.to_owned());
        Ok(())
    }

    fn session_or_cold(
        &self,
        session_id: &str,
    ) -> Result<Option<&ChildSession>, (String, AgentId)> {
        let Some(root) = self.root_by_session.get(session_id) else {
            return Ok(None);
        };
        let Some(scope) = self.scopes.get(root) else {
            return Ok(None);
        };
        let Some(id) = scope.topology.agent_for_session(session_id) else {
            return Ok(None);
        };
        if scope.cold.contains_key(&durable::leaf_of(id)) {
            return Err((root.clone(), id));
        }
        Ok(scope.sessions.get(&id))
    }

    fn submit_result(
        &mut self,
        session_id: &str,
        instruction_revision: Option<u64>,
        output: Value,
        resumed: bool,
    ) -> std::io::Result<SubmissionOutcome> {
        let root_session_id = self.root_session_id(session_id).to_owned();
        let scope = self.scopes.get_mut(&root_session_id).ok_or_else(|| {
            CompletionError::new(
                CompletionErrorCode::NotChild,
                false,
                "submit_result is only available to subagents",
                "Return root answers as assistant text.",
            )
        })?;
        let id = scope
            .topology
            .agent_for_session(session_id)
            .ok_or_else(|| {
                CompletionError::new(
                    CompletionErrorCode::NotChild,
                    false,
                    "submit_result is only available to subagents",
                    "Return root answers as assistant text.",
                )
            })?;
        let session = scope
            .sessions
            .get_mut(&id)
            .ok_or_else(|| std::io::Error::other("subagent session disappeared"))?;
        let Some(turn) = session.turn.as_mut() else {
            return Err(CompletionError::new(
                CompletionErrorCode::InactiveTurn,
                false,
                "submit_result is only available during an active subagent turn",
                "Start a new assigned turn before submitting.",
            )
            .into());
        };
        let Some(instruction_revision) = instruction_revision else {
            return Err(CompletionError::new(
                CompletionErrorCode::MissingInstructionRevision,
                false,
                "submit_result requires runtime-owned instruction context",
                "The execution host must preserve the originating model response context.",
            )
            .into());
        };

        if matches!(turn.stage, TurnStage::Steering) || turn.revision != instruction_revision {
            return Ok(SubmissionOutcome::Superseded);
        }
        if let TurnStage::Submitted(accepted) = &turn.stage {
            if resumed
                && let Ok((output, decoded_json_text)) = validate_submitted_output(
                    &session.output_validator,
                    &session.output_schema,
                    output,
                )
                && output == *accepted
            {
                return Ok(SubmissionOutcome::Accepted { decoded_json_text });
            }
            return Err(CompletionError::new(
                CompletionErrorCode::AlreadyAccepted,
                false,
                "submit_result already accepted one result for this turn",
                "Finish this turn; do not submit again.",
            )
            .into());
        }
        let (output, decoded_json_text) =
            validate_submitted_output(&session.output_validator, &session.output_schema, output)?;
        turn.stage = TurnStage::Submitted(output);
        Ok(SubmissionOutcome::Accepted { decoded_json_text })
    }

    fn begin_turn_steer(&mut self, root_session_id: &str, id: AgentId) -> Option<TurnSteer> {
        let session = self
            .scopes
            .get_mut(root_session_id)?
            .sessions
            .get_mut(&id)?;
        let turn = session.turn.as_mut()?;
        if !matches!(turn.stage, TurnStage::Working) {
            return None;
        }
        let previous_revision = turn.revision;
        let revision = session.next_instruction_revision.checked_add(1)?;
        session.next_instruction_revision = revision;
        turn.revision = revision;
        turn.stage = TurnStage::Steering;
        Some(TurnSteer {
            id,
            previous_revision,
            revision,
        })
    }

    fn finish_turn_steer(&mut self, root_session_id: &str, steer: TurnSteer, committed: bool) {
        let Some(turn) = self
            .scopes
            .get_mut(root_session_id)
            .and_then(|scope| scope.sessions.get_mut(&steer.id))
            .and_then(|session| session.turn.as_mut())
            .filter(|turn| turn.revision == steer.revision)
        else {
            return;
        };
        if !committed {
            turn.revision = steer.previous_revision;
        }
        if matches!(turn.stage, TurnStage::Steering) {
            turn.stage = TurnStage::Working;
        }
    }

    fn reserve_for(&mut self, session_id: &str) -> std::io::Result<AgentReservation> {
        let root_session_id = self.root_session_id(session_id).to_owned();
        if self
            .scopes
            .get(&root_session_id)
            .is_some_and(|scope| scope.life.closing())
        {
            return Err(std::io::Error::other(
                "subagent scope is closing and cannot spawn children",
            ));
        }
        let parent = self
            .scopes
            .get(&root_session_id)
            .and_then(|scope| scope.topology.agent_for_session(session_id));
        if let Some(parent) = parent {
            let parent_session = self
                .scopes
                .get(&root_session_id)
                .and_then(|scope| scope.sessions.get(&parent))
                .ok_or_else(|| std::io::Error::other("subagent parent disappeared"))?;
            if matches!(
                parent_session.status,
                AgentStatus::Closing | AgentStatus::Closed
            ) {
                return Err(std::io::Error::other(format!(
                    "agent {parent} is closing and cannot spawn children"
                )));
            }
        }
        self.reserve(&root_session_id, parent)
    }

    fn reserve(
        &mut self,
        session_id: &str,
        parent: Option<AgentId>,
    ) -> std::io::Result<AgentReservation> {
        let root_session_id = self.root_session_id(session_id).to_owned();
        if self
            .scopes
            .get(&root_session_id)
            .is_some_and(|scope| scope.life.closing())
        {
            return Err(std::io::Error::other(
                "subagent scope is closing and cannot reserve children",
            ));
        }
        let id = self.scope_mut(&root_session_id).topology.reserve(parent)?;
        Ok(AgentReservation {
            root_session_id,
            id,
            parent,
            warm: None,
        })
    }

    fn insert(
        &mut self,
        root_session_id: String,
        id: AgentId,
        session_id: String,
        session: ChildSession,
    ) -> std::io::Result<()> {
        if let Some(parent) = session.descriptor.parent {
            let parent_session = self
                .scopes
                .get(&root_session_id)
                .and_then(|scope| scope.sessions.get(&parent))
                .ok_or_else(|| std::io::Error::other(format!("unknown parent agent {parent}")))?;
            if matches!(
                parent_session.status,
                AgentStatus::Closing | AgentStatus::Closed
            ) {
                return Err(std::io::Error::other(format!(
                    "agent {parent} stopped while spawning child {id}"
                )));
            }
        }
        self.scope_mut(&root_session_id).topology.insert(
            id,
            session_id.clone(),
            session.descriptor.parent,
        )?;
        self.root_by_session
            .insert(session_id, root_session_id.clone());
        let last_used = self.next_access();
        let mut session = session;
        session.last_used = last_used;
        self.scope_mut(&root_session_id)
            .sessions
            .insert(id, session);
        Ok(())
    }

    fn validate_insert(
        &self,
        root_session_id: &str,
        descriptor: &AgentDescriptor,
    ) -> std::io::Result<()> {
        if self
            .scopes
            .get(root_session_id)
            .is_some_and(|scope| scope.life.closing())
        {
            return Err(std::io::Error::other(
                "subagent scope stopped while spawning children",
            ));
        }
        if let Some(parent) = descriptor.parent {
            let parent_session = self
                .scopes
                .get(root_session_id)
                .and_then(|scope| scope.sessions.get(&parent))
                .ok_or_else(|| std::io::Error::other(format!("unknown parent agent {parent}")))?;
            if matches!(
                parent_session.status,
                AgentStatus::Closing | AgentStatus::Closed
            ) {
                return Err(std::io::Error::other(format!(
                    "agent {parent} stopped while spawning child {}",
                    descriptor.id
                )));
            }
        }
        Ok(())
    }

    fn harness_in_scope(
        &self,
        root_session_id: &str,
        id: AgentId,
    ) -> std::io::Result<HarnessHandle> {
        self.scopes
            .get(root_session_id)
            .and_then(|scope| scope.sessions.get(&id))
            .and_then(|session| session.harness().cloned())
            .ok_or_else(|| std::io::Error::other(format!("agent {id} is closed")))
    }

    fn listed(
        &self,
        session_id: &str,
        include_self: bool,
        only: Option<Vec<AgentId>>,
        after: Option<AgentId>,
        limit: Option<std::num::NonZeroUsize>,
    ) -> Vec<AgentId> {
        let Some(scope) = self.scopes.get(self.root_session_id(session_id)) else {
            return Vec::new();
        };
        let caller = scope.topology.agent_for_session(session_id);
        let visible = |id| include_self || caller != Some(id);
        if let Some(mut ids) = only {
            assert!(
                ids.is_sorted_by(|a, b| a < b),
                "listed ids must be sorted and unique"
            );
            ids.retain(|&id| {
                after.is_none_or(|after| id > after) && visible(id) && scope.topology.contains(id)
            });
            if let Some(limit) = limit {
                ids.truncate(limit.get().saturating_add(1));
            }
            return ids;
        }
        let ids = scope.topology.ids_after(after).filter(|&id| visible(id));
        match limit {
            Some(limit) => ids.take(limit.get().saturating_add(1)).collect(),
            None => ids.collect(),
        }
    }

    fn directory(
        &self,
        session_id: &str,
        include_completed: bool,
        include_self: bool,
        only: Option<Vec<AgentId>>,
        cold: bool,
    ) -> Vec<AgentDirectoryEntry> {
        let root_session_id = self.root_session_id(session_id);
        let Some(scope) = self.scopes.get(root_session_id) else {
            return Vec::new();
        };
        let caller = scope.topology.agent_for_session(session_id);
        let ids = only.unwrap_or_else(|| {
            let mut ids = scope.sessions.keys().copied().collect::<Vec<_>>();
            if cold {
                ids.extend(
                    scope
                        .cold
                        .values()
                        .filter_map(|cold| cold.listing.as_deref())
                        .flat_map(|listing| listing.iter().map(|agent| agent.id)),
                );
            }
            ids.sort_unstable();
            ids.dedup();
            ids
        });
        ids.into_iter()
            .filter(|id| include_self || caller != Some(*id))
            .filter_map(|id| {
                let agent = match scope.sessions.get(&id) {
                    Some(session) => {
                        let recoverable_interrupted =
                            matches!(session.status, AgentStatus::Interrupted)
                                && (session.harness().is_some()
                                    || session.stored_runtime.recoverable());
                        if !include_completed
                            && !matches!(
                                session.status,
                                AgentStatus::Pending | AgentStatus::Running
                            )
                            && !recoverable_interrupted
                        {
                            return None;
                        }
                        ListedAgent::of(id, session)
                    }
                    None if cold => {
                        let agent = scope
                            .cold
                            .get(&durable::leaf_of(id))?
                            .listing
                            .as_deref()?
                            .iter()
                            .find(|agent| agent.id == id)?
                            .clone();
                        if !include_completed
                            && !matches!(agent.status, AgentStatus::Pending | AgentStatus::Running)
                        {
                            return None;
                        }
                        agent
                    }
                    None => return None,
                };
                let can_message = caller != Some(id)
                    && agent.recoverable
                    && !matches!(
                        agent.status,
                        AgentStatus::Pending | AgentStatus::Closing | AgentStatus::Closed
                    );
                let can_manage = caller != Some(id)
                    && !matches!(agent.status, AgentStatus::Closing | AgentStatus::Closed)
                    && scope.topology.authorize(session_id, id).is_ok();
                Some(AgentDirectoryEntry {
                    agent_id: id,
                    role: agent.role,
                    task: agent.task,
                    parent_agent_id: agent.parent,
                    status: agent.status,
                    last_output: agent.last_output,
                    can_message,
                    can_manage,
                    model: agent.model,
                    thinking: agent.thinking,
                    reasoning_mode: agent.reasoning_mode,
                    budget_usd: agent.budget_usd,
                    completion_revision: agent.completion_revision,
                    usage: agent.usage,
                    resuming: false,
                })
            })
            .collect()
    }

    fn cold_unlisted(&self, session_id: &str, only: Option<&[AgentId]>) -> Vec<(u64, Arc<str>)> {
        let Some(scope) = self.scopes.get(self.root_session_id(session_id)) else {
            return Vec::new();
        };
        let unlisted = |leaf: &u64| {
            scope
                .cold
                .get(leaf)
                .filter(|cold| cold.listing.is_none())
                .map(|cold| (*leaf, Arc::clone(&cold.key)))
        };
        match only {
            Some(ids) => ids
                .iter()
                .map(|id| durable::leaf_of(*id))
                .collect::<BTreeSet<_>>()
                .iter()
                .filter_map(unlisted)
                .collect(),
            None => scope.cold.keys().filter_map(unlisted).collect(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_message(
        &mut self,
        session_id: &str,
        to: AgentId,
        priority: MessagePriority,
        purpose: MessagePurpose,
        in_reply_to: Option<MessageId>,
        body: String,
        user: bool,
        minted: Option<MessageId>,
    ) -> std::io::Result<PreparedMessage> {
        let root_session_id = self.root_session_id(session_id).to_owned();
        let scope = self
            .scopes
            .get_mut(&root_session_id)
            .ok_or_else(|| std::io::Error::other(format!("unknown agent_id {to}")))?;
        let from = if user {
            MessageSender::User
        } else {
            scope
                .topology
                .agent_for_session(session_id)
                .map_or(MessageSender::Root, |agent_id| MessageSender::Agent {
                    agent_id,
                })
        };
        if from.agent_id() == Some(to) {
            return Err(std::io::Error::other("agents cannot message themselves"));
        }
        if purpose == MessagePurpose::Delegate {
            scope.topology.authorize(session_id, to)?;
        }
        let target = scope
            .sessions
            .get_mut(&to)
            .ok_or_else(|| std::io::Error::other(format!("unknown agent_id {to}")))?;
        if matches!(target.status, AgentStatus::Pending) {
            return Err(std::io::Error::other(format!(
                "agent {to} has not started and cannot receive messages yet"
            )));
        }
        if matches!(target.status, AgentStatus::Closing | AgentStatus::Closed) {
            return Err(std::io::Error::other(format!(
                "agent {to} is {:?} and cannot receive messages",
                target.status
            )));
        }
        let harness = target.harness().cloned().ok_or_else(|| {
            std::io::Error::other(format!(
                "agent {to} has no in-memory runtime history and cannot resume. Call list_agents with include_completed=true and select a recipient with can_message=true, or spawn a replacement agent. Do not retry this recipient while can_message=false."
            ))
        })?;
        self.next_access = self.next_access.wrapping_add(1);
        target.last_used = self.next_access;
        let message = scope
            .messages
            .prepare(from, to, priority, purpose, in_reply_to, body, minted)?;
        Ok(PreparedMessage {
            root_session_id,
            message,
            harness,
        })
    }

    fn commit_message(
        &mut self,
        root_session_id: &str,
        message: AgentMessage,
    ) -> std::io::Result<AgentThread> {
        let scope = self
            .scopes
            .get_mut(root_session_id)
            .ok_or_else(|| std::io::Error::other("subagent scope disappeared"))?;
        Ok(scope.messages.commit(message))
    }

    fn rollback_message(&mut self, root_session_id: &str, id: MessageId) {
        if let Some(scope) = self.scopes.get_mut(root_session_id) {
            let to = scope.messages.message(id).map(|message| message.to);
            scope.messages.rollback(id);
            let recorded = to.and_then(|to| {
                scope
                    .sessions
                    .get(&to)
                    .is_some_and(|session| session.sent.iter().any(|sent| sent.message == id))
                    .then_some(to)
            });
            if let Some(session) = recorded.and_then(|to| scope.sessions.get_mut(&to)) {
                session.sent.retain(|sent| sent.message != id);
            }
        }
    }

    fn record_sent(&mut self, root_session_id: &str, session_id: &str, call: &str, id: MessageId) {
        let Some(scope) = self.scopes.get_mut(root_session_id) else {
            return;
        };
        let Some(to) = scope.messages.message(id).map(|message| message.to) else {
            return;
        };
        let Some(target) = scope.sessions.get_mut(&to) else {
            return;
        };
        let cell = durable::cell_of(call);
        target.sent.retain(|sent| {
            sent.session != session_id
                || (durable::cell_of(&sent.call) == cell && sent.call != call)
        });
        target.sent.push(durable::Sent {
            session: session_id.to_owned(),
            call: call.to_owned(),
            message: id,
            disposition: None,
        });
    }

    fn begin_delegation(
        &mut self,
        root_session_id: &str,
        id: MessageId,
    ) -> Option<(DelegationChange, AgentDescriptor)> {
        let scope = self.scopes.get_mut(root_session_id)?;
        let message = scope.messages.message(id)?;
        if message.purpose != MessagePurpose::Delegate {
            return None;
        }
        let target = scope.sessions.get_mut(&message.to)?;
        target.delegated_turn = true;
        let previous_task = std::mem::replace(&mut target.descriptor.task, message.body);
        Some((
            DelegationChange {
                target: message.to,
                previous_task,
            },
            target.descriptor.clone(),
        ))
    }

    fn rollback_delegation(
        &mut self,
        root_session_id: &str,
        change: DelegationChange,
    ) -> Option<AgentDescriptor> {
        let target = self
            .scopes
            .get_mut(root_session_id)?
            .sessions
            .get_mut(&change.target)?;
        target.delegated_turn = false;
        target.descriptor.task = change.previous_task;
        Some(target.descriptor.clone())
    }

    fn thread_for_message(&self, root_session_id: &str, id: MessageId) -> Option<AgentThread> {
        self.scopes
            .get(root_session_id)
            .and_then(|scope| scope.messages.thread_for_message(id))
    }

    fn mark_message_admitted(
        &mut self,
        root_session_id: &str,
        id: MessageId,
        disposition: MessageDisposition,
    ) {
        if let Some(scope) = self.scopes.get_mut(root_session_id) {
            scope.messages.mark_admitted(id, disposition);
            let Some(to) = scope.messages.message(id).map(|message| message.to) else {
                return;
            };
            let recorded = scope.sessions.get(&to).is_some_and(|session| {
                session
                    .sent
                    .iter()
                    .any(|sent| sent.message == id && sent.disposition.is_none())
            });
            if recorded && let Some(session) = scope.sessions.get_mut(&to) {
                for sent in &mut session.sent {
                    if sent.message == id {
                        sent.disposition = Some(disposition);
                    }
                }
            }
        }
    }

    fn mark_message_terminal(&mut self, root_session_id: &str, id: MessageId) {
        if let Some(scope) = self.scopes.get_mut(root_session_id) {
            scope.messages.mark_terminal(id);
        }
    }

    fn summaries(&self, session_id: &str, ids: &[AgentId]) -> std::io::Result<Vec<AgentSummary>> {
        let root_session_id = self.root_session_id(session_id);
        for &id in ids {
            self.authorize(session_id, id)?;
        }
        self.summaries_in_scope(root_session_id, ids)
    }

    fn wait_snapshot(
        &self,
        session_id: &str,
        ids: &[AgentId],
    ) -> std::io::Result<Vec<(AgentSummary, u64)>> {
        let summaries = self.summaries(session_id, ids)?;
        let sessions = &self
            .scopes
            .get(self.root_session_id(session_id))
            .ok_or_else(|| std::io::Error::other("subagent scope disappeared"))?
            .sessions;
        Ok(summaries
            .into_iter()
            .map(|summary| {
                let revision = sessions.get(&summary.agent_id).map_or(0, |session| {
                    session
                        .settled_revision
                        .unwrap_or(session.next_instruction_revision)
                });
                (summary, revision)
            })
            .collect())
    }

    fn summaries_in_scope(
        &self,
        root_session_id: &str,
        ids: &[AgentId],
    ) -> std::io::Result<Vec<AgentSummary>> {
        let scope = self
            .scopes
            .get(root_session_id)
            .ok_or_else(|| std::io::Error::other("subagent scope disappeared"))?;
        ids.iter()
            .map(|id| {
                scope
                    .sessions
                    .get(id)
                    .map(ChildSession::summary)
                    .ok_or_else(|| std::io::Error::other(format!("unknown agent_id {id}")))
            })
            .collect()
    }

    fn request_interrupt(
        &mut self,
        session_id: &str,
        id: AgentId,
    ) -> std::io::Result<InterruptRequest> {
        let root_session_id = self.authorize(session_id, id)?;
        let ids = self.subtree_shutdown_order(&root_session_id, id)?;
        let held = self.hold_unstarted(&root_session_id, &ids);
        Ok((root_session_id, ids, held))
    }

    fn request_close(&mut self, session_id: &str, id: AgentId) -> std::io::Result<CloseRequest> {
        let root_session_id = self.authorize(session_id, id)?;
        let ids = self.subtree_shutdown_order(&root_session_id, id)?;
        let harnesses = self.harnesses(&root_session_id, &ids)?;
        let status_updates = self.closing_updates(&root_session_id, &ids);
        Ok(CloseRequest {
            root_session_id,
            ids,
            harnesses,
            status_updates,
        })
    }

    fn closing_updates(
        &self,
        root_session_id: &str,
        ids: &[AgentId],
    ) -> Vec<(AgentId, AgentStatus, Arc<AgentMarks>)> {
        let Some(scope) = self.scopes.get(root_session_id) else {
            return Vec::new();
        };
        ids.iter()
            .filter_map(|id| {
                let session = scope
                    .sessions
                    .get(id)
                    .filter(|session| matches!(session.status, AgentStatus::Closing))?;
                Some((*id, AgentStatus::Closing, Arc::clone(&session.marks)))
            })
            .collect()
    }

    fn request_close_all(&mut self, session_id: &str) -> std::io::Result<CloseRequest> {
        let root_session_id = self.root_session_id(session_id).to_owned();
        let ids = {
            let scope = self.scope_mut(&root_session_id);
            if !scope.life.closing() {
                scope.life = ScopeLife::Closing;
            }
            let mut ids = scope.topology.all_postorder();
            ids.retain(|id| scope.sessions.get(id).is_some());
            ids
        };
        let harnesses = self.harnesses(&root_session_id, &ids)?;
        let status_updates = self.closing_updates(&root_session_id, &ids);
        Ok(CloseRequest {
            root_session_id,
            ids,
            harnesses,
            status_updates,
        })
    }

    fn request_interrupt_all(&mut self, session_id: &str) -> InterruptRequest {
        let root_session_id = self.root_session_id(session_id).to_owned();
        let mut ids = self
            .scopes
            .get(&root_session_id)
            .map(|scope| scope.sessions.keys().copied().collect::<Vec<_>>())
            .unwrap_or_default();
        ids.sort_unstable();
        let held = self.hold_unstarted(&root_session_id, &ids);
        (root_session_id, ids, held)
    }

    fn hold_unstarted(&mut self, root_session_id: &str, ids: &[AgentId]) -> Held {
        let Some(scope) = self.scopes.get_mut(root_session_id) else {
            return Vec::new();
        };
        ids.iter()
            .filter_map(|id| {
                let session = scope.sessions.get_mut(id)?;
                if session.active()
                    || session.harness().is_some()
                    || !matches!(session.status, AgentStatus::Pending)
                    || !matches!(session.stored_runtime, StoredRuntime::Unstarted(_))
                {
                    return None;
                }
                session.status = AgentStatus::Interrupted;
                let settled = session.next_instruction_revision.saturating_add(1);
                session.next_instruction_revision = settled;
                session.settled_revision = Some(settled);
                let completion = session.descriptor.parent.is_none().then_some(settled);
                if let Some(revision) = completion {
                    session.settle_completion(revision);
                }
                Some((*id, completion, Arc::clone(&session.marks)))
            })
            .collect()
    }

    fn release_unstarted(
        &mut self,
        session_id: &str,
        id: AgentId,
    ) -> Option<(String, Arc<AgentMarks>)> {
        let root = self.root_session_id(session_id).to_owned();
        let session = self.scopes.get_mut(&root)?.sessions.get_mut(&id)?;
        if session.active()
            || session.harness().is_some()
            || !matches!(session.status, AgentStatus::Interrupted)
            || !matches!(session.stored_runtime, StoredRuntime::Unstarted(_))
        {
            return None;
        }
        session.status = AgentStatus::Pending;
        let marks = Arc::clone(&session.marks);
        Some((root, marks))
    }

    fn harnesses(
        &mut self,
        root_session_id: &str,
        ids: &[AgentId],
    ) -> std::io::Result<Vec<HarnessHandle>> {
        let scope = self
            .scopes
            .get_mut(root_session_id)
            .ok_or_else(|| std::io::Error::other("subagent scope disappeared"))?;
        let mut harnesses = Vec::new();
        for id in ids {
            let session = scope
                .sessions
                .get_mut(id)
                .ok_or_else(|| std::io::Error::other(format!("unknown agent_id {id}")))?;
            if !matches!(session.status, AgentStatus::Closed) {
                session.status = AgentStatus::Closing;
            }
            harnesses.extend(session.harness().into_iter().cloned());
        }
        Ok(harnesses)
    }

    fn finish_close(
        &mut self,
        root_session_id: &str,
        ids: &[AgentId],
    ) -> std::io::Result<ClosedSessions> {
        let scope = self
            .scopes
            .get_mut(root_session_id)
            .ok_or_else(|| std::io::Error::other("subagent scope disappeared"))?;
        let mut harness_tasks = Vec::new();
        let mut event_tasks = Vec::new();
        for id in ids {
            let session = scope
                .sessions
                .get_mut(id)
                .ok_or_else(|| std::io::Error::other(format!("unknown agent_id {id}")))?;
            if session.active() {
                return Err(std::io::Error::other(format!(
                    "agent {id} is still running"
                )));
            }
            session.residency = Residency::Detached;
            harness_tasks.extend(session.harness_task.take());
            event_tasks.extend(session.event_task.take());
            session.status = AgentStatus::Closed;
        }
        let summaries = ids
            .iter()
            .filter_map(|id| scope.sessions.get(id).map(ChildSession::summary))
            .collect();
        Ok(ClosedSessions {
            summaries,
            harness_tasks,
            event_tasks,
        })
    }

    fn interrupt_active(
        &mut self,
        root_session_id: &str,
        ids: &[AgentId],
        mut told: Told,
    ) -> std::io::Result<(bool, Vec<HarnessHandle>, Vec<AgentId>, Told)> {
        let scope = self
            .scopes
            .get_mut(root_session_id)
            .ok_or_else(|| std::io::Error::other("subagent scope disappeared"))?;
        let mut inactive = true;
        let mut harnesses = Vec::new();
        let mut asleep = Vec::new();
        for id in ids {
            let Some(session) = scope.sessions.get_mut(id) else {
                continue;
            };
            let Some(turn) = session.turn.as_mut() else {
                continue;
            };
            inactive = false;
            turn.interrupted = true;
            if let Some(harness) = session.harness() {
                if told.stopped.insert(*id) {
                    harnesses.push(harness.clone());
                }
            } else if session.hibernated.is_some() && told.woken.insert(*id) {
                asleep.push(*id);
            }
        }
        Ok((inactive, harnesses, asleep, told))
    }

    fn all_inactive(&self, root_session_id: &str, ids: &[AgentId]) -> std::io::Result<bool> {
        let scope = self
            .scopes
            .get(root_session_id)
            .ok_or_else(|| std::io::Error::other("subagent scope disappeared"))?;
        Ok(ids.iter().all(|id| {
            scope
                .sessions
                .get(id)
                .is_some_and(|session| !session.active())
        }))
    }

    fn take_resident_evictions(
        &mut self,
        mailbox: &StateMailbox,
        root_session_id: &str,
        limit: usize,
    ) -> Vec<ResidentEviction> {
        let Some(scope) = self.scopes.get_mut(root_session_id) else {
            return Vec::new();
        };
        scope.sessions.refresh();
        let excess = scope.sessions.resident.len().saturating_sub(limit);
        let sessions = &scope.sessions;
        let candidates = sessions
            .idle
            .iter()
            .filter_map(|&(_, id)| {
                let session = sessions.get(&id)?;
                if scope.messages.has_pending_for(id)
                    || !session
                        .harness()
                        .is_some_and(|harness| !harness.answering_side_questions())
                {
                    return None;
                }
                if scope.holds_descendants(id)? {
                    return None;
                }
                session.claim.admits(ClaimKind::Move).then_some(id)
            })
            .take(excess)
            .collect::<Vec<_>>();
        let mut evictions = Vec::with_capacity(candidates.len());
        for id in candidates {
            let Some(held) = scope.claim(BTreeMap::from([(id, ClaimKind::Move)])) else {
                continue;
            };
            let lock = Claimed {
                state: mailbox.clone(),
                root: root_session_id.to_owned(),
                held,
            };
            let Some(session) = scope.sessions.get_mut(&id) else {
                continue;
            };
            match std::mem::replace(&mut session.residency, Residency::Evicted) {
                Residency::Resident(harness) => evictions.push(ResidentEviction {
                    id,
                    harness,
                    marks: Arc::clone(&session.marks),
                    _lock: lock,
                }),
                Residency::Detached | Residency::Evicted => {
                    session.residency = Residency::Detached;
                }
            }
        }
        evictions
    }

    fn subtree_shutdown_order(
        &self,
        root_session_id: &str,
        id: AgentId,
    ) -> std::io::Result<Vec<AgentId>> {
        self.scopes
            .get(root_session_id)
            .ok_or_else(|| std::io::Error::other("subagent scope disappeared"))?
            .topology
            .subtree_postorder(id)
    }

    fn authorize(&self, session_id: &str, id: AgentId) -> std::io::Result<String> {
        let root_session_id = self.root_session_id(session_id);
        self.scopes
            .get(root_session_id)
            .ok_or_else(|| crate::task_tree::unknown_agent(id))?
            .topology
            .authorize(session_id, id)?;
        Ok(root_session_id.to_owned())
    }

    fn root_session_id<'a>(&'a self, session_id: &'a str) -> &'a str {
        self.root_by_session
            .get(session_id)
            .map_or(session_id, String::as_str)
    }

    fn scope_mut(&mut self, root_session_id: &str) -> &mut AgentScope {
        self.scopes.entry(root_session_id.to_owned()).or_default()
    }
}

pub type AgentWait = (
    Vec<AgentSummary>,
    HashSet<AgentId>,
    bool,
    Option<Arc<dyn ToolReceipt>>,
);

pub(crate) const AGENT_STOP_TIMEOUT: Duration = Duration::from_secs(30);

const MAX_COMPLETION_COALESCE: Duration = Duration::from_secs(15);

#[doc(hidden)]
pub fn completion_coalesce_delay_for_sim(elapsed: Duration) -> Duration {
    elapsed.min(MAX_COMPLETION_COALESCE)
}

const IDLE_WAIT_LIMIT: u32 = 2;

fn board_status(board: &crate::coordination::BoardAgents, id: AgentId, status: &mut AgentStatus) -> bool {
    if matches!(
        status,
        AgentStatus::Completed { .. } | AgentStatus::Failed { .. }
    ) {
        match board.get(&id) {
            Some(Some(AgentStatus::Closed)) | None => {}
            Some(Some(finished)) => {
                let replaced = *finished != *status;
                finished.clone_into(status);
                return replaced;
            }
            Some(None) => {
                *status = AgentStatus::Running;
                return true;
            }
        }
    }
    false
}

fn distinct(ids: &[AgentId]) -> Vec<AgentId> {
    if crate::sim::mutated(crate::sim::Mutation::WaitRepeatsIds) {
        return ids.to_vec();
    }
    let mut seen = HashSet::with_capacity(ids.len());
    ids.iter().copied().filter(|id| seen.insert(*id)).collect()
}

#[derive(Clone)]
enum WaitReport {
    Notice(u64),
    Wait(u64, Option<Arc<Signal>>),
}

impl WaitReport {
    fn mark(&self) -> u64 {
        match self {
            Self::Notice(mark) | Self::Wait(mark, _) => *mark,
        }
    }

    fn reported(&self, mark: u64, unread: bool, releases: &mut Vec<Arc<Signal>>) -> bool {
        if self.mark() != mark {
            return false;
        }
        if !unread {
            return true;
        }
        if crate::sim::mutated(crate::sim::Mutation::WaitRepeatsUnread) {
            return false;
        }
        match self {
            Self::Notice(_) => false,
            Self::Wait(_, None) => true,
            Self::Wait(_, Some(signal)) => {
                if signal.is_fired() {
                    return false;
                }
                releases.push(Arc::clone(signal));
                true
            }
        }
    }
}

fn wait_mark(status: &AgentStatus, revision: u64) -> u64 {
    use std::hash::{Hash as _, Hasher as _};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    revision.hash(&mut hasher);
    serde_json::to_string(status)
        .unwrap_or_default()
        .hash(&mut hasher);
    hasher.finish()
}

fn steerable(state: &RegistryState, root: &str, id: AgentId) -> Option<String> {
    let scope = state.scopes.get(root)?;
    let session = scope.sessions.get(&id)?;
    (scope.paused == 0 && !scope.life.closing() && session.status == AgentStatus::Running)
        .then(|| session.descriptor.session_id.clone())
}

impl Registry {
    fn shared(&self) -> Option<Arc<Self>> {
        self.this.get().and_then(Weak::upgrade)
    }

    pub(super) fn new(
        updates: mpsc::UnboundedSender<ScopedAgentUpdate>,
        max_concurrency: usize,
    ) -> Self {
        let (revision, _) = watch::channel(0);
        let (unstarted, unstarted_queue) = mpsc::unbounded_channel();
        Self {
            id: SubagentRuntimeId::next(),
            spawn_router: Atom::default(),
            providers_loader: Atom::default(),
            state: StateMailbox::default(),
            updates,
            revision,
            capacity: Capacity::new(max_concurrency),
            queue_spawns: AtomicBool::new(false),
            unstarted,
            unstarted_queue: nanocode_sync::Slot::new(Some(unstarted_queue)),
            session_handles: Atom::default(),
            roots: Atom::default(),
            max_resident: AtomicUsize::new(crate::DEFAULT_MAX_RESIDENT_SUBAGENTS),
            max_resident_explicit: std::sync::atomic::AtomicBool::new(false),
            hibernation: AtomicBool::new(false),
            scope_locks: Atom::default(),
            store: Atom::default(),
            journals: Atom::default(),
            claims: Atom::default(),
            journal_writer: std::sync::atomic::AtomicBool::new(false),
            journal_writers: Atom::default(),
            steer_watchers: Atom::default(),
            checkpoints: Atom::default(),
            checkpoint_changes: Atom::default(),
            pending_resume: Atom::default(),
            manual_resume: std::sync::atomic::AtomicBool::new(false),
            deferred_restore: AtomicBool::new(false),
            pending_restores: Atom::default(),
            gate_facts: Atom::default(),
            remote_reruns: AtomicBool::new(false),
            pending_facts: Atom::default(),
            journal_version: std::sync::atomic::AtomicU32::new(durable::JOURNAL_VERSION),
            deferred_resume: Atom::default(),
            deferred_work: Atom::default(),
            wait_reported: Atom::default(),
            idle_waits: Atom::default(),
            this: std::sync::OnceLock::new(),
            completion_retries: Atom::default(),
            completion_batches: Atom::default(),
            completion_routes: Atom::default(),
            completion_wakes: Atom::default(),
            result_readers: Atom::default(),
            root_watches: Atom::default(),
            running_roots: Atom::default(),
            parent_resolver: Atom::default(),
            coordination: Atom::default(),
            session_released: Atom::default(),
            pending_turns: Atom::default(),
            remote_reattach: Atom::default(),
            spawn_policy: Atom::default(),
        }
    }

    pub fn set_coordination(&self, coordination: Option<Arc<dyn crate::coordination::Coordination>>) {
        if let (Some(next), Some(this)) = (&coordination, self.this.get()) {
            next.attach(Weak::clone(this));
        }
        let next = coordination
            .as_ref()
            .map(|next| Arc::as_ptr(next).cast::<()>());
        let previous = Option::clone(&self.coordination.set(coordination));
        if let Some(previous) = previous
            && Some(Arc::as_ptr(&previous).cast::<()>()) != next
        {
            previous.detach();
        }
    }

    pub(super) fn coordinate(&self, root_session_id: &str, update: &AgentUpdate) {
        if let Some(coordination) = Option::clone(&self.coordination.get()) {
            coordination.observe(root_session_id, update);
        }
    }

    pub(super) async fn board_steers(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
        priority: MessagePriority,
    ) {
        let Some(coordination) = Option::clone(&self.coordination.get()) else {
            return;
        };
        let root = root_session_id.to_owned();
        let session = self
            .state
            .call(move |state| steerable(state, &root, id))
            .await;
        let Some(session) = session else {
            return;
        };
        let Ok(steers) = coordination.steers(&session).await else {
            return;
        };
        let root = root_session_id.to_owned();
        let ordered = self
            .in_scope_order(root_session_id, Footprint::Agent(id), move |registry| {
                Box::pin(async move {
                    Staged::Stopping(Box::pin(async move {
                        registry.deliver_steers(&root, id, priority, steers).await;
                    }))
                })
            })
            .await;
        if let Err(error) = ordered {
            nanocode_trace::debug!(%error, %id, "board steers were not delivered");
        }
    }

    async fn deliver_steers(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
        priority: MessagePriority,
        steers: Vec<String>,
    ) {
        for body in steers {
            let root = root_session_id.to_owned();
            if self
                .state
                .call(move |state| steerable(state, &root, id))
                .await
                .is_none()
            {
                return;
            }
            let _ = self
                .deliver_message(
                    root_session_id,
                    None,
                    id,
                    priority,
                    MessagePurpose::Coordinate,
                    None,
                    body,
                    false,
                )
                .await;
        }
    }

    pub(super) async fn briefed(&self, session_id: &str, task: &str) -> std::io::Result<String> {
        let Some(coordination) = Option::clone(&self.coordination.get()) else {
            return Ok(task.to_owned());
        };
        match coordination.brief(session_id).await {
            Ok(brief) => Ok(brief.unwrap_or_else(|| task.to_owned())),
            Err(error) => Err(std::io::Error::other(error)),
        }
    }

    async fn board_agents(
        &self,
        root_session_id: &str,
    ) -> std::io::Result<Option<crate::coordination::BoardAgents>> {
        let Some(coordination) = Option::clone(&self.coordination.get()) else {
            return Ok(None);
        };
        coordination
            .agents(root_session_id)
            .await
            .map(Some)
            .map_err(|error| std::io::Error::other(format!("subagent board read: {error}")))
    }

    async fn board_listed(
        &self,
        root_session_id: &str,
        entries: Vec<AgentDirectoryEntry>,
    ) -> std::io::Result<Vec<AgentDirectoryEntry>> {
        if entries.is_empty() {
            return Ok(entries);
        }
        let Some(board) = self.board_agents(root_session_id).await? else {
            return Ok(entries);
        };
        Ok(entries
            .into_iter()
            .filter(|entry| board.contains_key(&entry.agent_id))
            .map(|mut entry| {
                board_status(&board, entry.agent_id, &mut entry.status);
                entry
            })
            .collect())
    }

    pub fn set_parent_resolver(&self, resolver: ParentResolver) {
        self.parent_resolver.set(Some(resolver));
    }

    pub fn set_session_released(&self, released: SessionReleased) {
        self.session_released.set(Some(released));
    }

    pub fn set_pending_turn_resolver(&self, resolver: PendingTurnResolver) {
        self.pending_turns.set(Some(resolver));
    }

    pub fn set_remote_reattach_resolver(&self, resolver: RemoteReattachResolver) {
        self.remote_reattach.set(Some(resolver));
    }

    pub(crate) async fn can_reattach_remote(&self, session_id: &str, request_id: &str) -> bool {
        if crate::sim::mutated(crate::sim::Mutation::FactsReattachAlways) {
            return true;
        }
        if crate::sim::mutated(crate::sim::Mutation::FactsReattachIgnored) {
            return false;
        }
        let Some(resolver) = Option::clone(&self.remote_reattach.get()) else {
            return false;
        };
        let Some(check) = resolver(session_id, request_id) else {
            return false;
        };
        match check.await {
            Ok(reattach) => reattach,
            Err(error) => {
                nanocode_trace::warn!(%error, session_id, request_id, "could not check whether a remote child turn can reattach; leaving it interrupted");
                false
            }
        }
    }

    pub(crate) fn continues_root(&self) -> bool {
        self.parent_resolver.read(Option::is_some)
    }

    fn store_for(&self, root_session_id: &str) -> Option<Arc<dyn SubagentStore>> {
        if self.keeps_only_facts(root_session_id) {
            return None;
        }
        self.journals
            .read(|journals| journals.get(root_session_id).cloned())
            .or_else(|| Option::clone(&self.store.get()))
    }

    pub fn reserve_journal(
        &self,
        root_session_id: &str,
        journal: nanocode_agent_core::backend::ChildJournal,
    ) -> bool {
        self.claims
            .try_update(|claims| {
                (!claims.restored.contains_key(root_session_id)
                    && !claims.reserved.contains_key(root_session_id))
                .then(|| {
                    claims
                        .reserved
                        .insert(root_session_id.to_owned(), journal.clone());
                })
            })
            .is_some()
    }

    pub fn release_journal(
        &self,
        root_session_id: &str,
        journal: &nanocode_agent_core::backend::ChildJournal,
    ) {
        self.claims.update(|claims| {
            if claims
                .reserved
                .get(root_session_id)
                .is_some_and(|reserved| {
                    std::ptr::addr_eq(
                        Arc::as_ptr(&reserved.store()),
                        Arc::as_ptr(&journal.store()),
                    )
                })
            {
                claims.reserved.remove(root_session_id);
            }
        });
    }

    #[must_use]
    pub fn keeps_only_facts(&self, root_session_id: &str) -> bool {
        self.claims
            .read(|claims| claims.facts.contains_key(root_session_id))
    }

    pub fn set_remote_reruns(&self, reruns: bool) {
        self.remote_reruns.store(reruns, Ordering::Release);
    }

    pub(crate) fn remote_reruns(&self) -> bool {
        self.remote_reruns.load(Ordering::Acquire)
    }

    pub fn keep_gate_facts(&self, host: crate::facts::Host) {
        self.gate_facts.set(Some(Arc::new(host)));
    }

    pub fn keep_facts(&self, root_session_id: &str, host: crate::facts::Host) {
        let host = Arc::new(host);
        self.claims.update(|claims| {
            claims.facts.insert(root_session_id.to_owned(), ());
            claims
                .hosts
                .insert(root_session_id.to_owned(), Arc::clone(&host));
        });
    }

    pub async fn facts_remote_call(
        &self,
        session_id: &str,
        call_id: &str,
        tool: &str,
        input: Option<Box<serde_json::value::RawValue>>,
        output: Option<String>,
        revision: Option<u64>,
    ) -> std::io::Result<()> {
        use crate::facts::{SEND, SPAWN, SUBMIT};
        self.facts_remote(session_id);
        if !matches!(tool, SPAWN | SEND | SUBMIT)
            || crate::sim::mutated(crate::sim::Mutation::FactsRemoteCallsUnlogged)
            || (tool == SEND && crate::sim::mutated(crate::sim::Mutation::FactsRemoteSendsUnlogged))
        {
            return Ok(());
        }
        let root = self.root_of(session_id);
        if !self.keeps_only_facts(&root) {
            return Ok(());
        }
        let Some(host) = self.claims.read(|claims| claims.hosts.get(&root).cloned()) else {
            return Ok(());
        };
        crate::facts::record_remote_call(
            &*host.logs,
            session_id,
            call_id,
            tool,
            input,
            output,
            revision,
        )
        .await
            .map_err(std::io::Error::other)
    }

    fn facts_remote(&self, session_id: &str) {
        self.claims.update(|claims| {
            claims.remote.insert(session_id.to_owned(), ());
        });
    }

    fn facts_is_remote(&self, session_id: &str) -> bool {
        self.claims
            .read(|claims| claims.remote.contains_key(session_id))
    }

    async fn facts_record_settled(&self, root_session_id: &str, id: AgentId) {
        if !self.keeps_only_facts(root_session_id)
            || crate::sim::mutated(crate::sim::Mutation::FactsSettleUnlogged)
        {
            return;
        }
        let Some(host) = self
            .claims
            .read(|claims| claims.hosts.get(root_session_id).cloned())
        else {
            return;
        };
        let root = root_session_id.to_owned();
        let Some((session_id, status, revision, usage)) = self
            .state
            .call(move |state| {
                let session = state.scopes.get(&root)?.sessions.get(&id)?;
                matches!(
                    session.status,
                    AgentStatus::Completed { .. }
                        | AgentStatus::Failed { .. }
                        | AgentStatus::Interrupted
                )
                .then(|| {
                    Some((
                        session.descriptor.session_id.clone(),
                        session.status.clone(),
                        session.settled_revision?,
                        session.usage.clone(),
                    ))
                })
                .flatten()
            })
            .await
        else {
            return;
        };
        let local = !self.facts_is_remote(&session_id);
        if let Err(error) = crate::facts::record_settled(
            &*host.logs,
            &session_id,
            revision,
            Some(&status),
            usage,
            local,
        )
        .await
        {
            nanocode_trace::warn!(%error, %root_session_id, "could not record a settled subagent");
        }
    }

    pub async fn facts_remote_dispatched(
        &self,
        session_id: &str,
        request_id: &str,
    ) -> std::io::Result<()> {
        self.facts_remote(session_id);
        if crate::sim::mutated(crate::sim::Mutation::FactsDispatchUnlogged)
            || crate::harness::delivers(request_id, session_id).is_empty()
        {
            return Ok(());
        }
        let root = self.root_of(session_id);
        if !self.keeps_only_facts(&root) {
            return Ok(());
        }
        let Some(host) = self.claims.read(|claims| claims.hosts.get(&root).cloned()) else {
            return Ok(());
        };
        crate::facts::record_dispatched(&*host.logs, session_id, request_id)
            .await
            .map_err(std::io::Error::other)
    }

    pub async fn facts_remote_dispatching(
        &self,
        session_id: &str,
        request_id: &str,
    ) -> std::io::Result<()> {
        self.facts_remote(session_id);
        if crate::sim::mutated(crate::sim::Mutation::FactsCutUnlogged)
            || request_id.starts_with("subagent-steer:")
            || !crate::harness::delivers(request_id, session_id).is_empty()
        {
            return Ok(());
        }
        let root = self.root_of(session_id);
        if !self.keeps_only_facts(&root) {
            return Ok(());
        }
        let Some(host) = self.claims.read(|claims| claims.hosts.get(&root).cloned()) else {
            return Ok(());
        };
        crate::facts::record_dispatched(&*host.logs, session_id, request_id)
            .await
            .map_err(std::io::Error::other)
    }

    pub(crate) fn facts_host(&self, session_id: &str) -> Option<Arc<crate::facts::Host>> {
        let root = self.root_of(session_id);
        self.claims.read(|claims| claims.hosts.get(&root).cloned())
    }

    pub(crate) fn facts_child(&self, caller: &str, call: Option<&str>) -> Option<String> {
        let call = call?;
        (self.keeps_only_facts(&self.root_of(caller))
            && !crate::sim::mutated(crate::sim::Mutation::FactsChildUnkeyed))
        .then(|| crate::facts::child_state(caller, call))
    }

    pub(crate) async fn facts_spawns(
        &self,
        caller: &str,
    ) -> std::io::Result<Option<crate::facts::Ledger>> {
        let root = self.root_of(caller);
        if !self.keeps_only_facts(&root) {
            return Ok(None);
        }
        let Some(host) = self.claims.read(|claims| claims.hosts.get(&root).cloned()) else {
            return Ok(None);
        };
        let (ledger, held) = crate::facts::Ledger::open(&*host.logs, caller)
            .await
            .map_err(std::io::Error::other)?;
        let op = self.claims.update(|claims| {
            let op = claims.spawn_ops.get(caller).copied().unwrap_or(0).max(held);
            claims.spawn_ops.insert(caller.to_owned(), op + 1);
            op
        });
        assert!(op >= held, "a spawn record never reuses a recorded op");
        Ok(Some(ledger.at(op)))
    }

    pub(crate) fn facts_sent(&self, root_session_id: &str, id: MessageId, from: &str, call: &str) {
        if !self
            .claims
            .read(|claims| claims.hosts.contains_key(root_session_id))
        {
            return;
        }
        self.claims.update(|claims| {
            claims.sends.insert(
                (root_session_id.to_owned(), id),
                (from.to_owned(), call.to_owned()),
            );
        });
    }

    pub(crate) async fn facts_messages(&self, root_session_id: &str, used: u64) {
        if crate::sim::mutated(crate::sim::Mutation::FactsMessageIdsReused) {
            return;
        }
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| state.scope_mut(&root).messages.reserve(used))
            .await;
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn restore_fact_message(
        &self,
        session_id: &str,
        id: MessageId,
        thread_id: Option<ThreadId>,
        to: AgentId,
        priority: MessagePriority,
        purpose: MessagePurpose,
        in_reply_to: Option<MessageId>,
        body: String,
    ) {
        if crate::sim::mutated(crate::sim::Mutation::FactsMessageThreadsSkipped) {
            return;
        }
        let session = session_id.to_owned();
        self.state
            .call(move |state| {
                let root = state.root_session_id(&session).to_owned();
                let Some(scope) = state.scopes.get_mut(&root) else {
                    return;
                };
                let from = scope
                    .topology
                    .agent_for_session(&session)
                    .map_or(MessageSender::Root, |agent_id| MessageSender::Agent {
                        agent_id,
                    });
                scope.messages.restore_fact_message(
                    id,
                    thread_id,
                    from,
                    to,
                    priority,
                    purpose,
                    in_reply_to,
                    body,
                );
            })
            .await;
    }

    pub(crate) fn facts_reopened(&self, root_session_id: &str, tree: &crate::facts::Tree) {
        let delivered = Arc::new(tree.delivered.clone());
        let open: Vec<(String, (String, serde_json::Value))> = tree
            .children
            .iter()
            .filter(|child| child.started && !child.cut)
            .filter_map(|child| {
                let (turn, value) = child.open.as_ref()?;
                let value = serde_json::from_slice(value).ok()?;
                Some((child.state.clone(), (turn.clone(), value)))
            })
            .collect();
        self.claims.update(|claims| {
            claims
                .delivered
                .insert(root_session_id.to_owned(), Arc::clone(&delivered));
            for (state, turn) in &open {
                claims.open.insert(state.clone(), turn.clone());
            }
            for state in &tree.remote {
                claims.remote.insert(state.clone(), ());
            }
        });
    }

    pub(crate) async fn facts_cut(&self, root_session_id: &str, id: AgentId, persist: bool) {
        let root = root_session_id.to_owned();
        let held = self
            .state
            .call(move |state| {
                let session = state
                    .scopes
                    .get_mut(&root)
                    .and_then(|scope| scope.sessions.get_mut(&id))
                    .filter(|session| {
                        !session.active() && matches!(session.status, AgentStatus::Pending)
                    })?;
                session.status = AgentStatus::Interrupted;
                let settled = session.next_instruction_revision.saturating_add(1);
                session.next_instruction_revision = settled;
                session.settled_revision = Some(settled);
                let completion = session.descriptor.parent.is_none().then_some(settled);
                if let Some(revision) = completion {
                    session.settle_completion(revision);
                }
                Some((id, completion, Arc::clone(&session.marks)))
            })
            .await;
        if let Some((id, completion, lane)) = held {
            if persist {
                self.settle_held(root_session_id, vec![(id, completion, lane)]);
            } else {
                self.enqueue_status(
                    root_session_id,
                    id,
                    lane,
                    OrderedJob::notification(AgentStatus::Interrupted, completion),
                );
            }
        }
        self.changed();
    }

    pub(crate) async fn facts_settled(
        &self,
        root_session_id: &str,
        id: AgentId,
        output: serde_json::Value,
        submitted: Option<u64>,
        finished: u64,
        recorded: Option<(u64, serde_json::Value)>,
    ) {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                if let Some(session) = state
                    .scopes
                    .get_mut(&root)
                    .and_then(|scope| scope.sessions.get_mut(&id))
                    .filter(|session| matches!(session.status, AgentStatus::Pending))
                {
                    let recorded = recorded
                        .filter(|(revision, _)| submitted.is_none_or(|value| value <= *revision))
                        .and_then(|(revision, status)| {
                            serde_json::from_value::<AgentStatus>(status)
                                .ok()
                                .map(|status| (revision, status))
                        });
                    let settled = match recorded {
                        Some((revision, status)) => {
                            session.last_output = match &status {
                                AgentStatus::Completed { output } => Some(output.clone()),
                                AgentStatus::Interrupted => submitted
                                    .filter(|_| {
                                        !crate::sim::mutated(
                                            crate::sim::Mutation::FactsLastOutputDropped,
                                        )
                                    })
                                    .map(|_| output.clone()),
                                _ => None,
                            };
                            session.status = status;
                            revision
                        }
                        None => {
                            session.status = complete_session(session, submitted.map(|_| output));
                            submitted.unwrap_or(finished)
                        }
                    };
                    if settled > 0 {
                        session.next_instruction_revision =
                            session.next_instruction_revision.max(finished).max(settled);
                        session.settled_revision = Some(settled);
                    }
                }
            })
            .await;
        self.changed();
    }

    pub(crate) fn facts_delivered(&self, session_id: &str, to: &str, call: &str) -> bool {
        let root = self.root_of(session_id);
        self.claims.read(|claims| {
            claims.delivered.get(&root).is_some_and(|delivered| {
                delivered.contains(&(to.to_owned(), session_id.to_owned(), call.to_owned()))
            })
        })
    }

    pub(crate) async fn agent_for_session(
        &self,
        root_session_id: &str,
        session_id: &str,
    ) -> Option<AgentId> {
        let root = root_session_id.to_owned();
        let session = session_id.to_owned();
        self.state
            .call(move |state| {
                state
                    .scopes
                    .get(&root)?
                    .topology
                    .agent_for_session(&session)
            })
            .await
    }

    pub(crate) async fn facts_of(
        &self,
        root_session_id: &str,
        id: AgentId,
        messages: Vec<MessageId>,
    ) -> Option<(Option<crate::facts::ChildOf>, Vec<(String, String)>)> {
        let root = root_session_id.to_owned();
        let of = self
            .state
            .call(move |state| {
                let session = state.scopes.get(&root)?.sessions.get(&id)?;
                let of = session
                    .spawned
                    .as_ref()
                    .map(|spawned| crate::facts::ChildOf {
                        agent_id: id,
                        parent: spawned.session.clone(),
                        call: spawned.call.clone(),
                    });
                Some(of)
            })
            .await?;
        let sends = self.claims.update(|claims| {
            messages
                .iter()
                .filter_map(|message| claims.sends.remove(&(root_session_id.to_owned(), *message)))
                .collect()
        });
        Some((of, sends))
    }

    fn adopt_journal(self: &Arc<Self>, handle: &AgentHandle) {
        let Some(journal) = handle.child_journal() else {
            return;
        };
        let root = handle.session_id().to_owned();
        let host = Option::clone(&self.gate_facts.get())
            .filter(|_| !crate::sim::mutated(crate::sim::Mutation::FactsTreeUnreopened));
        if (journal.store().keeps_only_facts()
            || host.is_some()
            || self.claims.read(|claims| claims.hosts.contains_key(&root)))
            && !crate::sim::mutated(crate::sim::Mutation::FactsJournaled)
        {
            let (ready, gate) = nanocode_sync::watch::channel(RestorationState::Loading);
            let reopen = self.claims.update(|claims| {
                claims.facts.insert(root.clone(), ());
                let Some(host) = host
                    .as_ref()
                    .filter(|_| !claims.hosts.contains_key(&root))
                    .filter(|_| !claims.restored.contains_key(&root))
                else {
                    return false;
                };
                claims.hosts.insert(root.clone(), Arc::clone(host));
                claims.restored.insert(root.clone(), gate.clone());
                true
            });
            if reopen {
                let ready = Arc::new(ready);
                if self.deferred_restore.load(Ordering::SeqCst) {
                    self.pending_facts.update(|pending| {
                        pending.insert(root.clone(), (handle.clone(), Arc::clone(&ready)));
                    });
                } else {
                    self.spawn_facts_reopen(handle.clone(), root, ready);
                }
            }
            return;
        }
        let (ready, gate) = nanocode_sync::watch::channel(RestorationState::Loading);
        let Some(journal) = self.claims.try_update(|claims| {
            if claims.restored.contains_key(&root) {
                return None;
            }
            claims.restored.insert(root.clone(), gate.clone());
            Some(
                claims
                    .reserved
                    .remove(&root)
                    .unwrap_or_else(|| journal.clone()),
            )
        }) else {
            return;
        };
        let store: Arc<dyn SubagentStore> = Arc::new(durable::JournalStore(journal.store()));
        self.journals.update(|journals| {
            journals.insert(root.clone(), Arc::clone(&store));
        });
        self.ensure_journal_writer();
        let ready = Arc::new(ready);
        if self.deferred_restore.load(Ordering::SeqCst) {
            self.pending_restores.update(|pending| {
                pending.insert(root.clone(), Arc::clone(&ready));
            });
            return;
        }
        self.spawn_restore(root, ready);
    }

    pub(crate) fn start_restore(&self, session_id: &str) {
        let root = self.root_of(session_id);
        if self
            .pending_facts
            .read(|pending| pending.contains_key(&root))
        {
            let Some(registry) = self.shared() else {
                return;
            };
            let mut taken = None;
            self.pending_facts.update(|pending| {
                taken = pending.remove(&root);
            });
            if let Some((parent, ready)) = taken {
                registry.spawn_facts_reopen(parent, root, ready);
            }
            return;
        }
        if !self
            .pending_restores
            .read(|pending| pending.contains_key(&root))
        {
            return;
        }
        let Some(registry) = self.shared() else {
            return;
        };
        let mut ready = None;
        self.pending_restores.update(|pending| {
            ready = pending.remove(&root);
        });
        if let Some(ready) = ready {
            registry.spawn_restore(root, ready);
        }
    }

    fn spawn_facts_reopen(
        self: &Arc<Self>,
        parent: AgentHandle,
        root: String,
        ready: Arc<watch::Sender<RestorationState>>,
    ) {
        ready.send_replace(RestorationState::Loading);
        let registry = Arc::clone(self);
        drop(platform::spawn(async move {
            let listed = std::sync::atomic::AtomicBool::new(false);
            let ready_once = || {
                listed.store(true, Ordering::SeqCst);
                let _ = ready.send(RestorationState::Ready);
            };
            match crate::tools::reopened_facts(
                &parent,
                &registry,
                &root,
                crate::tools::Reopen::All,
                &ready_once,
            )
            .await
            {
                Ok(tree) if !tree.children.is_empty() => {
                    nanocode_trace::info!(
                        children = tree.children.len(),
                        %root,
                        "reopened facts-only subagent task tree from the gate log"
                    );
                }
                Ok(_) => {}
                Err(error) if listed.load(Ordering::SeqCst) => {
                    nanocode_trace::warn!(%error, %root, "a reopened facts-only task tree did not redeliver its messages");
                }
                Err(error) => {
                    nanocode_trace::warn!(%error, %root, "could not reopen facts-only subagent task tree");
                    registry.pending_facts.update(|pending| {
                        pending.insert(root.clone(), (parent.clone(), Arc::clone(&ready)));
                    });
                    let _ = ready.send(RestorationState::Failed(format!(
                        "could not reopen the subagent task tree of {root} from its gate log: {error}"
                    )));
                    return;
                }
            }
            let _ = ready.send(RestorationState::Ready);
            registry.restored_ready(&root).await;
        }));
    }

    fn spawn_restore(self: &Arc<Self>, root: String, ready: Arc<watch::Sender<RestorationState>>) {
        ready.send_replace(RestorationState::Loading);
        let registry = Arc::clone(self);
        drop(platform::spawn(async move {
            let mut completed = Vec::new();
            let mut unstarted = Vec::new();
            match registry.restore(&root).await {
                Ok(report) if report.restored > 0 => {
                    nanocode_trace::info!(
                        restored = report.restored,
                        interrupted = report.interrupted.len(),
                        completed = report.completed.len(),
                        unrecoverable = report.unrecoverable.len(),
                        %root,
                        "restored durable subagent task tree"
                    );
                    completed = report.completed;
                    unstarted = report.unstarted;
                }
                Ok(_) => {}
                Err(error) => {
                    nanocode_trace::warn!(%error, %root, "could not restore durable subagent task tree");
                    if !crate::sim::mutated(crate::sim::Mutation::RestoreFailureCached) {
                        registry.pending_restores.update(|pending| {
                            pending.insert(root.clone(), Arc::clone(&ready));
                        });
                    }
                    let _ = ready.send(RestorationState::Failed(format!(
                        "could not restore subagent journal for {root}: {error}"
                    )));
                    return;
                }
            }

            let _ = ready.send(RestorationState::Resuming);
            registry
                .announce_restored_completions(&root, &completed)
                .await;
            registry.changed();
            let pending = registry.pending_messages(&root).await;
            for (id, result) in registry.resume_interrupted(&root).await {
                if let Err(error) = result {
                    nanocode_trace::warn!(%id, %error, "could not resume restored subagent");
                    registry
                        .fail_unresumable(
                            &root,
                            id,
                            format!(
                                "subagent {id} could not resume after a runtime restart: {error}"
                            ),
                        )
                        .await;
                }
            }
            registry.reconcile_board(&root).await;
            let work = RestoredWork {
                messages: pending,
                unstarted,
            };
            if registry
                .manual_resume
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                registry.deferred_work.update(|deferred| {
                    deferred.insert(root.clone(), work.clone());
                });
            } else {
                registry.start_restored_work(&root, work).await;
            }
            let resolver = Option::clone(&registry.parent_resolver.get());
            if registry.needs_root_watch(&root).await
                && let Some(parent) = resolver.and_then(|resolver| resolver(&root))
            {
                registry.watch_root(&root, &parent);
            }
            let _ = ready.send(RestorationState::Ready);
            let announcer = Arc::clone(&registry);
            let announced = root.clone();
            drop(platform::spawn(async move {
                announcer.announce_cold_completions(&announced).await;
            }));
            registry.restored_ready(&root).await;
        }));
    }

    async fn restored_ready(&self, root: &str) {
        let resolver = Option::clone(&self.parent_resolver.get());
        let Some(parent) = resolver.and_then(|resolver| resolver(root)) else {
            return;
        };
        self.resume_completion_turns(root, &parent).await;
    }

    pub(crate) async fn resume_completion_turns(&self, root: &str, parent: &Agent) {
        if crate::sim::mutated(crate::sim::Mutation::ReadyStopsRoot) {
            for (_, control) in parent.turn_controls() {
                drop(control.cancel().await);
            }
        }
        if parent
            .interrupted_requests()
            .iter()
            .any(|id| id.starts_with(crate::COMPLETION_REQUEST_PREFIX))
            && let Err(error) = parent.resume_interrupted_turns().await
        {
            nanocode_trace::warn!(%error, %root, "interrupted subagent completion turns did not resume");
        }
    }

    fn root_of(&self, session_id: &str) -> String {
        self.roots
            .read(|roots| roots.get(session_id).cloned())
            .unwrap_or_else(|| session_id.to_owned())
    }

    pub(crate) async fn admit_spawn(&self, session_id: &str) -> std::io::Result<()> {
        let root = self.root_of(session_id);
        let restored = self.claims.read(|claims| {
            claims
                .restored
                .get(&root)
                .is_none_or(|gate| matches!(*gate.borrow(), RestorationState::Ready))
        });
        if restored {
            return Ok(());
        }
        self.await_restored(session_id).await
    }

    pub(crate) async fn await_restored(&self, session_id: &str) -> std::io::Result<()> {
        self.start_restore(session_id);
        restore::await_restored(self, session_id).await
    }

    pub fn set_store(self: &Arc<Self>, store: Arc<dyn SubagentStore>) {
        if !self.max_resident_explicit.load(Ordering::Relaxed) {
            self.max_resident
                .store(crate::DURABLE_MAX_RESIDENT_SUBAGENTS, Ordering::Relaxed);
        }
        self.store.set(Some(store));
        self.ensure_journal_writer();
    }

    fn ensure_journal_writer(self: &Arc<Self>) {
        if self
            .journal_writer
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.changed();
            return;
        }
        let registry = Arc::downgrade(self);
        drop(platform::spawn(async move {
            let Some(live) = registry.upgrade() else {
                return;
            };
            let roots = live
                .state
                .call(|state| {
                    state
                        .scopes
                        .iter()
                        .filter(|(_, scope)| !scope.life.frozen())
                        .map(|(root, _)| root.clone())
                        .collect::<Vec<_>>()
                })
                .await;
            for root in roots {
                if live.store_for(&root).is_some() {
                    live.send_journal(&root, None);
                }
            }
        }));
    }

    fn send_journal(&self, root_session_id: &str, mut request: Option<JournalRequest>) {
        let Some(registry) = self.this.get().cloned() else {
            return;
        };
        let (sender, requests) = loop {
            let current = self
                .journal_writers
                .read(|writers| writers.get(root_session_id).cloned())
                .filter(|sender| !sender.is_closed());
            if let Some(sender) = current {
                match request.map(|request| sender.send(request)) {
                    None | Some(Ok(())) => return,
                    Some(Err(mpsc::error::SendError(returned))) => request = Some(returned),
                }
            }
            let (sender, requests) = mpsc::unbounded_channel();
            let installed =
                self.journal_writers
                    .try_update(|writers| match writers.get(root_session_id) {
                        Some(existing) if !existing.is_closed() => None,
                        _ => {
                            writers.insert(root_session_id.to_owned(), sender.clone());
                            Some(())
                        }
                    });
            if installed.is_some() {
                break (sender, requests);
            }
        };
        if let Some(request) = request {
            let _ = sender.send(request);
        }
        let revision = self.revision.subscribe();
        drop(platform::spawn(journal_writer(
            registry,
            root_session_id.to_owned(),
            requests,
            revision,
        )));
    }

    async fn request_journal(&self, root_session_id: &str, scope: bool) -> std::io::Result<()> {
        if self.store_for(root_session_id).is_none() {
            return Err(std::io::Error::other("no subagent store is installed"));
        }
        let (done, saved) = oneshot::channel();
        self.send_journal(
            root_session_id,
            Some(JournalRequest::Persist { scope, done }),
        );
        saved
            .await
            .map_err(|_| std::io::Error::other("subagent journal write was interrupted"))?
    }

    async fn final_journal(
        &self,
        root_session_id: &str,
        write: JournalWrite,
    ) -> std::io::Result<()> {
        let (done, saved) = oneshot::channel();
        self.send_journal(root_session_id, Some(JournalRequest::Final { write, done }));
        saved
            .await
            .map_err(|_| std::io::Error::other("subagent journal write was interrupted"))?
    }

    fn kept_scope_locks(&self, root_session_id: &str) -> Option<Arc<ScopeLocks>> {
        self.scope_locks
            .read(|locks| locks.get(root_session_id).cloned())
    }

    async fn prune_scope_locks(&self) {
        if crate::sim::mutated(crate::sim::Mutation::ScopeLocksKept) {
            return;
        }
        let ended = self
            .state
            .call(|state| {
                state
                    .scopes
                    .iter()
                    .filter(|(_, scope)| scope.life.frozen())
                    .map(|(root, _)| root.clone())
                    .collect::<HashSet<_>>()
            })
            .await;
        if ended.is_empty() {
            return;
        }
        self.scope_locks.update(|locks| {
            locks.retain(|root, _| !ended.contains(root));
        });
    }

    #[doc(hidden)]
    pub fn scope_locks_kept(&self) -> usize {
        self.scope_locks.read(HashMap::len)
    }

    pub(super) fn scope_locks(&self, root_session_id: &str) -> Arc<ScopeLocks> {
        if let Some(locks) = self
            .scope_locks
            .read(|locks| locks.get(root_session_id).cloned())
        {
            return locks;
        }
        let created = Arc::new(ScopeLocks::default());
        self.scope_locks.update(|locks| {
            Arc::clone(
                locks
                    .entry(root_session_id.to_owned())
                    .or_insert_with(|| Arc::clone(&created)),
            )
        })
    }

    pub(super) async fn in_scope_order<T, F>(
        &self,
        session_id: &str,
        footprint: Footprint,
        job: F,
    ) -> std::io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Self>) -> RegistryFuture<'static, Staged<T>> + Send + 'static,
    {
        let closed = || std::io::Error::other("subagent runtime is closed");
        let this = self.this.get().cloned().ok_or_else(closed)?;
        this.upgrade().ok_or_else(closed)?;
        let root = self.root_of(session_id);
        let locks = self.scope_locks(&root);
        let jobs = locks.closer.get_or_init(|| {
            let (jobs, queued) = mpsc::unbounded_channel();
            drop(platform::spawn(run_scope_jobs(this, root, queued)));
            jobs
        });
        let (done, result) = oneshot::channel();
        let job: ScopeJob = Box::new(move |registry| {
            Box::pin(async move {
                match job(registry).await {
                    Staged::Done(output) => {
                        let _ = done.send(output);
                        None
                    }
                    Staged::Stopping(rest) => {
                        let rest: RegistryFuture<'static, ()> = Box::pin(async move {
                            let _ = done.send(rest.await);
                        });
                        Some(rest)
                    }
                }
            })
        });
        jobs.send((footprint, job)).map_err(|_| closed())?;
        result.await.map_err(|_| closed())
    }

    async fn footprint_ids(
        &self,
        root_session_id: &str,
        footprint: Footprint,
    ) -> Option<BTreeSet<AgentId>> {
        let Footprint::Agent(id) = footprint else {
            return None;
        };
        let root = root_session_id.to_owned();
        Some(
            self.state
                .call(move |state| {
                    state
                        .scopes
                        .get(&root)
                        .and_then(|scope| scope.topology.subtree_postorder(id).ok())
                        .into_iter()
                        .flatten()
                        .chain([id])
                        .collect::<BTreeSet<_>>()
                })
                .await,
        )
    }

    pub(super) async fn pause_messages(&self, session_id: &str) -> MessagePause {
        let root = self.root_of(session_id);
        let paused = root.clone();
        self.state
            .call(move |state| {
                if let Some(scope) = state.scopes.get_mut(&paused) {
                    scope.paused += 1;
                }
            })
            .await;
        MessagePause {
            state: self.state.clone(),
            root,
            registry: self.this.get().cloned(),
        }
    }

    pub(super) async fn when_messages_flow<T, F>(
        &self,
        session_id: &str,
        job: F,
    ) -> std::io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut RegistryState) -> T + Send + 'static,
    {
        let root = self.root_of(session_id);
        let mut changes = self.revision.subscribe();
        let mut job = job;
        loop {
            let scoped = root.clone();
            let outcome = self
                .state
                .call(move |state| {
                    let Some(scope) = state.scopes.get(&scoped) else {
                        return Ok(Ok(job(state)));
                    };
                    if scope.paused == 0 {
                        return Ok(Ok(job(state)));
                    }
                    // A closing scope holds its pause until every turn stops, so a
                    // message parked here would hold its sender's turn open until
                    // the close times out. Nothing can flow into it again: refuse now.
                    if scope.life.closing() {
                        return Ok(Err(std::io::Error::other(
                            "subagent task tree is closing and cannot take messages",
                        )));
                    }
                    Err(job)
                })
                .await;
            match outcome {
                Ok(Ok(value)) => return Ok(value),
                Ok(Err(closing)) => return Err(closing),
                Err(returned) => {
                    job = returned;
                    changes
                        .changed()
                        .await
                        .map_err(|_| std::io::Error::other("subagent runtime is closed"))?;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_journal(
        &self,
        root_session_id: &str,
        requests: Vec<JournalRequest>,
        saved: &mut Option<String>,
        recorded: &mut HashMap<String, Arc<str>>,
        cache: &mut durable::JournalCache,
        fenced: bool,
        slot: &mut Option<nanocode_agent_core::backend::DeferredJournal>,
        deferrable: &mut bool,
        awaiting: &mut Vec<oneshot::Sender<std::io::Result<()>>>,
    ) -> (bool, JournalSave) {
        journal::write_journal(
            self,
            root_session_id,
            requests,
            saved,
            recorded,
            cache,
            fenced,
            slot,
            deferrable,
            awaiting,
        )
        .await
    }

    async fn fill_journal(
        &self,
        root_session_id: &str,
        open: nanocode_agent_core::backend::DeferredJournal,
        saved: &mut Option<String>,
        recorded: &mut HashMap<String, Arc<str>>,
        cache: &mut durable::JournalCache,
    ) -> Option<Filled> {
        let (fill, commit) = open.await.ok()?;
        self.fill_with(root_session_id, fill, saved, recorded, cache)
            .await
            .map(|saving| (commit, saving))
    }

    async fn fill_with(
        &self,
        root_session_id: &str,
        fill: nanocode_agent_core::backend::JournalFill,
        saved: &mut Option<String>,
        recorded: &mut HashMap<String, Arc<str>>,
        cache: &mut durable::JournalCache,
    ) -> Option<Saving> {
        journal::fill_with(self, root_session_id, fill, saved, recorded, cache).await
    }

    async fn record_children(
        &self,
        root_session_id: &str,
        store: &dyn SubagentStore,
        recorded: &mut HashMap<String, Arc<str>>,
    ) {
        journal::record_children(self, root_session_id, store, recorded).await
    }

    async fn child_checkpoints(&self, root_session_id: &str) -> Vec<(Arc<str>, SessionCheckpoint)> {
        let checkpoints = self.checkpoints.get();
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                let root_session_id = root.as_str();
                let Some(scope) = state.scopes.get(root_session_id) else {
                    return Vec::new();
                };
                let mut ids = scope.sessions.keys().copied().collect::<Vec<_>>();
                ids.sort_unstable();
                ids.into_iter()
                    .filter_map(|id| {
                        let checkpoint = match checkpoints.get(&(root_session_id.to_owned(), id)) {
                            Some(checkpoint) => checkpoint.clone(),
                            None => durable::JournalCheckpoint::encode(
                                scope
                                    .sessions
                                    .get(&id)?
                                    .stored_runtime
                                    .checkpoint()?
                                    .clone(),
                                true,
                            )
                            .ok()?,
                        };
                        Some((checkpoint.key, Arc::unwrap_or_clone(checkpoint.checkpoint?)))
                    })
                    .collect()
            })
            .await
    }

    fn records_sessions(&self, root_session_id: &str) -> bool {
        self.store_for(root_session_id)
            .is_some_and(|store| store.records_sessions())
    }

    fn journal_holds_conversation(&self, root_session_id: &str, marks: &AgentMarks) -> bool {
        marks.captured.load(Ordering::Acquire) && !self.records_sessions(root_session_id)
    }

    fn recorded_conversation(&self, root_session_id: &str, marks: &AgentMarks, conversation: bool) {
        if conversation && !self.records_sessions(root_session_id) {
            marks.captured.store(true, Ordering::Release);
        }
    }

    fn record_checkpoint(
        &self,
        root_session_id: &str,
        id: AgentId,
        marks: &AgentMarks,
        snapshot: SessionCheckpoint,
    ) -> bool {
        if self.journal_holds_conversation(root_session_id, marks) {
            return true;
        }
        let conversation = snapshot.has_conversation();
        let encoded =
            durable::JournalCheckpoint::encode(snapshot, self.records_sessions(root_session_id));
        let recorded = self.insert_encoded(root_session_id, id, encoded);
        if recorded {
            self.recorded_conversation(root_session_id, marks, conversation);
        }
        recorded
    }

    async fn record_checkpoint_off_thread(
        &self,
        root_session_id: &str,
        id: AgentId,
        marks: &AgentMarks,
        snapshot: SessionCheckpoint,
    ) -> bool {
        if self.journal_holds_conversation(root_session_id, marks) {
            return true;
        }
        let conversation = snapshot.has_conversation();
        let retain = self.records_sessions(root_session_id);
        let encoded = durable::JournalCheckpoint::encode(snapshot, retain);
        let recorded = self.insert_encoded(root_session_id, id, encoded);
        if recorded {
            self.recorded_conversation(root_session_id, marks, conversation);
        }
        recorded
    }

    fn insert_encoded(
        &self,
        root_session_id: &str,
        id: AgentId,
        encoded: std::io::Result<durable::JournalCheckpoint>,
    ) -> bool {
        match encoded {
            Ok(checkpoint) => {
                self.insert_checkpoint(root_session_id, id, checkpoint);
                true
            }
            Err(error) => {
                nanocode_trace::warn!(%error, "could not encode subagent checkpoint");
                false
            }
        }
    }

    async fn journal_snapshot(
        &self,
        root_session_id: &str,
        id: AgentId,
    ) -> std::io::Result<SessionCheckpoint> {
        journal::journal_snapshot(self, root_session_id, id).await
    }

    fn insert_checkpoint(
        &self,
        root_session_id: &str,
        id: AgentId,
        checkpoint: durable::JournalCheckpoint,
    ) {
        self.checkpoints.update(|checkpoints| {
            checkpoints.insert((root_session_id.to_owned(), id), checkpoint.clone());
        });
        self.checkpoint_changes.update(|changes| {
            changes
                .entry(root_session_id.to_owned())
                .or_default()
                .insert(id);
        });
    }

    fn release_recorded(&self, root_session_id: &str, key: &Arc<str>) {
        let retained = |root: &String, checkpoint: &durable::JournalCheckpoint| {
            root == root_session_id
                && checkpoint.key == *key
                && matches!(checkpoint.payload, durable::Payload::Stored)
                && checkpoint.checkpoint.is_some()
        };
        if !self.checkpoints.read(|checkpoints| {
            checkpoints
                .iter()
                .any(|((root, _), checkpoint)| retained(root, checkpoint))
        }) {
            return;
        }
        self.checkpoints.update(|checkpoints| {
            for ((root, _), checkpoint) in checkpoints.iter_mut() {
                if retained(root, checkpoint) {
                    checkpoint.checkpoint = None;
                }
            }
        });
    }

    fn acknowledge(&self, root_session_id: &str, acknowledged: &[(AgentId, Arc<str>)]) {
        self.settle(root_session_id, acknowledged, |_| durable::Payload::Stored);
    }

    fn settle_saving(&self, root_session_id: &str, saving: &[(AgentId, Arc<str>)], stored: bool) {
        self.settle(root_session_id, saving, |payload| match payload {
            durable::Payload::Saving(_) if stored => durable::Payload::Stored,
            durable::Payload::Saving(json) => durable::Payload::Unsaved(Arc::clone(json)),
            other => other.clone(),
        });
    }

    fn settle(
        &self,
        root_session_id: &str,
        settled: &[(AgentId, Arc<str>)],
        next: impl Fn(&durable::Payload) -> durable::Payload,
    ) {
        if settled.is_empty() {
            return;
        }
        self.checkpoints.update(|checkpoints| {
            for (id, key) in settled {
                if let Some(checkpoint) = checkpoints.get_mut(&(root_session_id.to_owned(), *id))
                    && checkpoint.key == *key
                {
                    checkpoint.payload = next(&checkpoint.payload);
                }
            }
        });
    }

    fn begin_pending_checkpoint(&self, root_session_id: &str) -> bool {
        if self.store_for(root_session_id).is_none() {
            return false;
        }
        self.scope_locks(root_session_id)
            .pending_checkpoints
            .fetch_add(1, Ordering::AcqRel);
        true
    }

    fn finish_pending_checkpoint(&self, root_session_id: &str) {
        if let Some(locks) = self.kept_scope_locks(root_session_id) {
            let _ = locks.pending_checkpoints.try_update(
                Ordering::AcqRel,
                Ordering::Acquire,
                |pending| pending.checked_sub(1),
            );
        }
        self.changed();
    }

    fn capture_progress(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
        marks: &Arc<AgentMarks>,
    ) {
        if self.store_for(root_session_id).is_none() {
            return;
        }
        let key = (root_session_id.to_owned(), id);
        if self.journal_holds_conversation(root_session_id, marks) {
            return;
        }
        let marks = Arc::clone(marks);
        if !self.records_sessions(root_session_id) {
            let registry = Arc::clone(self);
            drop(platform::spawn(async move {
                let progressed = marks.completed_tool.swap(false, Ordering::AcqRel);
                let (harness, commits) = registry.capture_target(&key.0, key.1).await;
                if harness.is_none() {
                    return;
                }
                let root = key.0.clone();
                let id = key.1;
                registry
                    .state
                    .call(move |state| {
                        if let Some(session) = state
                            .scopes
                            .get_mut(&root)
                            .and_then(|scope| scope.sessions.get_mut(&id))
                        {
                            session.conversation = true;
                        }
                    })
                    .await;
                registry.recorded_conversation(&key.0, &marks, true);
                registry
                    .settle_capture(&key.0, key.1, commits, progressed)
                    .await;
                registry.changed();
            }));
            return;
        }
        if !marks.capturing.start() {
            return;
        }
        let registry = Arc::clone(self);
        drop(platform::spawn(async move {
            loop {
                let progressed = marks.completed_tool.swap(false, Ordering::AcqRel);
                let (harness, commits) = registry.capture_target(&key.0, key.1).await;
                if let Some(harness) = harness
                    && let Ok(snapshot) = harness.snapshot().await
                    && registry.running_harness(&key.0, key.1).await.is_some()
                {
                    let recorded = registry
                        .record_checkpoint_off_thread(&key.0, key.1, &marks, snapshot)
                        .await;
                    registry
                        .settle_capture(&key.0, key.1, commits.filter(|_| recorded), progressed)
                        .await;
                    registry.changed();
                } else if progressed {
                    marks.completed_tool.store(true, Ordering::Release);
                }
                if marks.capturing.finish() {
                    break;
                }
            }
        }));
    }

    async fn capture_target(
        &self,
        root_session_id: &str,
        id: AgentId,
    ) -> (Option<HarnessHandle>, Option<CommittedCalls>) {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                let Some(session) = state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id))
                else {
                    return (None, None);
                };
                let harness = (session.active() || matches!(session.status, AgentStatus::Running))
                    .then(|| session.harness().cloned())
                    .flatten();
                let commits = session.turn_revision().and_then(|revision| {
                    let call_ids = session
                        .in_flight_calls
                        .iter()
                        .filter(|call| call.live(durable::CallProgress::Committable))
                        .map(|call| call.call_id.clone())
                        .collect::<Vec<_>>();
                    let omitted = session.in_flight_progress.committable;
                    (!call_ids.is_empty() || omitted > 0).then_some(CommittedCalls {
                        revision,
                        call_ids,
                        omitted,
                    })
                });
                (harness, commits)
            })
            .await
    }

    async fn settle_capture(
        &self,
        root_session_id: &str,
        id: AgentId,
        commits: Option<CommittedCalls>,
        progressed: bool,
    ) {
        let root = root_session_id.to_owned();
        self.state.send(move |state| {
            let Some(session) = state
                .scopes
                .get_mut(&root)
                .and_then(|scope| scope.sessions.get_mut(&id))
            else {
                return;
            };
            if let Some(commits) = commits
                && session.turn_revision() == Some(commits.revision)
            {
                session.in_flight_calls.retain(|call| {
                    matches!(call.state, durable::CallState::Live { .. })
                        && !commits.call_ids.contains(&call.call_id)
                });
                let progress = &mut session.in_flight_progress;
                let omitted = commits.omitted.min(progress.committable);
                progress.committable -= omitted;
                let live = progress.nested.values().fold(
                    progress.settled.saturating_add(progress.committable),
                    |sum, count| sum.saturating_add(*count),
                );
                session.in_flight_omitted =
                    session.in_flight_omitted.saturating_sub(omitted).min(live);
            }
            if progressed && session.active() {
                session.resume_attempts = 0;
            }
        });
    }

    async fn track_events(&self, root_session_id: &str, id: AgentId, events: Vec<TrackedEvent>) {
        let root = root_session_id.to_owned();
        let registry = self.shared();
        self.state.send(move |state| {
            let Some(session) = state
                .scopes
                .get_mut(&root)
                .and_then(|scope| scope.sessions.get_mut(&id))
            else {
                return;
            };
            let mut tracked = false;
            for event in events {
                match event {
                    TrackedEvent::Boundary => session.mark_boundary(),
                    TrackedEvent::Call(kind, call) => {
                        session.track_call(&kind, &call);
                        tracked = true;
                    }
                }
            }
            if tracked && let Some(registry) = registry {
                registry.changed();
            }
        });
    }

    async fn running_harness(&self, root_session_id: &str, id: AgentId) -> Option<HarnessHandle> {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id))
                    .filter(|session| {
                        session.active() || matches!(session.status, AgentStatus::Running)
                    })
                    .and_then(|session| session.harness().cloned())
            })
            .await
    }
}

enum TrackedEvent {
    Boundary,
    Call(AgentEventKind, InFlightEvent),
}

#[derive(serde::Deserialize)]
struct InFlightEvent {
    call_id: String,
    #[serde(default)]
    tool: String,
    #[serde(default)]
    arguments: Option<Box<serde_json::value::RawValue>>,
    #[serde(default)]
    parent_call_id: Option<String>,

    #[serde(default)]
    cell: Option<InFlightCell>,

    #[serde(default)]
    metadata: Option<InFlightMetadata>,
}

#[derive(serde::Deserialize)]
struct InFlightCell {
    origin_call_id: String,
    running: bool,
}

#[derive(serde::Deserialize)]
struct InFlightMetadata {
    #[serde(default, rename = "_nanocode_code")]
    code: Option<InFlightCode>,
}

#[derive(serde::Deserialize)]
struct InFlightCode {
    #[serde(default)]
    origin_call_id: Option<Value>,
    #[serde(default)]
    running: Option<Value>,
}

impl InFlightEvent {
    fn cell(&self) -> Option<(&str, bool)> {
        if let Some(cell) = &self.cell {
            return Some((cell.origin_call_id.as_str(), cell.running));
        }
        let code = self.metadata.as_ref()?.code.as_ref()?;
        let origin = code.origin_call_id.as_ref()?.as_str()?;
        Some((
            origin,
            code.running.as_ref().and_then(Value::as_bool) != Some(false),
        ))
    }

    fn arguments(&self) -> Option<Value> {
        let raw = self.arguments.as_ref()?.get();
        match serde_json::from_str::<String>(raw) {
            Ok(text) => Some(Value::String(text)),
            Err(_) => serde_json::from_str(raw).ok(),
        }
    }
}

impl ChildSession {
    fn mark_boundary(&mut self) {
        for call in &mut self.in_flight_calls {
            if let durable::CallState::Live { progress, .. } = &mut call.state
                && *progress == durable::CallProgress::Settled
            {
                *progress = durable::CallProgress::Committable;
            }
        }
        let progress = &mut self.in_flight_progress;
        progress.committable = progress.committable.saturating_add(progress.settled);
        progress.settled = 0;
    }

    fn track_call(&mut self, kind: &AgentEventKind, call: &InFlightEvent) {
        match kind {
            AgentEventKind::ToolCall => {
                durable::retain_call(
                    &mut self.in_flight_calls,
                    durable::InFlightCall::new(
                        &call.call_id,
                        &call.tool,
                        call.arguments().as_ref(),
                        parent_call(&call.call_id, call.parent_call_id.as_deref()),
                    ),
                );
            }

            AgentEventKind::ToolResult => {
                let cell = call.cell();
                let top_level =
                    parent_call(&call.call_id, call.parent_call_id.as_deref()).is_none();
                if let Some(existing) = self
                    .in_flight_calls
                    .iter_mut()
                    .find(|existing| existing.call_id == call.call_id)
                {
                    let yielded = matches!(cell, Some((origin, true)) if origin == call.call_id);
                    match &mut existing.state {
                        durable::CallState::Restored {
                            result_recorded, ..
                        } => *result_recorded = true,
                        durable::CallState::Live {
                            parent_call_id: None,
                            progress,
                        } => {
                            *progress = if yielded {
                                durable::CallProgress::Yielded
                            } else {
                                durable::CallProgress::Settled
                            };
                        }
                        durable::CallState::Live { progress, .. } => {
                            if *progress == durable::CallProgress::Started {
                                *progress = durable::CallProgress::Recorded;
                            }
                        }
                    }
                }

                if top_level && let Some((origin, false)) = cell {
                    for listed in &mut self.in_flight_calls {
                        let durable::CallState::Live {
                            parent_call_id,
                            progress,
                        } = &mut listed.state
                        else {
                            continue;
                        };
                        let settles = match *progress {
                            durable::CallProgress::Recorded => {
                                parent_call_id.as_deref() == Some(origin)
                            }
                            durable::CallProgress::Yielded => listed.call_id == origin,
                            _ => false,
                        };
                        if settles {
                            *progress = durable::CallProgress::Settled;
                        }
                    }
                    if let Some(count) = self.in_flight_progress.nested.remove(origin) {
                        self.in_flight_progress.settled =
                            self.in_flight_progress.settled.saturating_add(count);
                    }
                }
            }
            _ => {}
        }
    }
}

impl Registry {
    fn forget(&self, root_session_id: &str, cooled: &[(AgentId, Vec<String>)]) {
        if cooled.is_empty() {
            return;
        }
        let key = |id: &AgentId| (root_session_id.to_owned(), *id);
        self.checkpoints.update(|checkpoints| {
            for (id, _) in cooled {
                checkpoints.remove(&key(id));
            }
        });
    }

    pub(super) async fn warm(
        &self,
        root_session_id: &str,
        ids: Vec<AgentId>,
    ) -> std::io::Result<Option<Warm>> {
        restore::warm(self, root_session_id, ids).await
    }

    async fn thaw(
        &self,
        root_session_id: &str,
        store: &dyn SubagentStore,
        leaves: &[u64],
    ) -> std::io::Result<()> {
        restore::thaw(self, root_session_id, store, leaves).await
    }

    async fn warm_subtree(&self, session_id: &str, id: AgentId) -> std::io::Result<Option<Warm>> {
        let session = session_id.to_owned();
        let (root, ids) = self
            .state
            .call(move |state| {
                let root = state.root_session_id(&session).to_owned();
                let ids = state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.topology.subtree_postorder(id).ok())
                    .unwrap_or_default();
                (root, ids)
            })
            .await;
        self.warm(&root, ids).await
    }

    async fn warm_all(&self, session_id: &str) -> std::io::Result<Option<Warm>> {
        let session = session_id.to_owned();
        let (root, ids) = self
            .state
            .call(move |state| {
                let root = state.root_session_id(&session).to_owned();
                let ids = state
                    .scopes
                    .get(&root)
                    .filter(|scope| !scope.cold.is_empty())
                    .map(|scope| scope.topology.ids())
                    .unwrap_or_default();
                (root, ids)
            })
            .await;
        self.warm(&root, ids).await
    }

    async fn of_session<T, F>(&self, session_id: &str, read: F) -> Option<T>
    where
        T: Send + 'static,
        F: Fn(&ChildSession) -> T + Clone + Send + 'static,
    {
        let mut warm = None;
        loop {
            let session = session_id.to_owned();
            let read = read.clone();
            let found = self
                .state
                .call(move |state| {
                    state
                        .session_or_cold(&session)
                        .map(|session| session.map(read))
                })
                .await;
            match found {
                Ok(found) => return found,
                Err(_) if warm.is_some() => return None,
                Err((root, id)) => warm = Some(self.warm(&root, vec![id]).await.ok()??),
            }
        }
    }

    pub async fn restore(
        self: &Arc<Self>,
        root_session_id: &str,
    ) -> std::io::Result<RestoreReport> {
        self.restore_inner(root_session_id)
            .instrument(nanocode_trace::info_span!(
                "subagent.restore",
                session.root_id = root_session_id
            ))
            .await
    }

    async fn restore_inner(
        self: &Arc<Self>,
        root_session_id: &str,
    ) -> std::io::Result<RestoreReport> {
        restore::restore_inner(self, root_session_id).await
    }

    async fn save_scope(&self, root_session_id: &str) -> std::io::Result<()> {
        journal::save_scope(self, root_session_id).await
    }

    async fn save_write(
        &self,
        root_session_id: &str,
        store: &dyn SubagentStore,
        write: JournalWrite,
    ) -> std::io::Result<()> {
        let JournalWrite {
            payload,
            records,
            acknowledged,
        } = write;
        store
            .save(root_session_id, payload, records)
            .instrument(nanocode_trace::info_span!(
                "subagent.journal.save",
                session.root_id = root_session_id
            ))
            .await?;
        self.acknowledge(root_session_id, &acknowledged);
        Ok(())
    }

    pub async fn resume_interrupted(self: &Arc<Self>, root_session_id: &str) -> Resumed {
        self.resume_interrupted_inner(root_session_id)
            .instrument(nanocode_trace::info_span!(
                "subagent.resume",
                session.root_id = root_session_id
            ))
            .await
    }

    async fn resume_interrupted_inner(self: &Arc<Self>, root_session_id: &str) -> Resumed {
        let ids = self
            .pending_resume
            .read(|pending| pending.get(root_session_id).cloned())
            .unwrap_or_default();
        let resumes = ids
            .into_iter()
            .map(|id| {
                let registry = Arc::clone(self);
                let root = root_session_id.to_owned();
                let resume = async move { registry.resume_one(&root, id).await };
                (id, platform::spawn(resume.in_current_span()))
            })
            .collect::<Vec<_>>();
        let mut resumed = Vec::with_capacity(resumes.len());
        for (id, resume) in resumes {
            let result = match resume.await {
                Ok(result) => result,
                Err(error) => Err(std::io::Error::other(error.to_string())),
            };
            if let Some(result) = result.transpose() {
                resumed.push((id, result));
            }
        }
        resumed
    }

    async fn resume_one(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
    ) -> std::io::Result<Option<MessageReceipt>> {
        let result = match self.follow_restored(root_session_id, id).await {
            Ok(true) => Ok(None),
            Ok(false) => self
                .send_resume_message(root_session_id, id)
                .await
                .map(Some),
            Err(error) => Err(error),
        };
        self.pending_resume.update(|pending| {
            if let Some(ids) = pending.get_mut(root_session_id) {
                ids.remove(&id);
                if ids.is_empty() {
                    pending.remove(root_session_id);
                }
            }
        });
        self.changed();
        result
    }

    async fn follow_restored(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
    ) -> std::io::Result<bool> {
        if self.pending_turns.get().is_none()
            || crate::sim::mutated(crate::sim::Mutation::RemoteResumeMessaged)
        {
            return Ok(false);
        }
        let target = self
            .rehydrate(root_session_id, id, MessagePurpose::Coordinate)
            .await?;
        let root = root_session_id.to_owned();
        let harness = self
            .state
            .call(move |state| state.harness_in_scope(&root, id))
            .await?;
        let followed = harness.follow(self.capacity.overdraw()).await;
        drop(target);
        followed
    }

    async fn send_resume_message(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
    ) -> std::io::Result<MessageReceipt> {
        let root = root_session_id.to_owned();
        let message = self
            .state
            .call(move |state| {
                state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id))
                    .map(|session| {
                        durable::resume_message(&session.in_flight_calls, session.in_flight_omitted)
                    })
                    .unwrap_or_else(|| durable::RESUME_MESSAGE.to_owned())
            })
            .await;
        self.send_message_restored(
            root_session_id,
            id,
            MessagePriority::Deferred,
            MessagePurpose::Coordinate,
            None,
            message,
        )
        .await
    }

    async fn fail_unresumable(&self, root_session_id: &str, id: AgentId, mut error: String) {
        let root = root_session_id.to_owned();
        let settled = self.state.call(move |state| {
            let session = state
                .scopes
                .get_mut(&root)
                .and_then(|scope| scope.sessions.get_mut(&id))
                .filter(|session| {
                    !session.active()
                        && session.harness().is_none()
                        && matches!(session.status, AgentStatus::Interrupted)
                })?;
            if let Some(evidence) =
                durable::in_flight_evidence(&session.in_flight_calls, session.in_flight_omitted)
            {
                error.push_str("\n\n");
                error.push_str(&evidence);
            }
            session.status = AgentStatus::Failed { error };
            session.resume_attempts = 0;
            session.in_flight_calls = Vec::new();
            session.in_flight_omitted = 0;
            session.in_flight_progress = durable::OmittedProgress::default();
            let settled = session.next_instruction_revision;
            session.settled_revision = Some(settled);
            let completion = session.descriptor.parent.is_none().then_some(settled);
            if let Some(revision) = completion {
                session.settle_completion(revision);
            }
            Some((
                session.status.clone(),
                completion,
                Arc::clone(&session.marks),
            ))
        });
        let Some((status, completion, lane)) = settled.await else {
            return;
        };
        self.enqueue_status(
            root_session_id,
            id,
            lane,
            OrderedJob::Settle {
                status,
                completion,
                harness: None,
            },
        );
        self.changed();
    }

    pub(super) async fn reserve_turn(&self) -> std::io::Result<TurnCapacity> {
        if self.queue_spawns.load(Ordering::Relaxed) {
            return Ok(self.capacity.acquire(Waiter::Spawn).await);
        }
        self.capacity.reserve()
    }

    pub(super) fn batch_startup(self: &Arc<Self>) -> BatchStartup {
        BatchStartup {
            registry: Arc::clone(self),
            cleanup: None,
        }
    }

    pub(super) async fn reserve_turns(&self, count: usize) -> std::io::Result<Vec<TurnCapacity>> {
        if self.queue_spawns.load(Ordering::Relaxed) {
            let mut turns = Vec::with_capacity(count);
            for _ in 0..count {
                turns.push(self.capacity.acquire(Waiter::Spawn).await);
            }
            return Ok(turns);
        }
        self.capacity.reserve_many(count)
    }

    pub fn set_spawn_router(&self, router: Arc<dyn crate::SpawnRouter>) {
        self.spawn_router.set(Some(router));
    }

    pub(super) fn spawn_router(&self) -> Option<Arc<dyn crate::SpawnRouter>> {
        Option::clone(&self.spawn_router.get())
    }

    pub fn set_providers_loader(&self, loader: ProvidersLoader) {
        self.providers_loader.set(Some(loader));
    }

    pub(super) async fn load_providers(&self) {
        if let Some(loader) = Option::clone(&self.providers_loader.get()) {
            loader().await;
        }
    }

    pub fn set_max_concurrency(&self, limit: usize) {
        self.capacity.set_limit(limit);
    }

    pub fn set_queued_spawns(&self, queued: bool) {
        self.queue_spawns.store(queued, Ordering::Relaxed);
    }

    pub fn set_max_resident(&self, limit: usize) {
        self.max_resident_explicit.store(true, Ordering::Relaxed);
        self.max_resident.store(limit, Ordering::Relaxed);
    }

    pub fn set_hibernation(&self, hibernation: bool) {
        self.hibernation.store(hibernation, Ordering::Relaxed);
    }

    pub(super) fn hibernates(&self) -> bool {
        self.hibernation.load(Ordering::Relaxed)
    }

    pub(super) async fn begin_hibernation(
        &self,
        root_session_id: &str,
        id: AgentId,
    ) -> Option<Claimed> {
        let root = root_session_id.to_owned();
        let mailbox = self.state.clone();
        self.state
            .call(move |state| {
                let scope = state.scopes.get_mut(&root)?;
                if scope.life.frozen() {
                    return None;
                }
                scope.sessions.refresh();
                let session = scope.sessions.get(&id)?;
                if session.turn.as_ref().is_none_or(|turn| turn.interrupted)
                    || !session
                        .harness()
                        .is_some_and(|harness| !harness.answering_side_questions())
                {
                    return None;
                }
                if scope.holds_descendants(id)? {
                    return None;
                }
                let held = scope.claim(BTreeMap::from([(id, ClaimKind::Move)]))?;
                Some(Claimed {
                    state: mailbox,
                    root,
                    held,
                })
            })
            .await
    }

    pub(super) fn hibernation_runtime(
        &self,
        root_session_id: &str,
        id: AgentId,
    ) -> Option<StoredRuntime> {
        let journaled = self.store_for(root_session_id).is_some()
            && self
                .checkpoints
                .read(|checkpoints| checkpoints.contains_key(&(root_session_id.to_owned(), id)));
        journaled.then_some(StoredRuntime::Journaled)
    }

    pub(super) async fn hibernated(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
        stored: StoredRuntime,
        hibernated: Hibernated,
        lock: Claimed,
    ) {
        lifecycle::hibernated(self, root_session_id, id, stored, hibernated, lock).await
    }

    async fn wake(self: &Arc<Self>, root_session_id: &str, id: AgentId) {
        lifecycle::wake(self, root_session_id, id).await
    }

    async fn settle_hibernated(
        self: &Arc<Self>,
        root_session_id: &str,
        ids: &[AgentId],
        error: impl Fn() -> NanocodeError,
        undelivered: &str,
    ) {
        let root = root_session_id.to_owned();
        let asleep = ids.to_vec();
        let stopped = self
            .state
            .call(move |state| {
                let Some(scope) = state.scopes.get_mut(&root) else {
                    return Vec::new();
                };
                let mut stopped = Vec::new();
                for id in asleep {
                    let asleep = scope
                        .sessions
                        .get(&id)
                        .is_some_and(|session| session.hibernated.is_some());
                    if asleep
                        && let Some(hibernated) = scope
                            .sessions
                            .get_mut(&id)
                            .and_then(|session| session.hibernated.take())
                    {
                        stopped.push((id, hibernated));
                    }
                }
                stopped
            })
            .await;
        for (id, hibernated) in stopped {
            let Hibernated {
                call,
                capacity,
                urgent,
                deferred,
            } = hibernated;
            drop((call, capacity));
            for message in urgent.into_iter().chain(deferred) {
                self.message_failed(root_session_id, message.id, undelivered.to_owned())
                    .await;
            }
            self.harness_turn_finished(root_session_id, id, Err(error()))
                .await;
        }
    }

    pub async fn is_root_session(&self, session_id: &str) -> bool {
        let session_id = session_id.to_owned();
        !self
            .state
            .call(move |state| state.root_by_session.contains_key(&session_id))
            .await
    }

    pub async fn child_session_id(&self, caller: &str, id: AgentId) -> std::io::Result<String> {
        self.await_restored(caller).await?;
        let _warm = self.warm(&self.root_of(caller), vec![id]).await?;
        let caller = caller.to_owned();
        self.state
            .call(move |state| {
                let root = state.authorize(&caller, id)?;
                state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id))
                    .map(|session| session.descriptor.session_id.clone())
                    .ok_or_else(|| std::io::Error::other(format!("unknown agent_id {id}")))
            })
            .await
    }

    #[doc(hidden)]
    pub async fn host_context(&self, root_session_id: &str, id: AgentId) -> Option<Arc<str>> {
        let _warm = self.warm(root_session_id, vec![id]).await.ok()?;
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id))
                    .and_then(|session| session.host_context.as_ref().map(Arc::clone))
            })
            .await
    }

    pub(super) async fn descriptor_for_session(&self, session_id: &str) -> Option<AgentDescriptor> {
        self.of_session(session_id, |session| session.descriptor.clone())
            .await
    }

    #[doc(hidden)]
    pub async fn host_context_for_session(&self, session_id: &str) -> Option<Arc<str>> {
        self.of_session(session_id, |session| session.host_context.clone())
            .await
            .flatten()
    }

    async fn lineage(&self, session_id: &str) -> Vec<AgentId> {
        let session_id = session_id.to_owned();
        self.state
            .call(move |state| {
                let Some(scope) = state
                    .root_by_session
                    .get(&session_id)
                    .and_then(|root| state.scopes.get(root))
                else {
                    return Vec::new();
                };
                let mut lineage = Vec::new();
                let mut next = scope.topology.agent_for_session(&session_id);
                while let Some(id) = next {
                    lineage.push(id);
                    next = scope.topology.parent(id);
                }
                lineage
            })
            .await
    }

    pub(super) async fn budgets(&self, session_id: &str) -> Vec<(AgentId, UsdAmount)> {
        let session_id = session_id.to_owned();
        self.state
            .call(move |state| {
                let Some(scope) = state
                    .root_by_session
                    .get(&session_id)
                    .and_then(|root| state.scopes.get(root))
                else {
                    return Vec::new();
                };
                let mut budgets = Vec::new();
                let mut next = scope.topology.agent_for_session(&session_id);
                while let Some(session) = next.and_then(|id| scope.sessions.get(&id)) {
                    if let Some(budget) = session.descriptor.budget_usd {
                        budgets.push((session.descriptor.id, budget));
                    }
                    next = session.descriptor.parent;
                }
                budgets
            })
            .await
    }

    pub(super) async fn set_budget(
        &self,
        root_session_id: &str,
        id: AgentId,
        budget: Option<UsdAmount>,
    ) -> std::io::Result<AgentSummary> {
        let _warm = self.warm(root_session_id, vec![id]).await?;
        let root = root_session_id.to_owned();
        let (descriptor, summary) = self
            .state
            .call(move |state| {
                let session = state
                    .scopes
                    .get_mut(&root)
                    .and_then(|scope| scope.sessions.get_mut(&id))?;
                session.descriptor.budget_usd = budget;
                let mut descriptor = session.descriptor.clone();
                descriptor.task = session.binding_task.clone();
                Some((descriptor, session.summary()))
            })
            .await
            .ok_or_else(|| std::io::Error::other(format!("unknown agent_id {id}")))?;
        self.persist_durably(root_session_id).await?;
        self.send(root_session_id, AgentUpdate::Added(descriptor));
        self.changed();
        Ok(summary)
    }

    pub(super) async fn reserve(&self, session_id: &str) -> std::io::Result<AgentReservation> {
        self.reserve_many(session_id, 1)
            .await?
            .pop()
            .ok_or_else(|| std::io::Error::other("no subagent was reserved"))
    }

    pub(super) async fn reserve_many(
        &self,
        session_id: &str,
        count: usize,
    ) -> std::io::Result<Vec<AgentReservation>> {
        let mut warm = None;
        loop {
            let session = session_id.to_owned();
            let reserved = self
                .state
                .call(move |state| {
                    state.session_or_cold(&session).map(drop)?;
                    Ok((0..count)
                        .map(|_| state.reserve_for(&session))
                        .collect::<std::io::Result<Vec<_>>>())
                })
                .await;
            match reserved {
                Ok(reserved) => {
                    let warm = warm.map(Arc::new);
                    let mut reserved = reserved?;
                    for reservation in &mut reserved {
                        reservation.warm.clone_from(&warm);
                    }
                    return Ok(reserved);
                }
                Err((root, id)) if warm.is_none() => {
                    warm = self.warm(&root, vec![id]).await?;
                    if warm.is_none() {
                        return Err(std::io::Error::other("subagent parent disappeared"));
                    }
                }
                Err(_) => return Err(std::io::Error::other("subagent parent disappeared")),
            }
        }
    }

    pub(super) async fn submit_result_durably(
        self: &Arc<Self>,
        session_id: &str,
        instruction_revision: Option<u64>,
        output: Value,
        resumed: bool,
    ) -> std::io::Result<(SubmissionOutcome, bool)> {
        self.submit_result_durably_inner(session_id, instruction_revision, output, resumed)
            .instrument(nanocode_trace::info_span!(
                "subagent.submit",
                session.id = session_id,
                instruction.revision = instruction_revision
            ))
            .await
    }

    async fn submit_result_durably_inner(
        self: &Arc<Self>,
        session_id: &str,
        instruction_revision: Option<u64>,
        output: Value,
        resumed: bool,
    ) -> std::io::Result<(SubmissionOutcome, bool)> {
        self.await_restored(session_id).await?;
        let session = session_id.to_owned();
        let (outcome, root) = self
            .state
            .call(move |state| -> std::io::Result<_> {
                let outcome =
                    state.submit_result(&session, instruction_revision, output, resumed)?;
                Ok((outcome, state.root_session_id(&session).to_owned()))
            })
            .await?;
        let durable = match outcome {
            SubmissionOutcome::Accepted { .. } => match self.persist_durably(&root).await {
                Ok(()) => true,
                Err(error) if is_fenced(&error) => {
                    nanocode_trace::debug!(%error, %root, "accepted subagent result is not journaled: another process owns the journal");
                    self.changed();
                    false
                }
                Err(error) => {
                    nanocode_trace::warn!(%error, %root, "accepted subagent result is not journaled yet");
                    self.changed();
                    false
                }
            },
            SubmissionOutcome::Superseded => false,
        };
        if matches!(outcome, SubmissionOutcome::Accepted { .. }) {
            self.notify_submitted(session_id, durable).await;
        }
        Ok((outcome, durable))
    }

    async fn persist_durably(&self, root_session_id: &str) -> std::io::Result<()> {
        journal::persist_durably(self, root_session_id).await
    }

    async fn notify_submitted(&self, session_id: &str, durable: bool) {
        let session = session_id.to_owned();
        let harness = self
            .state
            .call(move |state| {
                let root = state.root_session_id(&session).to_owned();
                let scope = state.scopes.get(&root)?;
                let id = scope.topology.agent_for_session(&session)?;
                scope.sessions.get(&id)?.harness().cloned()
            })
            .await;
        if let Some(harness) = harness {
            if durable {
                harness.submitted();
            }
            if !crate::sim::mutated(crate::sim::Mutation::SubmitKeepsTurn) {
                harness.end_after_tools().await;
            }
        }
    }

    pub(super) async fn turn_submitted(&self, root_session_id: &str, id: AgentId) -> bool {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id))
                    .and_then(|session| session.turn.as_ref())
                    .is_some_and(|turn| matches!(turn.stage, TurnStage::Submitted(_)))
            })
            .await
    }

    fn enqueue_status(
        &self,
        root_session_id: &str,
        id: AgentId,
        marks: Arc<AgentMarks>,
        job: OrderedJob,
    ) {
        let Some(registry) = self.this.get().cloned() else {
            self.send(
                root_session_id,
                match job {
                    OrderedJob::Status(status) => AgentUpdate::Status { id, status },
                    OrderedJob::Completion { status, revision } => AgentUpdate::Completion {
                        id,
                        status,
                        revision,
                    },
                    OrderedJob::Settle {
                        status, completion, ..
                    } => settled_update(id, status, completion),
                },
            );
            return;
        };
        marks.statuses.jobs.push(job);
        if marks.statuses.running.swap(true, Ordering::AcqRel) {
            return;
        }
        let root = root_session_id.to_owned();
        drop(platform::spawn(async move {
            let lane = &marks.statuses;
            loop {
                for job in lane.jobs.drain() {
                    let Some(registry) = registry.upgrade() else {
                        return;
                    };
                    registry.run_ordered(&root, id, &marks, job).await;
                }
                lane.running.store(false, Ordering::Release);
                if lane.jobs.is_empty() || lane.running.swap(true, Ordering::AcqRel) {
                    return;
                }
            }
        }));
    }

    async fn run_ordered(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
        marks: &AgentMarks,
        job: OrderedJob,
    ) {
        match job {
            OrderedJob::Status(status) => {
                self.send_unless_closed(root_session_id, id, AgentUpdate::Status { id, status })
                    .await
            }
            OrderedJob::Completion { status, revision } => {
                self.send_unless_closed(
                    root_session_id,
                    id,
                    AgentUpdate::Completion {
                        id,
                        status,
                        revision,
                    },
                )
                .await
            }
            OrderedJob::Settle {
                status,
                completion,
                harness,
            } => {
                if let Some(harness) = harness {
                    if !self.journal_holds_conversation(root_session_id, marks)
                        && let Ok(snapshot) = harness.snapshot().await
                    {
                        self.record_checkpoint(root_session_id, id, marks, snapshot);
                    }
                    self.finish_pending_checkpoint(root_session_id);
                }

                self.facts_record_settled(root_session_id, id).await;
                match self.persist_durably(root_session_id).await {
                    Ok(()) => {}
                    Err(error) if is_fenced(&error) => nanocode_trace::debug!(
                        %error, %root_session_id,
                        "settled subagent turn not journaled: another process owns the journal"
                    ),
                    Err(error) => nanocode_trace::warn!(
                        %error, %root_session_id,
                        "settled subagent turn not journaled yet; the writer retries"
                    ),
                }
                self.send_unless_closed(
                    root_session_id,
                    id,
                    settled_update(id, status, completion),
                )
                .await;
                self.changed();
            }
        }
    }

    async fn send_unless_closed(&self, root_session_id: &str, id: AgentId, update: AgentUpdate) {
        let Some(registry) = self.shared() else {
            return;
        };
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                let closed = state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id))
                    .is_some_and(|session| matches!(session.status, AgentStatus::Closed));
                let stale = closed
                    && matches!(&update, AgentUpdate::Status { status, .. } if !matches!(status, AgentStatus::Closed));
                if !stale {
                    registry.send(&root, update);
                }
            })
            .await;
    }

    pub async fn acknowledge_completion(&self, root_session_id: &str, id: AgentId, revision: u64) {
        let root = root_session_id.to_owned();
        let acknowledged = self
            .state
            .call(move |state| {
                match state
                    .scopes
                    .get_mut(&root)
                    .and_then(|scope| scope.sessions.get_mut(&id))
                {
                    Some(session) if session.completion.awaits(revision) => {
                        session.clear_completion();
                        let mark = wait_mark(&session.status, revision);
                        session.waited.retain(|waited| waited.session != root);
                        session.waited.push(durable::Waited {
                            session: root.clone(),
                            call: String::new(),
                            mark,
                        });
                        true
                    }
                    _ => false,
                }
            })
            .await;
        if acknowledged {
            self.completion_retries.update(|retries| {
                retries.remove(&(root_session_id.to_owned(), id));
            });
            self.changed();
        }
    }

    pub fn retry_completion(self: &Arc<Self>, root_session_id: &str, id: AgentId, revision: u64) {
        let key = (root_session_id.to_owned(), id);
        let Some(delay) = self.completion_retries.try_update(|retries| {
            let entry = retries.entry(key.clone()).or_insert((0, false));
            if entry.1 {
                return None;
            }
            entry.1 = true;
            entry.0 = entry.0.saturating_add(1);
            Some(completion_retry_delay(entry.0))
        }) else {
            return;
        };
        nanocode_trace::warn!(%id, revision, ?delay, "subagent completion was not delivered; retrying");

        let registry = Arc::downgrade(self);
        drop(platform::spawn(async move {
            platform::sleep(delay).await;
            let Some(registry) = registry.upgrade() else {
                return;
            };
            registry.completion_retries.update(|retries| {
                if let Some(entry) = retries.get_mut(&key) {
                    entry.1 = false;
                }
            });
            let lookup = key.clone();
            let status = registry
                .state
                .call(move |state| {
                    state
                        .scopes
                        .get(&lookup.0)
                        .and_then(|scope| scope.sessions.get(&lookup.1))
                        .filter(|session| session.status.wakes_parent())
                        .and_then(|session| {
                            let pending = session.completion.revision()?;
                            (pending >= revision).then(|| {
                                (session.status.clone(), Arc::clone(&session.marks), pending)
                            })
                        })
                })
                .await;
            if let Some((status, lane, revision)) = status {
                registry.enqueue_status(
                    &key.0,
                    key.1,
                    lane,
                    OrderedJob::Completion { status, revision },
                );
            }
        }));
    }

    async fn reconcile_board(&self, root_session_id: &str) {
        let Some(coordination) = Option::clone(&self.coordination.get()) else {
            return;
        };
        let root = root_session_id.to_owned();
        let finished = self
            .state
            .call(move |state| {
                let mut finished = state
                    .scopes
                    .get(&root)
                    .map(|scope| {
                        scope
                            .sessions
                            .sessions
                            .iter()
                            .filter(|(_, session)| {
                                session.turn.is_none()
                                    && matches!(
                                        session.status,
                                        AgentStatus::Completed { .. } | AgentStatus::Failed { .. }
                                    )
                            })
                            .map(|(id, session)| {
                                (*id, session.status.clone(), session.completion.revision())
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                finished.sort_by_key(|(id, _, _)| *id);
                finished
            })
            .await;
        if !finished.is_empty() {
            coordination.reconcile(root_session_id, finished);
        }
    }

    async fn announce_cold_completions(&self, root_session_id: &str) {
        let root = root_session_id.to_owned();
        let leaves = self
            .state
            .call(move |state| {
                state
                    .scopes
                    .get(&root)
                    .map(|scope| {
                        scope
                            .cold_pending
                            .values()
                            .filter(|pending| !pending.completions.is_empty())
                            .map(|pending| {
                                pending
                                    .completions
                                    .iter()
                                    .map(|(id, _)| *id)
                                    .collect::<Vec<_>>()
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
            })
            .await;
        for ids in leaves {
            match self.warm(root_session_id, ids.clone()).await {
                Ok(warm) => {
                    self.announce_restored_completions(root_session_id, &ids)
                        .await;
                    drop(warm);
                }
                Err(error) => {
                    nanocode_trace::warn!(%error, root_session_id, "restored subagent completions could not be read back to announce them");
                }
            }
        }
    }

    async fn warm_pending(&self, session_id: &str) -> std::io::Result<Option<Warm>> {
        let session = session_id.to_owned();
        let (root, ids) = self
            .state
            .call(move |state| {
                let root = state.root_session_id(&session).to_owned();
                let ids = state
                    .scopes
                    .get(&root)
                    .map(AgentScope::cold_pending_ids)
                    .unwrap_or_default();
                (root, ids)
            })
            .await;
        if ids.is_empty() {
            return Ok(None);
        }
        self.warm(&root, ids).await
    }

    async fn announce_restored_completions(&self, root_session_id: &str, ids: &[AgentId]) {
        for &id in ids {
            let root = root_session_id.to_owned();
            let announced = self
                .state
                .call(move |state| {
                    let session = state
                        .scopes
                        .get_mut(&root)
                        .and_then(|scope| scope.sessions.get_mut(&id))?;
                    let revision = session.completion.revision()?;
                    if !session.status.wakes_parent() {
                        return None;
                    }
                    let descriptor = std::mem::take(&mut session.announce).then(|| {
                        let mut descriptor = session.descriptor.clone();
                        descriptor.task = session.binding_task.clone();
                        descriptor
                    });
                    Some((
                        descriptor,
                        session.status.clone(),
                        revision,
                        Arc::clone(&session.marks),
                    ))
                })
                .await;
            let Some((descriptor, status, revision, lane)) = announced else {
                continue;
            };
            if let Some(descriptor) = descriptor {
                self.send(root_session_id, AgentUpdate::Added(descriptor));
            }
            self.enqueue_status(
                root_session_id,
                id,
                lane,
                OrderedJob::Completion { status, revision },
            );
        }
        self.changed();
    }

    pub(super) async fn begin_turn_steer(
        &self,
        root_session_id: &str,
        id: AgentId,
    ) -> Option<TurnSteer> {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| state.begin_turn_steer(&root, id))
            .await
    }

    pub(super) async fn turn_interrupted(&self, root_session_id: &str, id: AgentId) -> bool {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id))
                    .and_then(|session| session.turn.as_ref())
                    .is_some_and(|turn| turn.interrupted)
            })
            .await
    }

    pub(super) async fn finish_turn_steer(
        &self,
        root_session_id: &str,
        steer: TurnSteer,
        committed: bool,
    ) {
        let root = root_session_id.to_owned();
        self.state
            .send(move |state| state.finish_turn_steer(&root, steer, committed));
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn insert(
        self: &Arc<Self>,
        root_session_id: String,
        descriptor: AgentDescriptor,
        host_context: Option<Arc<str>>,
        agent: Agent,
        event_task: Task<()>,
        contract: OutputContract,
        spawned: Option<durable::Spawned>,
    ) -> std::io::Result<Arc<AgentMarks>> {
        let marks = Arc::<AgentMarks>::default();
        let created = Arc::clone(&marks);
        let OutputContract {
            validator,
            schema,
            value,
        } = contract;
        let id = descriptor.id;
        let child_session_id = descriptor.session_id.clone();

        let checkpoint = if self.store_for(&root_session_id).is_some() {
            match agent.checkpoint().await {
                Ok(snapshot) => Some(snapshot),
                Err(error) => {
                    event_task.abort();
                    let _ = agent.shutdown().await;
                    return Err(std::io::Error::other(error));
                }
            }
        } else {
            None
        };
        let registry = Arc::clone(self);
        let root = root_session_id.clone();
        self.state
            .call(move |state| -> std::io::Result<()> {
                let root_session_id = root;
                state.validate_insert(&root_session_id, &descriptor)?;
                let (harness, harness_task) = harness::spawn(
                    root_session_id.clone(),
                    descriptor.id,
                    descriptor.context(),
                    agent,
                    registry.capacity.clone(),
                    Arc::downgrade(&registry),
                    schema.clone(),
                    harness::Contract::Pending { assignment: None },
                );
                if let Some(snapshot) = checkpoint {
                    registry.record_checkpoint(&root_session_id, descriptor.id, &marks, snapshot);
                }
                state.insert(
                    root_session_id,
                    descriptor.id,
                    descriptor.session_id.clone(),
                    ChildSession {
                        binding_task: descriptor.task.clone(),
                        descriptor,
                        host_context,
                        event_task: Some(event_task),
                        residency: Residency::Resident(harness),
                        harness_task: Some(harness_task),
                        status: AgentStatus::Pending,
                        turn: None,
                        output_validator: validator,
                        output_schema: value,
                        stored_runtime: StoredRuntime::None,
                        next_instruction_revision: 0,
                        last_output: None,
                        follow_up_output: None,
                        delegated_turn: false,
                        last_used: 0,
                        resume_attempts: 0,
                        in_flight_calls: Vec::new(),
                        in_flight_omitted: 0,
                        completion: Completion::None,
                        cancelled_revision: None,
                        in_spawning_turn: false,
                        settled_revision: None,
                        usage: AgentUsage::default(),
                        in_flight_progress: durable::OmittedProgress::default(),
                        hibernated: None,
                        hibernations: 0,
                        claim: ResidencyClaim::Free,
                        marks,
                        changes: None,
                        announce: false,
                        journal_generation: 0,
                        conversation: false,
                        waited: Vec::new(),
                        sent: Vec::new(),
                        spawned,
                    },
                )
            })
            .await?;
        self.roots.update(|roots| {
            roots.insert(child_session_id.clone(), root_session_id.clone());
        });
        self.changed();
        let mut cancellation = self.batch_startup();
        cancellation.track(&root_session_id, id);
        let saved = if self.store_for(&root_session_id).is_some() {
            self.save_scope(&root_session_id).await
        } else {
            Ok(())
        };
        cancellation.cleanup = None;
        if let Err(error) = saved {
            let root = root_session_id.clone();
            self.state
                .call(move |state| {
                    if let Some(session) = state
                        .scopes
                        .get_mut(&root)
                        .and_then(|scope| scope.sessions.get_mut(&id))
                        && let Some(events) = session.event_task.take()
                    {
                        events.abort();
                    }
                })
                .await;
            return match self.close_batch(&root_session_id, vec![id]).await {
                Ok(()) => Err(error),
                Err(cleanup) => Err(std::io::Error::other(format!(
                    "{error}; subagent startup cleanup failed: {cleanup}"
                ))),
            };
        }
        Ok(created)
    }

    pub(super) fn queues_spawns(&self) -> bool {
        self.queue_spawns.load(Ordering::Relaxed)
    }

    pub(super) async fn ensure_resident(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
    ) -> std::io::Result<()> {
        self.rehydrate(root_session_id, id, MessagePurpose::Coordinate)
            .await
            .map(drop)
    }

    #[doc(hidden)]
    #[must_use]
    pub fn agent_handle(&self, session_id: &str) -> Option<AgentHandle> {
        self.session_handle(session_id)
    }

    pub(super) fn session_handle(&self, session_id: &str) -> Option<AgentHandle> {
        self.session_handles
            .read(|handles| handles.get(session_id).cloned())
    }

    pub(super) async fn insert_unstarted(
        self: &Arc<Self>,
        root_session_id: String,
        descriptor: AgentDescriptor,
        host_context: Option<Arc<str>>,
        contract: OutputContract,
        spawned: Option<durable::Spawned>,
        unstarted: UnstartedState,
    ) -> std::io::Result<()> {
        let UnstartedState {
            runtime,
            start,
            usage,
        } = unstarted;
        let id = descriptor.id;
        let child_session_id = descriptor.session_id.clone();
        let root = root_session_id.clone();
        self.state
            .call(move |state| -> std::io::Result<()> {
                state.validate_insert(&root, &descriptor)?;
                let mut session = ChildSession::restored(
                    descriptor.clone(),
                    host_context,
                    AgentStatus::Pending,
                    contract,
                    StoredRuntime::Unstarted(Arc::new(runtime)),
                    0,
                    None,
                );
                session.announce = false;
                session.spawned = spawned;
                session.usage = usage;
                let (id, session_id) = (descriptor.id, descriptor.session_id);
                state.insert(root, id, session_id, session)
            })
            .await?;
        self.roots.update(|roots| {
            roots.insert(child_session_id.clone(), root_session_id.clone());
        });
        self.changed();
        if self.store_for(&root_session_id).is_some()
            && let Err(error) = self.save_scope(&root_session_id).await
        {
            return match self.close_batch(&root_session_id, vec![id]).await {
                Ok(()) => Err(error),
                Err(cleanup) => Err(std::io::Error::other(format!(
                    "{error}; subagent startup cleanup failed: {cleanup}"
                ))),
            };
        }
        if start {
            self.enqueue_unstarted(&root_session_id, id);
        }
        Ok(())
    }

    fn enqueue_unstarted(self: &Arc<Self>, root_session_id: &str, id: AgentId) {
        let _ = self.unstarted.send((Arc::from(root_session_id), id));
        let Some(mut queue) = self.unstarted_queue.take() else {
            return;
        };
        let capacity = self.capacity.clone();
        let registry = Arc::downgrade(self);
        drop(platform::spawn(async move {
            while let Some((root, id)) = queue.recv().await {
                let turn = capacity.acquire(Waiter::Spawn).await;
                let Some(registry) = registry.upgrade() else {
                    return;
                };
                drop(platform::spawn(async move {
                    super::tools::start_unstarted(&registry, &root, id, turn).await;
                }));
            }
        }));
    }

    pub(super) async fn unstarted(
        &self,
        root_session_id: &str,
        id: AgentId,
    ) -> Option<UnstartedChild> {
        loop {
            let root = root_session_id.to_owned();
            let mailbox = self.state.clone();
            let claimed = self
                .state
                .call(move |state| {
                    let scope = state.scopes.get_mut(&root)?;
                    let session = scope.sessions.get(&id)?;
                    let StoredRuntime::Unstarted(unstarted) = &session.stored_runtime else {
                        return None;
                    };
                    if !matches!(session.status, AgentStatus::Pending)
                        || session.harness().is_some()
                    {
                        return None;
                    }
                    let unstarted = Arc::clone(unstarted);
                    let descriptor = session.descriptor.clone();
                    let host_context = session.host_context.clone();
                    let output_schema = session.output_schema.clone();
                    let parent_session = descriptor
                        .parent
                        .and_then(|parent| scope.sessions.get(&parent))
                        .map_or_else(
                            || root.clone(),
                            |parent| parent.descriptor.session_id.clone(),
                        );
                    let Some(held) = scope.claim(BTreeMap::from([(id, ClaimKind::Start)])) else {
                        return Some(Err(scope.residency.subscribe()));
                    };
                    Some(Ok(UnstartedChild {
                        _claim: Claimed {
                            state: mailbox,
                            root,
                            held,
                        },
                        descriptor,
                        parent_session,
                        host_context,
                        output_schema,
                        unstarted,
                    }))
                })
                .await?;
            match claimed {
                Ok(child) => return Some(child),
                Err(mut released) => released.changed().await.ok()?,
            }
        }
    }

    pub(super) async fn reissue_unstarted(
        &self,
        root_session_id: &str,
        id: AgentId,
    ) -> std::io::Result<String> {
        let root = root_session_id.to_owned();
        let (previous, issued) = self
            .state
            .call(move |state| {
                let scope = state.scopes.get_mut(&root)?;
                let session = scope.sessions.get(&id)?;
                let StoredRuntime::Unstarted(unstarted) = &session.stored_runtime else {
                    return None;
                };
                if !matches!(session.status, AgentStatus::Pending) || session.harness().is_some() {
                    return None;
                }
                let reissued = Arc::new(unstarted.reissued());
                let previous = session.descriptor.session_id.clone();
                let issued = nanocode_platform::uuid_v7().to_string();
                scope.topology.rebind(id, &previous, issued.clone());
                let session = scope.sessions.get_mut(&id)?;
                session.descriptor.session_id.clone_from(&issued);
                session.stored_runtime = StoredRuntime::Unstarted(reissued);
                state.root_by_session.remove(&previous);
                state.root_by_session.insert(issued.clone(), root.clone());
                Some((previous, issued))
            })
            .await
            .ok_or_else(|| {
                std::io::Error::other(format!("subagent {id} was stopped before it started"))
            })?;
        self.roots.update(|roots| {
            roots.remove(&previous);
            roots.insert(issued.clone(), root_session_id.to_owned());
        });
        Ok(issued)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn attach_started(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
        agent: Agent,
        events: nanocode_agent_core::AgentEvents,
        model: Option<nanocode_agent_core::ModelSelection>,
        thinking: Option<nanocode_agent_core::Thinking>,
        reasoning_mode: nanocode_agent_core::ReasoningMode,
        schema: String,
    ) -> std::io::Result<()> {
        lifecycle::attach_started(
            self,
            root_session_id,
            id,
            agent,
            events,
            model,
            thinking,
            reasoning_mode,
            schema,
        )
        .await
    }

    pub(super) async fn fail_unstarted(
        &self,
        root_session_id: &str,
        id: AgentId,
        error: String,
        persist: bool,
    ) {
        let root = root_session_id.to_owned();
        let settled = self.state.call(move |state| {
            let session = state
                .scopes
                .get_mut(&root)
                .and_then(|scope| scope.sessions.get_mut(&id))
                .filter(|session| {
                    !session.active() && matches!(session.status, AgentStatus::Pending)
                })?;
            let harness = match std::mem::replace(&mut session.residency, Residency::Evicted) {
                Residency::Resident(harness) => Some(harness),
                Residency::Detached | Residency::Evicted => None,
            };
            session.status = AgentStatus::Failed { error };
            session.stored_runtime = StoredRuntime::None;
            let settled = session.next_instruction_revision.saturating_add(1);
            session.next_instruction_revision = settled;
            session.settled_revision = Some(settled);
            let completion = session.descriptor.parent.is_none().then_some(settled);
            if let Some(revision) = completion {
                session.settle_completion(revision);
            }
            Some((
                session.status.clone(),
                completion,
                harness,
                Arc::clone(&session.marks),
            ))
        });
        let Some((status, completion, harness, lane)) = settled.await else {
            return;
        };
        let job = if persist {
            OrderedJob::Settle {
                status,
                completion,
                harness,
            }
        } else {
            OrderedJob::notification(status, completion)
        };
        self.enqueue_status(root_session_id, id, lane, job);
        self.changed();
    }

    pub(super) async fn launch_initial_turn(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
        prompt: String,
        capacity: TurnCapacity,
    ) -> std::io::Result<()> {
        lifecycle::launch_initial_turn(self, root_session_id, id, prompt, capacity).await
    }

    pub(super) async fn pending_turn(
        &self,
        root: &str,
        id: AgentId,
        session_id: &str,
    ) -> std::io::Result<Option<(String, serde_json::Value)>> {
        if let Some(pending) = self.remote_pending_turn(root, id, session_id).await {
            return Ok(pending);
        }
        match self.store_for(root) {
            Some(store) => store.pending_turn(session_id).await,
            None => Ok(self
                .claims
                .update(|claims| claims.open.remove(session_id))),
        }
    }

    pub(super) async fn remote_pending_turn(
        &self,
        root: &str,
        id: AgentId,
        session_id: &str,
    ) -> Option<Option<(String, serde_json::Value)>> {
        let resolver = Option::clone(&self.pending_turns.get())?;
        let scope = root.to_owned();
        let resuming = self
            .state
            .call(move |state| {
                state
                    .scopes
                    .get(&scope)
                    .and_then(|scope| scope.sessions.get(&id))
                    .is_some_and(|session| session.resume_attempts > 0)
            })
            .await;
        let mut attempt = 0_u32;
        while let Some(pending) = resuming.then(|| resolver(session_id)).flatten() {
            match pending.await {
                Ok(pending) => return Some(pending),
                Err(error) => {
                    attempt = attempt.saturating_add(1);
                    let delay = completion_retry_delay(attempt);
                    nanocode_trace::warn!(%error, session_id, ?delay, "the pending turn of a restored subagent did not answer; retrying");
                    platform::sleep(delay).await;
                }
            }
        }
        None
    }

    pub(super) async fn harness_turn_started(
        &self,
        root_session_id: &str,
        id: AgentId,
        recovered: Option<u64>,
        context: Option<&AgentContext>,
    ) -> Option<StartedTurn> {
        let recovering = recovered.is_some();
        let root = root_session_id.to_owned();
        let context = context.cloned();
        let (started, descriptor) = self
            .state
            .call(move |state| {
                let mut descriptor = None;
                let last_used = state.next_access();
                let Some(session) = state
                    .scopes
                    .get_mut(&root)
                    .and_then(|scope| scope.sessions.get_mut(&id))
                else {
                    return (None, None);
                };
                let started = if !session.status.can_start_turn() || session.active() {
                    None
                } else {
                    let revision = if let Some(recovered) = recovered {
                        session.next_instruction_revision.max(recovered)
                    } else {
                        let Some(next) = session.next_instruction_revision.checked_add(1) else {
                            return (None, None);
                        };
                        next
                    };

                    let delegated = std::mem::take(&mut session.delegated_turn);
                    let completed =
                        !delegated && matches!(session.status, AgentStatus::Completed { .. });
                    if completed || !recovering {
                        session.follow_up_output =
                            completed.then(|| session.last_output.clone()).flatten();
                    }
                    if !matches!(session.status, AgentStatus::Interrupted) {
                        session.in_flight_calls = Vec::new();
                        session.in_flight_omitted = 0;
                        session.in_flight_progress = durable::OmittedProgress::default();
                    }
                    session.next_instruction_revision = revision;
                    session.turn = Some(ActiveTurn {
                        revision,
                        stage: TurnStage::Working,
                        interrupted: false,
                        resumed: session.resume_attempts > 0,
                        reminded: false,
                    });
                    session.last_used = last_used;
                    session.status = AgentStatus::Running;
                    if let Some(context) = &context
                        && session.descriptor.context().as_ref() != Some(context)
                    {
                        session.descriptor.model = Some(context.model.clone());
                        session.descriptor.thinking = Some(context.thinking);
                        session.descriptor.reasoning_mode = context.reasoning_mode;
                        let mut updated = session.descriptor.clone();
                        updated.task = session.binding_task.clone();
                        descriptor = Some(updated);
                    }
                    Some((
                        StartedTurn {
                            revision,
                            keeps_result: session.follow_up_output.is_some(),
                        },
                        Arc::clone(&session.marks),
                    ))
                };
                (started, descriptor)
            })
            .await;
        let (started, lane) = started?;
        if let Some(descriptor) = descriptor {
            self.send(root_session_id, AgentUpdate::Added(descriptor));
        }
        self.enqueue_status(
            root_session_id,
            id,
            lane,
            OrderedJob::Status(AgentStatus::Running),
        );
        self.changed();
        Some(started)
    }

    pub(super) async fn harness_turn_start_failed(
        &self,
        root_session_id: &str,
        id: AgentId,
        error: String,
    ) {
        let root = root_session_id.to_owned();
        let settled = self
            .state
            .call(move |state| {
                let session = state
                    .scopes
                    .get_mut(&root)
                    .and_then(|scope| scope.sessions.get_mut(&id))?;
                let turn_revision = session.turn.take().map(|turn| turn.revision);
                if !matches!(session.status, AgentStatus::Closing | AgentStatus::Closed) {
                    session.status = AgentStatus::Failed { error };
                }
                let settled = turn_revision.unwrap_or_else(|| {
                    let next = session.next_instruction_revision.saturating_add(1);
                    session.next_instruction_revision = next;
                    next
                });
                session.settled_revision = Some(settled);
                let completion = (session.status.wakes_parent()
                    && session.descriptor.parent.is_none())
                .then_some(settled);
                if let Some(revision) = completion {
                    session.settle_completion(revision);
                }
                Some((session.status.clone(), completion, Arc::clone(&session.marks)))
            })
            .await;
        let Some((status, completion, lane)) = settled else {
            return;
        };
        self.enqueue_status(
            root_session_id,
            id,
            lane,
            OrderedJob::Settle {
                status,
                completion,
                harness: None,
            },
        );
        self.changed();
    }

    pub(super) async fn remind_resumed_turn(
        &self,
        root_session_id: &str,
        id: AgentId,
        usage: Option<TurnUsage>,
        final_message: &str,
    ) -> Option<u64> {
        let root = root_session_id.to_owned();
        let final_message = final_message.to_owned();
        self.state
            .call(move |state| {
                let session = state.scopes.get_mut(&root)?.sessions.get_mut(&id)?;
                if matches!(session.status, AgentStatus::Closing | AgentStatus::Closed)
                    || session.follow_up_output.is_some()
                {
                    return None;
                }
                if accept_final_message(
                    &session.output_validator,
                    &session.output_schema,
                    &final_message,
                )
                .is_some()
                {
                    return None;
                }
                let turn = session.turn.as_mut().filter(|turn| {
                    matches!(turn.stage, TurnStage::Working) && (turn.resumed || !turn.reminded)
                })?;
                turn.resumed = false;
                turn.reminded = true;
                let revision = turn.revision;
                if let Some(usage) = &usage {
                    session.usage.record(usage);
                }
                Some(revision)
            })
            .await
    }

    pub(super) async fn harness_turn_finished(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
        result: AgentResult<TurnResult>,
    ) {
        lifecycle::harness_turn_finished(self, root_session_id, id, result).await
    }

    async fn enforce_resident_limit(self: &Arc<Self>, root_session_id: &str) {
        loop {
            let root = root_session_id.to_owned();
            let limit = self.max_resident.load(Ordering::Relaxed);
            let mailbox = self.state.clone();
            let Ok(evictions) = self
                .when_messages_flow(root_session_id, move |state| {
                    state.take_resident_evictions(&mailbox, &root, limit)
                })
                .await
            else {
                return;
            };
            if evictions.is_empty() {
                return;
            }
            let evicting = evictions
                .into_iter()
                .map(|eviction| {
                    let registry = Arc::clone(self);
                    let root = root_session_id.to_owned();
                    platform::spawn(async move { registry.evict(&root, eviction).await })
                })
                .collect::<Vec<_>>();
            let mut kept = false;
            for evicted in evicting {
                kept |= !matches!(evicted.await, Ok(true));
            }
            if kept {
                return;
            }
        }
    }

    async fn evict(&self, root_session_id: &str, eviction: ResidentEviction) -> bool {
        lifecycle::evict(self, root_session_id, eviction).await
    }

    pub(super) async fn harness_closed(&self, root_session_id: &str, id: AgentId) {
        let root = root_session_id.to_owned();
        let closed = self
            .state
            .call(move |state| {
                let scope = state.scopes.get_mut(&root)?;

                let detach = scope.life.closing();
                let announce = !scope.life.released();
                if scope
                    .sessions
                    .get(&id)
                    .is_some_and(|session| session.hibernated.is_some())
                {
                    return None;
                }
                let session = scope.sessions.get_mut(&id)?;
                let status = if matches!(session.status, AgentStatus::Closed) {
                    None
                } else {
                    let evicted = matches!(session.residency, Residency::Evicted)
                        && !matches!(session.status, AgentStatus::Closing);
                    session.residency = if evicted {
                        Residency::Evicted
                    } else {
                        Residency::Detached
                    };
                    session.turn = None;
                    if evicted {
                        None
                    } else {
                        session.status = AgentStatus::Closed;
                        Some(AgentStatus::Closed)
                    }
                };
                Some((
                    status.filter(|_| announce),
                    detach,
                    session.descriptor.session_id.clone(),
                ))
            })
            .await;
        let Some((status_update, detach, session_id)) = closed else {
            return;
        };
        self.session_handles.update(|handles| {
            handles.remove(&session_id);
        });
        if let Some(released) = Option::clone(&self.session_released.get()) {
            released(&session_id);
        }
        if let Some(status) = status_update {
            let update = AgentUpdate::Status { id, status };
            self.coordinate(root_session_id, &update);
            let _ = send_update(&self.updates, root_session_id, update, detach);
        }
        self.changed();
    }

    async fn runtime_closed(&self, root_session_id: &str, id: AgentId, hibernations: u64) {
        let root = root_session_id.to_owned();
        let harness = self
            .state
            .call(move |state| {
                let session = state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id));
                if session.is_some_and(|session| session.hibernations != hibernations) {
                    return None;
                }
                Some(
                    session
                        .filter(|session| {
                            !matches!(session.status, AgentStatus::Closing | AgentStatus::Closed)
                        })
                        .and_then(|session| session.harness().cloned()),
                )
            })
            .await;
        let Some(harness) = harness else {
            return;
        };
        let Some(harness) = harness else {
            self.harness_closed(root_session_id, id).await;
            return;
        };
        drop(harness.close().await);
    }

    pub(super) fn send(&self, root_session_id: &str, update: AgentUpdate) {
        self.coordinate(root_session_id, &update);
        if let AgentUpdate::Completion { id, revision, .. } = &update {
            self.schedule_parent_continuation(root_session_id, *id, *revision);
        }
        let _ = send_update(&self.updates, root_session_id, update, false);
    }

    fn schedule_parent_continuation(&self, root_session_id: &str, id: AgentId, revision: u64) {
        let resolver = Option::clone(&self.parent_resolver.get());
        let (Some(resolver), Some(registry)) = (resolver, self.this.get().and_then(Weak::upgrade))
        else {
            return;
        };
        let mut completion = (id, revision);
        let completions = loop {
            if let Some(sender) = self
                .completion_batches
                .read(|batches| batches.get(root_session_id).cloned())
                .filter(|sender| !sender.is_closed())
            {
                match sender.send(completion) {
                    Ok(()) => return,
                    Err(mpsc::error::SendError(returned)) => completion = returned,
                }
            }
            let (sender, completions) = mpsc::unbounded_channel();
            let installed =
                self.completion_batches
                    .try_update(|batches| match batches.get(root_session_id) {
                        Some(existing) if !existing.is_closed() => None,
                        _ => {
                            batches.insert(root_session_id.to_owned(), sender.clone());
                            Some(())
                        }
                    });
            if installed.is_some() {
                let _ = sender.send(completion);
                break completions;
            }
        };
        drop(platform::spawn(continue_root(
            registry,
            resolver,
            root_session_id.to_owned(),
            completions,
        )));
    }

    async fn continue_parent_batch(
        self: &Arc<Self>,
        parent: &Agent,
        root_session_id: &str,
        completions: Vec<(AgentId, u64)>,
    ) -> std::io::Result<Vec<Arc<Signal>>> {
        self.dispatch_parent_batch(parent, root_session_id, completions)
            .await
    }

    async fn root_active(&self, root_session_id: &str) -> bool {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                state.scopes.get_mut(&root).is_some_and(|scope| {
                    scope.sessions.any_active_direct() || !scope.cold_direct.is_empty()
                })
            })
            .await
    }

    async fn completion_deadline(&self, root_session_id: &str) -> Option<Instant> {
        if !self.root_active(root_session_id).await {
            self.completion_wakes
                .update(|wakes| wakes.remove(root_session_id));
            return None;
        }
        let (first, last) = self
            .completion_wakes
            .read(|wakes| wakes.get(root_session_id).copied())?;
        let delay = last
            .saturating_duration_since(first)
            .min(MAX_COMPLETION_COALESCE);
        let deadline = last + delay;
        (nanocode_platform::now() < deadline).then_some(deadline)
    }

    async fn record_completion_wake(&self, root_session_id: &str) {
        let active = self.root_active(root_session_id).await;
        let now = nanocode_platform::now();
        self.completion_wakes.update(|wakes| {
            if active {
                wakes
                    .entry(root_session_id.to_owned())
                    .or_insert((now, now))
                    .1 = now;
            } else {
                wakes.remove(root_session_id);
            }
        });
    }

    fn route_claimed(&self, root_session_id: &str, id: AgentId, revision: u64) -> bool {
        let key = (root_session_id.to_owned(), id);
        !crate::sim::mutated(crate::sim::Mutation::RouteSkipsClaim)
            && self
                .completion_routes
                .read(|routes| routes.get(&key) == Some(&revision))
    }

    fn claim_route(&self, root_session_id: &str, id: AgentId, revision: u64) -> bool {
        if crate::sim::mutated(crate::sim::Mutation::RouteSkipsClaim) {
            return true;
        }
        let key = (root_session_id.to_owned(), id);
        self.completion_routes
            .try_update(|routes| {
                (routes.get(&key) != Some(&revision)).then(|| {
                    routes.insert(key.clone(), revision);
                })
            })
            .is_some()
    }

    fn release_route(&self, root_session_id: &str, id: AgentId, revision: u64) {
        let key = (root_session_id.to_owned(), id);
        self.completion_routes.update(|routes| {
            if routes.get(&key) == Some(&revision) {
                routes.remove(&key);
            }
        });
    }

    async fn dispatch_parent_batch(
        self: &Arc<Self>,
        parent: &Agent,
        root_session_id: &str,
        completions: Vec<(AgentId, u64)>,
    ) -> std::io::Result<Vec<Arc<Signal>>> {
        delivery::dispatch_parent_batch(self, parent, root_session_id, completions).await
    }

    fn watch_steer(
        &self,
        root_session_id: &str,
        parent: &Agent,
        request_id: &str,
        prompt: &str,
    ) -> (oneshot::Receiver<NoticeOutcome>, Arc<Signal>) {
        let (outcome, steered) = oneshot::channel();
        let injected = Arc::new(Signal::new());
        let mut steer = SteerWatch {
            injected: Arc::clone(&injected),
            request_id: request_id.to_owned(),
            prompt: prompt.to_owned(),
            outcome,
        };
        loop {
            let watcher = self
                .steer_watchers
                .read(|watchers| watchers.get(root_session_id).cloned())
                .filter(|watcher| !watcher.is_closed());
            let watcher = match watcher {
                Some(watcher) => watcher,
                None => {
                    let (watcher, steers) = mpsc::unbounded_channel();
                    let installed = self.steer_watchers.try_update(|watchers| {
                        match watchers.get(root_session_id) {
                            Some(existing) if !existing.is_closed() => None,
                            _ => {
                                watchers.insert(root_session_id.to_owned(), watcher.clone());
                                Some(())
                            }
                        }
                    });
                    if installed.is_none() {
                        continue;
                    }
                    drop(platform::spawn(NoticeOutcome::of_steers(
                        parent.subscribe(),
                        parent.downgrade(),
                        steers,
                    )));
                    watcher
                }
            };
            match watcher.send(steer) {
                Ok(()) => return (steered, injected),
                Err(mpsc::error::SendError(returned)) => steer = returned,
            }
        }
    }

    async fn route_completions(
        self: &Arc<Self>,
        parent: &Agent,
        root_session_id: &str,
        group: Vec<(AgentId, u64, AgentStatus, String, u32)>,
    ) -> Option<Arc<Signal>> {
        delivery::route_completions(self, parent, root_session_id, group).await
    }

    pub async fn continue_parent(
        self: &Arc<Self>,
        parent: &Agent,
        root_session_id: &str,
        id: AgentId,
        revision: u64,
    ) -> std::io::Result<bool> {
        self.dispatch_parent(parent, root_session_id, id, revision)
            .await
            .map(|routed| !matches!(routed, Routed::Skipped))
    }

    async fn dispatch_parent(
        self: &Arc<Self>,
        parent: &Agent,
        root_session_id: &str,
        id: AgentId,
        revision: u64,
    ) -> std::io::Result<Routed> {
        delivery::dispatch_parent(self, parent, root_session_id, id, revision).await
    }

    async fn peek_completion(
        &self,
        root_session_id: &str,
        id: AgentId,
        revision: u64,
    ) -> Option<(AgentStatus, String, u32, bool)> {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                state
                    .scopes
                    .get(&root)
                    .and_then(|scope| scope.sessions.get(&id))
                    .filter(|session| {
                        session.completion.awaits(revision) && session.status.wakes_parent()
                    })
                    .map(|session| {
                        (
                            session.status.clone(),
                            session.descriptor.session_id.clone(),
                            session.completion.attempt(),
                            session.completion.parked(),
                        )
                    })
            })
            .await
    }

    async fn settle_notice(
        self: &Arc<Self>,
        root_session_id: &str,
        id: AgentId,
        revision: u64,
        outcome: NoticeOutcome,
        parent: &WeakAgent,
    ) {
        match outcome {
            NoticeOutcome::Read => {
                self.acknowledge_completion(root_session_id, id, revision)
                    .await;
                self.release_route(root_session_id, id, revision);
                if self.store_for(root_session_id).is_some()
                    && let Err(error) = self.persist_durably(root_session_id).await
                {
                    nanocode_trace::warn!(%error, %id, revision, "subagent completion acknowledgement was not journaled");
                    self.restore_completion(root_session_id, id, revision).await;
                    self.retry_completion(root_session_id, id, revision);
                }
            }
            NoticeOutcome::Unread => {
                self.next_completion_attempt(root_session_id, id, revision)
                    .await;
                self.release_route(root_session_id, id, revision);
                self.retry_completion(root_session_id, id, revision);
            }
            NoticeOutcome::Undelivered => {
                self.release_route(root_session_id, id, revision);
                self.schedule_parent_continuation(root_session_id, id, revision);
            }
            NoticeOutcome::Pending => {
                self.release_route(root_session_id, id, revision);
                self.retry_completion(root_session_id, id, revision);
            }
            NoticeOutcome::Cancelled => {
                let parked = self
                    .park_completion(root_session_id, id, revision, true)
                    .await;
                self.release_route(root_session_id, id, revision);
                if !parked {
                    return;
                }
                if let Some(parent) = parent.upgrade() {
                    self.watch_root(root_session_id, &parent);
                }
                if self.store_for(root_session_id).is_some()
                    && let Err(error) = self.persist_durably(root_session_id).await
                {
                    nanocode_trace::warn!(%error, %id, revision, "parked subagent completion was not journaled");
                }
            }
            NoticeOutcome::Stopped => self.release_route(root_session_id, id, revision),
        }
    }

    async fn next_completion_attempt(&self, root_session_id: &str, id: AgentId, revision: u64) {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                if let Some(scope) = state.scopes.get_mut(&root)
                    && scope
                        .sessions
                        .get(&id)
                        .is_some_and(|session| session.completion.awaits(revision))
                    && let Some(session) = scope.sessions.get_mut(&id)
                {
                    session.completion.next_attempt();
                }
            })
            .await;
    }

    async fn park_completion(
        &self,
        root_session_id: &str,
        id: AgentId,
        revision: u64,
        held: bool,
    ) -> bool {
        let root = root_session_id.to_owned();
        let parked = self
            .state
            .call(move |state| {
                let Some(scope) = state.scopes.get_mut(&root) else {
                    return false;
                };
                let lineage = held || scope.sessions.any_parked();
                let pending = scope
                    .sessions
                    .get(&id)
                    .is_some_and(|session| session.completion.awaits(revision));
                if lineage
                    && pending
                    && let Some(session) = scope.sessions.get_mut(&id)
                {
                    session.completion.park();
                    true
                } else {
                    false
                }
            })
            .await;
        if parked {
            self.completion_retries.update(|retries| {
                retries.remove(&(root_session_id.to_owned(), id));
            });
            self.changed();
        }
        parked
    }

    fn claim_root_watch(&self, root_session_id: &str) -> bool {
        self.root_watches
            .try_update(|watches| {
                if watches.contains(root_session_id) {
                    return None;
                }
                watches.insert(root_session_id.to_owned());
                Some(())
            })
            .is_some()
    }

    fn watch_root(self: &Arc<Self>, root_session_id: &str, parent: &Agent) {
        if !self.claim_root_watch(root_session_id) {
            return;
        }
        let root = root_session_id.to_owned();
        let mut events = parent.subscribe();
        let parent = parent.downgrade();
        let registry = Arc::downgrade(self);
        drop(platform::spawn(async move {
            let mut requests = HashMap::<String, String>::new();
            while let Some(event) = events.recv().await {
                let accepted = event.kind == AgentEventKind::InputAccepted;
                let started = event.kind == AgentEventKind::RunStarted;
                if !accepted
                    && !started
                    && !matches!(
                        event.kind,
                        AgentEventKind::RunCompleted | AgentEventKind::RunFailed
                    )
                {
                    continue;
                }
                let Ok(run) = event.decode_payload::<RootRunEvent>() else {
                    continue;
                };
                let Some(registry) = registry.upgrade() else {
                    return;
                };
                if started {
                    registry.running_roots.update(|running| {
                        running.insert(root.clone());
                    });
                } else if accepted {
                    if run.kind.as_deref() == Some("prompt")
                        && let (Some(turn), Some(request)) = (&run.turn_id, &run.request_id)
                    {
                        requests.insert(turn.clone(), request.clone());
                    }
                    if run.starts_user_turn() {
                        registry.unpark_completions(&root).await;
                    }
                } else if let Some(turn) = run.turn_id {
                    registry.running_roots.update(|running| {
                        running.remove(&root);
                    });
                    let request = requests.remove(&turn);
                    let cancelled = run.status == Some(RunStatus::Cancelled)
                        && parent.upgrade().is_some_and(|parent| !parent.is_stopped());
                    registry
                        .root_turn_ended(&root, &turn, request.as_deref(), cancelled)
                        .await;
                }
                if registry.needs_root_watch(&root).await {
                    continue;
                }
                registry.root_watches.update(|watches| {
                    watches.remove(&root);
                });
                if !registry.needs_root_watch(&root).await || !registry.claim_root_watch(&root) {
                    registry.running_roots.update(|running| {
                        running.remove(&root);
                    });
                    return;
                }
            }
            if let Some(registry) = registry.upgrade() {
                registry.root_watches.update(|watches| {
                    watches.remove(&root);
                });
                registry.running_roots.update(|running| {
                    running.remove(&root);
                });
            }
        }));
    }

    async fn needs_root_watch(&self, root_session_id: &str) -> bool {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                state.scopes.get_mut(&root).is_some_and(|scope| {
                    scope.sessions.holds_root_watch() || !scope.cold_direct.is_empty()
                })
            })
            .await
    }

    pub(super) async fn respawned(
        &self,
        session_id: &str,
        call_id: &str,
    ) -> std::io::Result<Option<AgentDescriptor>> {
        self.await_restored(session_id).await?;
        let spawned = durable::Spawned {
            session: session_id.to_owned(),
            call: call_id.to_owned(),
        };
        let child = self
            .state
            .call(move |state| {
                let root = state.root_session_id(&spawned.session).to_owned();
                let id = state.scopes.get(&root)?.sessions.spawned_by(&spawned)?;
                Some((root, id))
            })
            .await;
        let Some((root, id)) = child else {
            return Ok(None);
        };
        let _warm = self.warm(&root, vec![id]).await?;
        Ok(self
            .state
            .call(move |state| {
                let child = state.scopes.get(&root)?.sessions.get(&id)?;
                Some(child.descriptor.clone())
            })
            .await)
    }

    pub(super) async fn spawned_in_turn(self: &Arc<Self>, session_id: &str, id: AgentId) {
        let session = session_id.to_owned();
        let root = self
            .state
            .call(move |state| {
                let root = state.root_session_id(&session).to_owned();
                if root != session {
                    return None;
                }
                let spawned = state
                    .scopes
                    .get_mut(&root)
                    .and_then(|scope| scope.sessions.get_mut(&id))?;
                spawned.in_spawning_turn = true;
                Some(root)
            })
            .await;
        let Some(root) = root else {
            return;
        };
        self.running_roots.update(|running| {
            running.insert(root.clone());
        });
        let resolver = Option::clone(&self.parent_resolver.get());
        if let Some(parent) = resolver.and_then(|resolver| resolver(&root)) {
            self.watch_root(&root, &parent);
        }
    }

    async fn root_turn_ended(
        &self,
        root_session_id: &str,
        turn_id: &str,
        request_id: Option<&str>,
        cancelled: bool,
    ) {
        let _warm = if cancelled {
            let root = root_session_id.to_owned();
            let turn = turn_id.to_owned();
            let request = request_id.map(str::to_owned);
            let spawned = self
                .state
                .call(move |state| {
                    let contexts = std::iter::once(turn.as_str())
                        .chain(request.as_deref())
                        .collect::<Vec<_>>();
                    state
                        .scopes
                        .get(&root)
                        .map(|scope| scope.cold_spawned_in(&contexts))
                        .unwrap_or_default()
                })
                .await;
            match self.warm(root_session_id, spawned).await {
                Ok(warm) => warm,
                Err(error) => {
                    nanocode_trace::warn!(%error, root_session_id, "queued subagents of a cancelled turn could not be read back");
                    None
                }
            }
        } else {
            None
        };
        let root = root_session_id.to_owned();
        let turn_id = turn_id.to_owned();
        let request_id = request_id.map(str::to_owned);
        let marked = self
            .state
            .call(move |state| {
                let turn_id = turn_id.as_str();
                let request_id = request_id.as_deref();
                let Some(scope) = state.scopes.get_mut(&root) else {
                    return false;
                };
                let contexts = std::iter::once(turn_id)
                    .chain(request_id)
                    .collect::<Vec<_>>();
                let spawned = scope.sessions.spawned_in(&contexts);
                let mut marked = false;
                for id in spawned {
                    let Some(session) = scope.sessions.get_mut(&id) else {
                        continue;
                    };
                    session.in_spawning_turn = false;
                    if cancelled
                        && session.status.is_active()
                        && session.cancelled_revision.is_none()
                    {
                        session.cancelled_revision = session
                            .turn_revision()
                            .or_else(|| session.next_instruction_revision.checked_add(1));
                        marked = true;
                    }
                }
                marked
            })
            .await;
        if marked
            && self.store_for(root_session_id).is_some()
            && let Err(error) = self.persist_durably(root_session_id).await
        {
            nanocode_trace::warn!(%error, root_session_id, "cancelled subagent lineage was not journaled");
        }
    }

    async fn unpark_completions(&self, root_session_id: &str) {
        let root = root_session_id.to_owned();
        let (unparked, released) = self
            .state
            .call(move |state| {
                let Some(scope) = state.scopes.get_mut(&root) else {
                    return (Vec::new(), false);
                };
                let mut released = false;
                if !crate::sim::mutated(crate::sim::Mutation::CancelHoldKept) {
                    for id in scope.sessions.active_direct_ids() {
                        let marked = scope
                            .sessions
                            .get(&id)
                            .is_some_and(|session| session.cancelled_revision.is_some());
                        if marked && let Some(session) = scope.sessions.get_mut(&id) {
                            session.cancelled_revision = None;
                            released = true;
                        }
                    }
                }
                let ids = scope.sessions.parked_ids();
                let unparked = ids
                    .into_iter()
                    .filter_map(|id| {
                        let revision = scope.sessions.get_mut(&id)?.completion.unpark()?;
                        Some((id, revision))
                    })
                    .collect::<Vec<_>>();
                (unparked, released)
            })
            .await;
        if released
            && self.store_for(root_session_id).is_some()
            && let Err(error) = self.persist_durably(root_session_id).await
        {
            nanocode_trace::warn!(%error, root_session_id, "released subagent lineage was not journaled");
        }
        if unparked.is_empty() {
            return;
        }
        self.changed();
        for (id, revision) in unparked {
            self.schedule_parent_continuation(root_session_id, id, revision);
        }
    }

    async fn restore_completion(&self, root_session_id: &str, id: AgentId, revision: u64) {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                if let Some(session) = state
                    .scopes
                    .get_mut(&root)
                    .and_then(|scope| scope.sessions.get_mut(&id))
                    && session.completion == Completion::None
                    && session.settled_revision == Some(revision)
                    && session.status.wakes_parent()
                {
                    session.completion = Completion::Pending {
                        revision,
                        attempt: 0,
                    };
                }
            })
            .await;
        self.changed();
    }

    async fn observe_completions(
        self: &Arc<Self>,
        root_session_id: &str,
        ids: &[AgentId],
        returned: &[(AgentId, u64)],
        call_id: &str,
        receipt: Option<Arc<ResultReceipt>>,
    ) -> Option<Arc<dyn ToolReceipt>> {
        delivery::observe_completions(self, root_session_id, ids, returned, call_id, receipt).await
    }

    pub(crate) async fn observe_listed(
        self: &Arc<Self>,
        session_id: &str,
        listed: &[AgentDirectoryEntry],
        call_id: &str,
    ) -> Option<Arc<dyn ToolReceipt>> {
        let session = session_id.to_owned();
        let root = self
            .state
            .call(move |state| state.root_session_id(&session).to_owned())
            .await;
        if root != session_id {
            return None;
        }
        let ids = listed
            .iter()
            .map(|entry| entry.agent_id)
            .collect::<Vec<_>>();
        self.observe_completions(&root, &ids, &[], call_id, None)
            .await
    }

    async fn acknowledge_observed(&self, root_session_id: &str, ids: &[AgentId]) {
        let root = root_session_id.to_owned();
        let wanted = ids.to_vec();
        let observed = self
            .state
            .call(move |state| {
                let Some(scope) = state.scopes.get_mut(&root) else {
                    return Vec::new();
                };
                wanted
                    .into_iter()
                    .filter(|id| {
                        scope.sessions.get_mut(id).is_some_and(|session| {
                            let observed = session.status.wakes_parent()
                                && session.completion.revision().is_some();
                            if observed {
                                session.clear_completion();
                            }
                            observed
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .await;
        if observed.is_empty() {
            return;
        }
        self.completion_retries.update(|retries| {
            for id in &observed {
                retries.remove(&(root_session_id.to_owned(), *id));
            }
        });
        self.changed();
    }

    pub async fn directory(
        &self,
        session_id: &str,
        include_completed: bool,
        include_self: bool,
    ) -> std::io::Result<Vec<AgentDirectoryEntry>> {
        self.await_restored(session_id).await?;
        if include_completed {
            return self.listed_cold(session_id, include_self, None).await;
        }
        self.listed(session_id, include_completed, include_self, None)
            .await
    }

    pub(super) async fn directory_page(
        &self,
        session_id: &str,
        include_completed: bool,
        include_self: bool,
        only: Option<Vec<AgentId>>,
        after: Option<AgentId>,
        limit: Option<std::num::NonZeroUsize>,
    ) -> std::io::Result<(Vec<AgentDirectoryEntry>, Option<AgentId>)> {
        self.await_restored(session_id).await?;
        let only = only.map(|mut ids| {
            ids.sort_unstable();
            ids.dedup();
            if let Some(after) = after {
                ids.retain(|&id| id > after);
            }
            ids
        });
        let mut agents = if include_completed {
            let session = session_id.to_owned();
            let ids = self
                .state
                .call(move |state| state.listed(&session, include_self, only, after, limit))
                .await;
            self.listed_cold(session_id, include_self, Some(ids))
                .await?
        } else {
            self.listed(session_id, include_completed, include_self, only)
                .await?
        };
        if let Some(after) = after {
            agents.retain(|agent| agent.agent_id > after);
        }
        let next = limit
            .filter(|limit| agents.len() > limit.get())
            .map(|limit| {
                agents.truncate(limit.get());
                agents[limit.get() - 1].agent_id
            });
        Ok((agents, next))
    }

    pub(super) async fn directory_of(
        &self,
        root_session_id: &str,
        ids: &[AgentId],
    ) -> std::io::Result<Vec<AgentDirectoryEntry>> {
        self.await_restored(root_session_id).await?;
        self.listed_cold(root_session_id, false, Some(ids.to_vec()))
            .await
    }

    async fn listed_cold(
        &self,
        session_id: &str,
        include_self: bool,
        only: Option<Vec<AgentId>>,
    ) -> std::io::Result<Vec<AgentDirectoryEntry>> {
        loop {
            let session = session_id.to_owned();
            let wanted = only.clone();
            let (listed, root) = self
                .state
                .call(move |state| {
                    let unlisted = state.cold_unlisted(&session, wanted.as_deref());
                    let root = state.root_session_id(&session).to_owned();
                    if !unlisted.is_empty() {
                        return (Err(unlisted), root);
                    }
                    (
                        Ok(state.directory(&session, true, include_self, wanted, true)),
                        root,
                    )
                })
                .await;
            match listed {
                Ok(entries) => {
                    return self
                        .board_listed(&root, self.resuming(&root, entries))
                        .await;
                }
                Err(unlisted) => self.list_cold(&root, unlisted).await?,
            }
        }
    }

    async fn list_cold(
        &self,
        root_session_id: &str,
        unlisted: Vec<(u64, Arc<str>)>,
    ) -> std::io::Result<()> {
        let store = self.store_for(root_session_id).ok_or_else(|| {
            std::io::Error::other(format!(
                "subagent scope {root_session_id} holds cold agents without a journal store"
            ))
        })?;
        let listings = durable::list_cold(store.as_ref(), root_session_id, unlisted).await?;
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                let Some(scope) = state.scopes.get_mut(&root) else {
                    return;
                };
                for (leaf, key, listing) in listings {
                    if let Some(cold) = scope.cold.get_mut(&leaf)
                        && cold.key == key
                    {
                        cold.listing = Some(listing);
                    }
                }
            })
            .await;
        Ok(())
    }

    pub(super) async fn listed(
        &self,
        session_id: &str,
        include_completed: bool,
        include_self: bool,
        only: Option<Vec<AgentId>>,
    ) -> std::io::Result<Vec<AgentDirectoryEntry>> {
        loop {
            let session = session_id.to_owned();
            let wanted = only.clone();
            let (listed, root) = self
                .state
                .call(move |state| {
                    let root = state.root_session_id(&session).to_owned();
                    let Some(scope) = state.scopes.get(&root) else {
                        return (Ok(Vec::new()), root);
                    };
                    let unlisted = |leaf: &u64| {
                        scope
                            .cold
                            .get(leaf)
                            .filter(|cold| cold.listing.is_none())
                            .map(|cold| (*leaf, Arc::clone(&cold.key)))
                    };
                    let unlisted = match wanted.as_deref() {
                        Some(ids) => ids
                            .iter()
                            .map(|id| durable::leaf_of(*id))
                            .collect::<BTreeSet<_>>()
                            .into_iter()
                            .filter(|leaf| scope.cold_pending.contains_key(leaf))
                            .filter_map(|leaf| unlisted(&leaf))
                            .collect::<Vec<_>>(),
                        None => scope.cold_pending.keys().filter_map(unlisted).collect(),
                    };
                    if !unlisted.is_empty() {
                        return (Err(unlisted), root);
                    }
                    let cold = !scope.cold_pending.is_empty();
                    (
                        Ok(state.directory(
                            &session,
                            include_completed,
                            include_self,
                            wanted,
                            cold,
                        )),
                        root,
                    )
                })
                .await;
            match listed {
                Ok(entries) => {
                    return self
                        .board_listed(&root, self.resuming(&root, entries))
                        .await;
                }
                Err(unlisted) => self.list_cold(&root, unlisted).await?,
            }
        }
    }

    fn resuming(
        &self,
        root_session_id: &str,
        mut entries: Vec<AgentDirectoryEntry>,
    ) -> Vec<AgentDirectoryEntry> {
        if let Some(resuming) = self
            .pending_resume
            .read(|pending| pending.get(root_session_id).cloned())
        {
            for entry in &mut entries {
                entry.resuming = matches!(entry.status, AgentStatus::Interrupted)
                    && resuming.contains(&entry.agent_id);
            }
        }
        entries
    }

    pub(crate) fn register_handle(self: &Arc<Self>, handle: AgentHandle) {
        self.adopt_journal(&handle);
        self.session_handles.update(|handles| {
            handles.insert(handle.session_id().to_owned(), handle.clone());
        });
    }

    async fn rehydrate(
        self: &Arc<Self>,
        session_id: &str,
        to: AgentId,
        purpose: MessagePurpose,
    ) -> std::io::Result<Claimed> {
        restore::rehydrate(self, session_id, to, purpose).await
    }

    fn missing_runtimes(
        scope: &AgentScope,
        root: &str,
        to: AgentId,
    ) -> std::io::Result<Vec<MissingRuntime>> {
        let mut id = to;
        let mut missing = Vec::new();
        loop {
            let session = scope
                .sessions
                .get(&id)
                .ok_or_else(|| std::io::Error::other(format!("unknown agent_id {id}")))?;
            if matches!(
                session.status,
                AgentStatus::Pending | AgentStatus::Closing | AgentStatus::Closed
            ) || session.harness().is_some()
            {
                break;
            }
            let snapshot = match &session.stored_runtime {
                StoredRuntime::Checkpoint(snapshot) => Some(SessionCheckpoint::clone(snapshot)),
                StoredRuntime::Journaled => None,
                StoredRuntime::None | StoredRuntime::Unstarted(_) => break,
            };
            let parent_session = session
                .descriptor
                .parent
                .and_then(|parent| scope.sessions.get(&parent))
                .map_or_else(
                    || root.to_owned(),
                    |parent| parent.descriptor.session_id.clone(),
                );
            missing.push((
                id,
                session.descriptor.parent,
                parent_session,
                snapshot,
                session.host_context.clone(),
                session.output_schema.clone(),
                session.descriptor.task.clone(),
                session.descriptor.budget_usd,
                session.conversation,
            ));
            match session.descriptor.parent {
                Some(parent) => id = parent,
                None => break,
            }
        }
        Ok(missing)
    }

    async fn restore_missing(
        self: &Arc<Self>,
        root: &str,
        missing: &mut Vec<MissingRuntime>,
    ) -> std::io::Result<()> {
        restore::restore_missing(self, root, missing).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn send_message(
        self: &Arc<Self>,
        session_id: &str,
        call_id: Option<&str>,
        to: AgentId,
        priority: MessagePriority,
        purpose: MessagePurpose,
        in_reply_to: Option<MessageId>,
        body: String,
    ) -> std::io::Result<MessageReceipt> {
        self.await_restored(session_id).await?;
        self.deliver_message(
            session_id,
            call_id,
            to,
            priority,
            purpose,
            in_reply_to,
            body,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn resend_message(
        self: &Arc<Self>,
        session_id: &str,
        call_id: &str,
        minted: Option<MessageId>,
        to: AgentId,
        priority: MessagePriority,
        purpose: MessagePurpose,
        in_reply_to: Option<MessageId>,
        body: String,
    ) -> std::io::Result<MessageReceipt> {
        delivery::deliver_message(
            self,
            session_id,
            Some(call_id),
            to,
            priority,
            purpose,
            in_reply_to,
            body,
            false,
            minted,
        )
        .await
    }

    async fn send_message_restored(
        self: &Arc<Self>,
        session_id: &str,
        to: AgentId,
        priority: MessagePriority,
        purpose: MessagePurpose,
        in_reply_to: Option<MessageId>,
        body: String,
    ) -> std::io::Result<MessageReceipt> {
        self.deliver_message(
            session_id,
            None,
            to,
            priority,
            purpose,
            in_reply_to,
            body,
            false,
        )
        .await
    }

    pub async fn resent(
        self: &Arc<Self>,
        session_id: &str,
        call_id: &str,
    ) -> std::io::Result<Option<MessageReceipt>> {
        self.await_restored(session_id).await?;
        let _warm = self.warm_all(session_id).await?;
        self.sent(session_id, call_id, None).await
    }

    pub(super) async fn resent_to(
        &self,
        session_id: &str,
        call_id: &str,
        to: AgentId,
    ) -> std::io::Result<Option<MessageReceipt>> {
        self.await_restored(session_id).await?;
        let _warm = self.warm(&self.root_of(session_id), vec![to]).await?;
        self.sent(session_id, call_id, Some(to)).await
    }

    async fn sent(
        &self,
        session_id: &str,
        call_id: &str,
        to: Option<AgentId>,
    ) -> std::io::Result<Option<MessageReceipt>> {
        let session = session_id.to_owned();
        let call = call_id.to_owned();
        Ok(self
            .state
            .call(move |state| {
                let root = state.root_session_id(&session).to_owned();
                let scope = state.scopes.get(&root)?;
                let held = |sent: &&durable::Sent| sent.session == session && sent.call == call;
                let sent = match to {
                    Some(to) => scope.sessions.get(&to)?.sent.iter().find(held).cloned(),
                    None => scope
                        .sessions
                        .values()
                        .find_map(|child| child.sent.iter().find(held).cloned()),
                }?;
                let message = scope.messages.message(sent.message)?;
                Some(MessageReceipt {
                    message_id: message.id,
                    thread_id: message.thread_id,
                    from: message.from,
                    to_agent_id: message.to,
                    disposition: sent.disposition.unwrap_or(MessageDisposition::Queued),
                })
            })
            .await)
    }

    #[allow(clippy::too_many_arguments)]
    async fn deliver_message(
        self: &Arc<Self>,
        session_id: &str,
        call_id: Option<&str>,
        to: AgentId,
        priority: MessagePriority,
        purpose: MessagePurpose,
        in_reply_to: Option<MessageId>,
        body: String,
        user: bool,
    ) -> std::io::Result<MessageReceipt> {
        delivery::deliver_message(
            self,
            session_id,
            call_id,
            to,
            priority,
            purpose,
            in_reply_to,
            body,
            user,
            None,
        )
        .await
    }

    async fn settle_delivery(
        &self,
        prepared: PreparedMessage,
        delivery: super::harness::EnqueuedDelivery,
    ) -> std::io::Result<MessageReceipt> {
        if self.store_for(&prepared.root_session_id).is_some()
            && let Err(error) = self.persist_durably(&prepared.root_session_id).await
        {
            self.rollback_message(&prepared.root_session_id, prepared.message.id)
                .await;
            return Err(error);
        }
        let disposition = match delivery.release().await {
            Ok(disposition) => disposition,
            Err(error) => {
                self.rollback_message(&prepared.root_session_id, prepared.message.id)
                    .await;
                if self.store_for(&prepared.root_session_id).is_some()
                    && let Err(persist) = self.persist_durably(&prepared.root_session_id).await
                {
                    return Err(std::io::Error::new(
                        persist.kind(),
                        format!("{error}; the refused message stays journaled: {persist}"),
                    ));
                }
                return Err(error);
            }
        };
        if self.store_for(&prepared.root_session_id).is_some() {
            self.persist_durably(&prepared.root_session_id).await?;
        }
        Ok(MessageReceipt {
            message_id: prepared.message.id,
            thread_id: prepared.message.thread_id,
            from: prepared.message.from,
            to_agent_id: prepared.message.to,
            disposition,
        })
    }

    async fn rollback_message(&self, root_session_id: &str, id: MessageId) {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| state.rollback_message(&root, id))
            .await;
    }

    async fn start_restored_work(self: &Arc<Self>, root_session_id: &str, work: RestoredWork) {
        self.redeliver_messages(root_session_id, work.messages)
            .await;
        for id in work.unstarted {
            self.enqueue_unstarted(root_session_id, id);
        }
    }

    fn take_deferred_work(&self, root_session_id: &str) -> Option<RestoredWork> {
        let mut work = None;
        self.deferred_work.update(|deferred| {
            work = deferred.remove(root_session_id);
        });
        work
    }

    async fn pending_messages(&self, root_session_id: &str) -> Vec<AgentMessage> {
        let root = root_session_id.to_owned();
        self.state
            .call(move |state| {
                state
                    .scopes
                    .get(&root)
                    .map(|scope| scope.messages.pending_messages())
                    .unwrap_or_default()
            })
            .await
    }

    async fn redeliver_messages(
        self: &Arc<Self>,
        root_session_id: &str,
        messages: Vec<AgentMessage>,
    ) {
        if messages.is_empty() {
            return;
        }
        for message in messages {
            let id = message.id;
            if let Err(error) = self.redeliver_message(root_session_id, message).await {
                self.message_failed(
                    root_session_id,
                    id,
                    format!("message {id} could not be delivered after a runtime restart: {error}"),
                )
                .await;
            }
        }
        if self.store_for(root_session_id).is_some()
            && let Err(error) = self.persist_durably(root_session_id).await
        {
            if is_fenced(&error) {
                nanocode_trace::debug!(%error, root_session_id, "redelivered subagent messages are not journaled: another process owns the journal");
            } else {
                nanocode_trace::warn!(%error, root_session_id, "redelivered subagent messages are not journaled yet");
            }
        }
    }

    async fn redeliver_message(
        self: &Arc<Self>,
        root_session_id: &str,
        message: AgentMessage,
    ) -> std::io::Result<MessageDisposition> {
        let _target = self
            .rehydrate(root_session_id, message.to, MessagePurpose::Coordinate)
            .await?;
        let root = root_session_id.to_owned();
        let to = message.to;
        let harness = self
            .when_messages_flow(root_session_id, move |state| {
                state.harness_in_scope(&root, to)
            })
            .await??;
        harness.redeliver(message).await
    }

    pub(super) async fn message_admitted(
        &self,
        root_session_id: &str,
        id: MessageId,
        disposition: MessageDisposition,
    ) {
        let root = root_session_id.to_owned();
        let thread = self
            .state
            .call(move |state| {
                let thread = state.thread_for_message(&root, id);
                state.mark_message_admitted(&root, id, disposition);
                thread
            })
            .await;
        let Some(thread) = thread else {
            return;
        };
        self.send(
            root_session_id,
            AgentUpdate::Message(AgentMessageUpdate {
                message_id: id,
                thread,
                delivery: MessageDeliveryState::Admitted { disposition },
            }),
        );
        self.changed();
    }

    pub(super) async fn message_rejected(&self, root_session_id: &str, id: MessageId, to: &str) {
        self.rollback_message(root_session_id, id).await;
        self.facts_dropped(root_session_id, id, to).await;
    }

    pub(super) async fn facts_dropped(&self, root_session_id: &str, id: MessageId, to: &str) {
        if self.keeps_only_facts(root_session_id)
            && self.facts_is_remote(to)
            && !crate::sim::mutated(crate::sim::Mutation::FactsDropUnlogged)
            && let Some(host) = self
                .claims
                .read(|claims| claims.hosts.get(root_session_id).cloned())
            && let Err(error) =
                crate::facts::record_dropped(&*host.logs, to, id.value()).await
        {
            nanocode_trace::warn!(%error, root_session_id, %id, "could not record a dropped subagent message");
        }
    }

    pub(super) async fn message_delivered(
        &self,
        root_session_id: &str,
        id: MessageId,
        disposition: MessageDisposition,
    ) {
        self.publish_message_state(
            root_session_id,
            id,
            MessageDeliveryState::Delivered { disposition },
        )
        .await;
    }

    pub(super) async fn begin_message_delivery(
        &self,
        root_session_id: &str,
        id: MessageId,
    ) -> Option<DelegationChange> {
        let root = root_session_id.to_owned();
        let (change, descriptor) = self
            .state
            .call(move |state| state.begin_delegation(&root, id))
            .await?;
        self.send(root_session_id, AgentUpdate::Added(descriptor));
        self.changed();
        Some(change)
    }

    pub(super) async fn rollback_message_delivery(
        &self,
        root_session_id: &str,
        change: DelegationChange,
    ) {
        let root = root_session_id.to_owned();
        let descriptor = self
            .state
            .call(move |state| state.rollback_delegation(&root, change))
            .await;
        if let Some(descriptor) = descriptor {
            self.send(root_session_id, AgentUpdate::Added(descriptor));
            self.changed();
        }
    }

    pub(super) async fn message_failed(&self, root_session_id: &str, id: MessageId, error: String) {
        self.publish_message_state(root_session_id, id, MessageDeliveryState::Failed { error })
            .await;
    }

    async fn publish_message_state(
        &self,
        root_session_id: &str,
        message_id: MessageId,
        delivery: MessageDeliveryState,
    ) {
        delivery::publish_message_state(self, root_session_id, message_id, delivery).await
    }

    pub async fn wait(
        self: &Arc<Self>,
        session_id: &str,
        call_id: &str,
        ids: &[AgentId],
        duration: Duration,
    ) -> std::io::Result<AgentWait> {
        self.wait_in_turn(session_id, WaitCall::direct(call_id), ids, duration)
            .await
    }

    pub(super) async fn wait_in_turn(
        self: &Arc<Self>,
        session_id: &str,
        call: WaitCall<'_>,
        ids: &[AgentId],
        duration: Duration,
    ) -> std::io::Result<AgentWait> {
        self.wait_inner(session_id, call, &distinct(ids), duration)
            .instrument(nanocode_trace::info_span!(
                "subagent.wait",
                session.id = session_id,
                agent.count = ids.len()
            ))
            .await
    }

    fn report_notice(&self, key: (String, AgentId), mark: u64) {
        self.wait_reported.update(|reported| {
            if reported.get(&key).is_none_or(|entry| entry.mark() != mark) {
                reported.insert(key.clone(), WaitReport::Notice(mark));
            }
        });
    }

    fn watch_wait_carrier(&self, root: &str, call: WaitCall<'_>) -> Option<WaitCarrier> {
        if call.turn_id.is_none()
            && !call.deferred
            && !self.running_roots.read(|running| running.contains(root))
        {
            return None;
        }
        let resolver = Option::clone(&self.parent_resolver.get())?;
        let parent = resolver(root)?;
        let events = parent.subscribe();
        let unread = Arc::new(Signal::new());
        let observation = Arc::clone(&unread);
        let receipt = Arc::new(ResultReceipt::new(call, Some(Arc::clone(&unread))));
        let readers: Readers = Arc::new(Atom::new(vec![Arc::clone(&receipt.reader)]));
        drop(platform::spawn(async move {
            nanocode_sync::select! {
                outcome = NoticeOutcome::of_tool_output(events, &readers, Carriage::Carrier) => {
                    if !matches!(outcome, NoticeOutcome::Read) {
                        observation.fire();
                    }
                },
                () = observation.wait() => {}
            }
        }));
        Some(WaitCarrier { unread, receipt })
    }

    async fn wait_inner(
        self: &Arc<Self>,
        session_id: &str,
        call: WaitCall<'_>,
        ids: &[AgentId],
        duration: Duration,
    ) -> std::io::Result<AgentWait> {
        self.await_restored(session_id).await?;
        if ids.is_empty() {
            return Err(std::io::Error::other("agent_ids must not be empty"));
        }
        let _warm = self.warm(&self.root_of(session_id), ids.to_vec()).await?;
        let session = session_id.to_owned();
        let wanted = ids.to_vec();
        let mut changes = self
            .state
            .call(move |state| {
                let root = state.root_session_id(&session).to_owned();
                state
                    .scopes
                    .get_mut(&root)
                    .map(|scope| {
                        wanted
                            .iter()
                            .filter_map(|id| scope.sessions.subscribe(id))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
            })
            .await;
        if let Some(coordination) = Option::clone(&self.coordination.get()) {
            changes.push(coordination.changes());
        }

        let deadline = nanocode_platform::now().checked_add(duration);
        let mut expired = false;
        loop {
            let session = session_id.to_owned();
            let wanted = ids.to_vec();
            let (mut snapshot, root, unread) = self
                .state
                .call(move |state| -> std::io::Result<_> {
                    let root = state.root_session_id(&session).to_owned();
                    let snapshot = state.wait_snapshot(&session, &wanted)?;
                    let unread = state
                        .scopes
                        .get(&root)
                        .filter(|_| root == session)
                        .map_or_else(HashSet::new, |scope| {
                            wanted
                                .iter()
                                .copied()
                                .filter(|id| {
                                    scope.sessions.get(id).is_some_and(|child| {
                                        child.completion.revision().is_some()
                                            && child.status.wakes_parent()
                                    })
                                })
                                .collect::<HashSet<_>>()
                        });
                    Ok((snapshot, root, unread))
                })
                .await?;
            let mut projected = Vec::new();
            if let Some(board) = self.board_agents(&root).await? {
                for (summary, _) in &mut snapshot {
                    if board_status(&board, summary.agent_id, &mut summary.status) {
                        projected.push(summary.agent_id);
                    }
                }
            }

            let resuming = self
                .pending_resume
                .read(|pending| pending.get(&root).cloned())
                .unwrap_or_default();
            let terminal = snapshot
                .iter()
                .filter(|(summary, _)| {
                    summary.status.is_wait_terminal()
                        && !(matches!(summary.status, AgentStatus::Interrupted)
                            && resuming.contains(&summary.agent_id))
                })
                .map(|(summary, revision)| {
                    (summary.agent_id, wait_mark(&summary.status, *revision))
                })
                .collect::<Vec<_>>();
            let all_terminal = terminal.len() == snapshot.len();
            let returned = snapshot
                .iter()
                .filter(|(summary, _)| !projected.contains(&summary.agent_id))
                .map(|(summary, revision)| (summary.agent_id, *revision))
                .collect::<Vec<_>>();
            let summaries = snapshot.into_iter().map(|(summary, _)| summary).collect();

            let already_reported =
                |reported: &AgentMap<WaitReport>, id, mark, releases: &mut Vec<_>| {
                    reported
                        .get(&(session_id.to_owned(), id))
                        .is_some_and(|entry| entry.reported(mark, unread.contains(&id), releases))
                };
            let mut releases = Vec::new();
            let all_reported = self.wait_reported.read(|reported| {
                terminal
                    .iter()
                    .all(|&(id, mark)| already_reported(reported, id, mark, &mut releases))
            });
            let (fresh, delivered, carrier) = if all_reported {
                (false, terminal.iter().map(|&(id, _)| id).collect(), None)
            } else {
                let carrier = (!unread.is_empty())
                    .then(|| self.watch_wait_carrier(&root, call))
                    .flatten();
                let (fresh, delivered, observed) = self.wait_reported.update(|reported| {
                    let mut observed = Vec::new();
                    let mut fresh = false;
                    let mut delivered = HashSet::new();
                    for &(id, mark) in &terminal {
                        if already_reported(reported, id, mark, &mut observed) {
                            delivered.insert(id);
                        } else {
                            reported.insert(
                                (session_id.to_owned(), id),
                                WaitReport::Wait(
                                    mark,
                                    carrier.as_ref().map(|carrier| Arc::clone(&carrier.unread)),
                                ),
                            );
                            fresh = true;
                        }
                    }
                    (fresh, delivered, observed)
                });
                releases = observed;
                (fresh, delivered, carrier)
            };
            if fresh {
                self.forget_idle_wait(session_id);
                self.record_waited(session_id, call.call_id, &terminal, &delivered)
                    .await;
                let receipt = if root == session_id {
                    let ids = terminal
                        .iter()
                        .filter_map(|(id, _)| (!delivered.contains(id)).then_some(*id))
                        .collect::<Vec<_>>();
                    self.observe_completions(
                        &root,
                        &ids,
                        &returned,
                        call.call_id,
                        carrier.map(|carrier| carrier.receipt),
                    )
                    .await
                } else {
                    None
                };
                return Ok((summaries, delivered, false, receipt));
            }
            if all_terminal {
                let mut key = ids.to_vec();
                key.sort_unstable();
                key.dedup();
                let exhausted = self.idle_waits.update(|idle| {
                    let entry = idle
                        .entry(session_id.to_owned())
                        .or_insert_with(|| (key.clone(), 0));
                    if entry.0 != key {
                        *entry = (key.clone(), 0);
                    }
                    entry.1 += 1;
                    (entry.1 > IDLE_WAIT_LIMIT)
                        .then(|| entry.0.iter().map(ToString::to_string).collect::<Vec<_>>())
                });
                if let Some(ids) = exhausted {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "agent_ids [{}] are all terminal and every result was already returned by an earlier wait_agent call; nothing is left to wait for. Stop waiting: read each agents[i].status.state from that result, or call list_agents({{include_completed:true}}).",
                            ids.join(", ")
                        ),
                    ));
                }
                return Ok((summaries, delivered, false, None));
            }
            self.forget_idle_wait(session_id);
            if expired {
                return Ok((summaries, delivered, true, None));
            }
            if crate::sim::mutated(crate::sim::Mutation::WaitIgnoresCarrierRelease) {
                releases.clear();
            }
            let changed = async {
                let mut wakes: Vec<RegistryFuture<'_, ()>> = changes
                    .iter_mut()
                    .map(|changes| {
                        Box::pin(async {
                            let _ = changes.changed().await;
                        }) as _
                    })
                    .collect();
                wakes.extend(releases.iter().map(|release| Box::pin(release.wait()) as _));
                if wakes.is_empty() {
                    return std::future::pending().await;
                }
                drop(nanocode_sync::future::select_all(wakes).await);
            };
            expired = match deadline {
                Some(deadline) => {
                    timeout_at(deadline, changed).await.is_err()
                        || nanocode_platform::now() >= deadline
                }
                None => {
                    changed.await;
                    false
                }
            };
        }
    }

    async fn record_waited(
        &self,
        session_id: &str,
        call_id: &str,
        terminal: &[(AgentId, u64)],
        delivered: &HashSet<AgentId>,
    ) {
        let reported = terminal
            .iter()
            .filter(|(id, _)| !delivered.contains(id))
            .copied()
            .collect::<Vec<_>>();
        let session = session_id.to_owned();
        let call = call_id.to_owned();
        let root = self
            .state
            .call(move |state| {
                let root = state.root_session_id(&session).to_owned();
                let Some(scope) = state.scopes.get_mut(&root) else {
                    return root;
                };
                for (id, mark) in reported {
                    let Some(child) = scope.sessions.get_mut(&id) else {
                        continue;
                    };
                    child.waited.retain(|waited| waited.session != session);
                    child.waited.push(durable::Waited {
                        session: session.clone(),
                        call: call.clone(),
                        mark,
                    });
                }
                root
            })
            .await;
        self.changed();
        if self.store_for(&root).is_some()
            && let Err(error) = self.persist_durably(&root).await
        {
            nanocode_trace::warn!(%error, session_id, call_id, "the results this wait delivers are not journaled; a restart waits afresh");
        }
    }

    pub async fn rewait(
        self: &Arc<Self>,
        session_id: &str,
        call_id: &str,
        ids: &[AgentId],
    ) -> std::io::Result<Option<AgentWait>> {
        self.rewait_in_turn(session_id, WaitCall::direct(call_id), ids)
            .await
    }

    pub(super) async fn rewait_in_turn(
        self: &Arc<Self>,
        session_id: &str,
        call: WaitCall<'_>,
        ids: &[AgentId],
    ) -> std::io::Result<Option<AgentWait>> {
        let ids = &distinct(ids);
        self.await_restored(session_id).await?;
        let _warm = self.warm(&self.root_of(session_id), ids.to_vec()).await?;
        let session = session_id.to_owned();
        let call_id = call.call_id.to_owned();
        let wanted = ids.to_vec();
        let (snapshot, root, answered) = self
            .state
            .call(move |state| -> std::io::Result<_> {
                let root = state.root_session_id(&session).to_owned();
                let snapshot = state.wait_snapshot(&session, &wanted)?;
                let answered = state.scopes.get(&root).map_or_else(Vec::new, |scope| {
                    snapshot
                        .iter()
                        .filter(|(summary, revision)| {
                            let mark = wait_mark(&summary.status, *revision);
                            summary.status.is_wait_terminal()
                                && scope.sessions.get(&summary.agent_id).is_some_and(|child| {
                                    child.waited.iter().any(|waited| {
                                        waited.session == session
                                            && waited.call == call_id
                                            && waited.mark == mark
                                    })
                                })
                        })
                        .map(|(summary, _)| summary.agent_id)
                        .collect()
                });
                Ok((snapshot, root, answered))
            })
            .await?;
        if answered.is_empty() {
            return Ok(None);
        }
        let carrier = (root == session_id)
            .then(|| self.watch_wait_carrier(&root, call))
            .flatten();
        let delivered = self.wait_reported.update(|reported| {
            let mut delivered = HashSet::new();
            for (summary, revision) in &snapshot {
                if summary.status.is_wait_terminal() {
                    let mark = wait_mark(&summary.status, *revision);
                    let key = (session_id.to_owned(), summary.agent_id);
                    if answered.contains(&summary.agent_id) {
                        reported.insert(
                            key,
                            WaitReport::Wait(
                                mark,
                                carrier.as_ref().map(|carrier| Arc::clone(&carrier.unread)),
                            ),
                        );
                    } else if reported.get(&key).is_some_and(|entry| entry.mark() == mark) {
                        delivered.insert(summary.agent_id);
                    }
                }
            }
            delivered
        });
        let returned = snapshot
            .iter()
            .map(|(summary, revision)| (summary.agent_id, *revision))
            .collect::<Vec<_>>();
        let summaries = snapshot.into_iter().map(|(summary, _)| summary).collect();
        let receipt = if root == session_id {
            self.observe_completions(
                &root,
                &answered,
                &returned,
                call.call_id,
                carrier.map(|carrier| carrier.receipt),
            )
            .await
        } else {
            None
        };
        Ok(Some((summaries, delivered, false, receipt)))
    }

    fn forget_idle_wait(&self, session_id: &str) {
        if self.idle_waits.read(|idle| idle.contains_key(session_id)) {
            self.idle_waits.update(|idle| {
                idle.remove(session_id);
            });
        }
    }

    pub async fn interrupt(
        &self,
        session_id: &str,
        id: AgentId,
    ) -> std::io::Result<Vec<AgentSummary>> {
        self.await_restored(session_id).await?;
        let warm = self.warm_subtree(session_id, id).await?;
        let session = session_id.to_owned();
        self.in_scope_order(session_id, Footprint::Agent(id), move |registry| {
            Box::pin(async move { registry.interrupt_in_order(session, id, warm).await })
        })
        .await?
    }

    async fn interrupt_in_order(
        self: Arc<Self>,
        session_id: String,
        id: AgentId,
        warm: Option<Warm>,
    ) -> Staged<std::io::Result<Vec<AgentSummary>>> {
        let paused = self.pause_messages(&session_id).await;
        let requested = self
            .state
            .call(move |state| state.request_interrupt(&session_id, id))
            .await;
        let (root_session_id, ids, held) = match requested {
            Ok(requested) => requested,
            Err(error) => return Staged::Done(Err(error)),
        };
        self.settle_held(&root_session_id, held);
        self.changed();
        Staged::Stopping(Box::pin(async move {
            let _paused = paused;
            let _warm = warm;
            let deadline = nanocode_platform::now() + AGENT_STOP_TIMEOUT;
            self.interrupt_harnesses(&root_session_id, &ids, deadline)
                .await?;
            self.state
                .call(move |state| state.summaries_in_scope(&root_session_id, &ids))
                .await
        }))
    }

    pub async fn close(&self, session_id: &str, id: AgentId) -> std::io::Result<Vec<AgentSummary>> {
        lifecycle::close(self, session_id, id).await
    }

    async fn close_batch(&self, root_session_id: &str, ids: Vec<AgentId>) -> std::io::Result<()> {
        lifecycle::close_batch(self, root_session_id, ids).await
    }

    async fn close_all(&self, session_id: &str) -> std::io::Result<Vec<AgentSummary>> {
        self.await_restored(session_id).await?;
        let warm = self.warm_pending(session_id).await?;
        let session = session_id.to_owned();
        let closed = self
            .in_scope_order(session_id, Footprint::Scope, move |registry| {
                Box::pin(async move {
                    let _warm = warm;
                    Staged::Done(registry.close_all_in_order(&session).await)
                })
            })
            .await?;
        self.prune_scope_locks().await;
        closed
    }

    async fn close_all_in_order(&self, session_id: &str) -> std::io::Result<Vec<AgentSummary>> {
        let _paused = self.pause_messages(session_id).await;
        let mut revision = self.revision.subscribe();
        let capture_deadline = nanocode_platform::now() + AGENT_STOP_TIMEOUT;
        let registry = self.shared();
        let (request, final_journal) = loop {
            let session = session_id.to_owned();
            let registry = registry.clone();
            let attempt = self
                .state
                .call(move |state| -> std::io::Result<_> {
                    let root = state.root_session_id(&session).to_owned();
                    let Some(registry) = registry else {
                        return Err(std::io::Error::other("subagent runtime is closed"));
                    };
                    let captures_pending = registry
                        .scope_locks(&root)
                        .pending_checkpoints
                        .load(Ordering::Acquire)
                        > 0;
                    if captures_pending {
                        return Ok(Err(root));
                    }
                    let frozen = state
                        .scopes
                        .get(&root)
                        .is_some_and(|scope| scope.life.frozen());
                    let final_journal = match registry.store_for(&root) {
                        Some(_) if !frozen => {
                            let checkpoints = registry.checkpoints.get();
                            let scope = state.scope_mut(&root);
                            let payload = scope.journal_payload(
                                &root,
                                &checkpoints,
                                registry.journal_version.load(Ordering::Relaxed),
                            )?;
                            scope.life = ScopeLife::Frozen;
                            Some(payload)
                        }
                        _ => None,
                    };
                    Ok(Ok((state.request_close_all(&session)?, final_journal)))
                })
                .await?;
            if let Err(root) = attempt {
                match timeout_at(capture_deadline, revision.changed()).await {
                    Ok(Ok(())) => continue,
                    Ok(Err(_)) => {
                        return Err(std::io::Error::other("subagent runtime is closed"));
                    }
                    Err(_) => {
                        nanocode_trace::warn!(%root, "subagent checkpoint capture timed out during shutdown");
                        self.scope_locks(&root)
                            .pending_checkpoints
                            .store(0, Ordering::Release);
                        continue;
                    }
                }
            }
            if let Ok(ready) = attempt {
                break ready;
            }
        };
        let CloseRequest {
            root_session_id,
            ids,
            harnesses,
            status_updates,
        } = request;
        let journal_result = match final_journal {
            Some(write) => self.final_journal(&root_session_id, write).await,
            None => Ok(()),
        };

        for (id, status, lane) in status_updates {
            self.enqueue_status(&root_session_id, id, lane, OrderedJob::Status(status));
        }
        self.changed();
        let root = root_session_id.clone();
        let result = self
            .stop_and_close(root_session_id, ids, harnesses, true)
            .await;
        if result.is_ok() {
            self.session_handles.update(|handles| {
                handles.remove(&root);
            });
            if let Some(coordination) = Option::clone(&self.coordination.get()) {
                coordination.release_root(&root);
            }
        }
        let summaries = result?;
        journal_result?;
        Ok(summaries)
    }

    async fn release_all(&self) {
        let journaled = self.store.read(Option::is_some)
            || self.journals.read(|journals| !journals.is_empty())
            || self.claims.read(|claims| !claims.reserved.is_empty());
        let mut roots = self
            .state
            .call(move |state| {
                state
                    .scopes
                    .iter_mut()
                    .filter_map(|(root, scope)| {
                        if journaled || scope.topology.reserved_any() {
                            return Some(root.clone());
                        }
                        scope.life = ScopeLife::Released;
                        None
                    })
                    .collect::<Vec<_>>()
            })
            .await;
        roots.sort_unstable();
        let released =
            nanocode_sync::join_in_order(roots.iter().map(|root| self.release_scope(root))).await;
        for (root, result) in roots.iter().zip(released) {
            if let Err(error) = result {
                nanocode_trace::warn!(%root, %error, "could not stop subagents at shutdown");
            }
        }
        self.prune_scope_locks().await;
        self.session_handles.update(|handles| handles.clear());
    }

    async fn release_scope(&self, root_session_id: &str) -> std::io::Result<()> {
        drop(
            timeout_at(
                nanocode_platform::now() + AGENT_STOP_TIMEOUT,
                self.await_restored(root_session_id),
            )
            .await,
        );
        let root = root_session_id.to_owned();
        self.in_scope_order(root_session_id, Footprint::Scope, move |registry| {
            Box::pin(async move { Staged::Done(registry.release_scope_in_order(&root).await) })
        })
        .await?
    }

    async fn release_scope_in_order(&self, root_session_id: &str) -> std::io::Result<()> {
        let _paused = self.pause_messages(root_session_id).await;
        if self.store_for(root_session_id).is_some()
            && let Ok(Err(error)) = timeout_at(
                nanocode_platform::now() + AGENT_STOP_TIMEOUT,
                self.save_scope(root_session_id),
            )
            .await
        {
            nanocode_trace::debug!(%error, %root_session_id, "subagent journal was not saved before its scope stopped");
        }
        let root = root_session_id.to_owned();
        let request = self
            .state
            .call(move |state| {
                state.scope_mut(&root).life = ScopeLife::Released;
                state.request_close_all(&root)
            })
            .await?;
        self.changed();
        self.stop_and_close(
            request.root_session_id,
            request.ids,
            request.harnesses,
            true,
        )
        .await
        .map(drop)
    }

    async fn stop_and_close(
        &self,
        root_session_id: String,
        ids: Vec<AgentId>,
        harnesses: Vec<HarnessHandle>,
        detach: bool,
    ) -> std::io::Result<Vec<AgentSummary>> {
        lifecycle::stop_and_close(self, root_session_id, ids, harnesses, detach).await
    }

    async fn cancel_all(&self, session_id: &str) {
        if self.await_restored(session_id).await.is_err() {
            return;
        }
        let warm = match self.warm_pending(session_id).await {
            Ok(warm) => warm,
            Err(error) => {
                nanocode_trace::warn!(%error, session_id, "queued subagents could not be read back to cancel them");
                return;
            }
        };
        let session = session_id.to_owned();
        let ordered = self
            .in_scope_order(session_id, Footprint::Scope, move |registry| {
                Box::pin(async move {
                    let _warm = warm;
                    registry.cancel_all_in_order(&session).await;
                    Staged::Done(())
                })
            })
            .await;
        if let Err(error) = ordered {
            nanocode_trace::debug!(%error, session_id, "subagents were not cancelled");
        }
    }

    async fn cancel_all_in_order(&self, session_id: &str) {
        let _paused = self.pause_messages(session_id).await;
        let session = session_id.to_owned();
        let (root_session_id, ids, held) = self
            .state
            .call(move |state| state.request_interrupt_all(&session))
            .await;
        self.settle_held(&root_session_id, held);
        self.changed();
        let deadline = nanocode_platform::now() + AGENT_STOP_TIMEOUT;
        drop(
            self.interrupt_harnesses(&root_session_id, &ids, deadline)
                .await,
        );
    }

    fn settle_held(&self, root_session_id: &str, held: Held) {
        for (id, completion, lane) in held {
            self.enqueue_status(
                root_session_id,
                id,
                lane,
                OrderedJob::Settle {
                    status: AgentStatus::Interrupted,
                    completion,
                    harness: None,
                },
            );
        }
    }

    async fn interrupt_harnesses(
        &self,
        root_session_id: &str,
        ids: &[AgentId],
        deadline: Instant,
    ) -> std::io::Result<()> {
        let mut revision = self.revision.subscribe();
        let mut told = Told::default();
        loop {
            let root = root_session_id.to_owned();
            let waiting = ids.to_vec();
            let (inactive, harnesses, asleep, kept) = self
                .state
                .call(move |state| state.interrupt_active(&root, &waiting, told))
                .await?;
            told = kept;
            if inactive {
                return Ok(());
            }
            let interruption = async {
                nanocode_sync::join_in_order(
                    harnesses
                        .into_iter()
                        .map(|harness| async move { harness.interrupt().await }),
                )
                .await;
                if let Some(registry) = self.shared() {
                    nanocode_sync::join_in_order(
                        asleep.iter().map(|id| registry.wake(root_session_id, *id)),
                    )
                    .await;
                }
            };
            timeout_at(deadline, interruption).await.map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "timed out interrupting subagent harnesses",
                )
            })?;
            timeout_at(deadline, revision.changed())
                .await
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "timed out waiting for subagent turns to stop",
                    )
                })?
                .map_err(|_| std::io::Error::other("subagent runtime is closed"))?;
        }
    }

    async fn close_harnesses(
        &self,
        harnesses: Vec<HarnessHandle>,
        deadline: Instant,
    ) -> std::io::Result<()> {
        let closing = async move {
            let results =
                nanocode_sync::join_in_order(harnesses.into_iter().map(|harness| async move {
                    harness.begin_close();
                    harness.close().await
                }))
                .await;
            first_error(results)
        };
        timeout_at(deadline, closing).await.map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "timed out closing subagent harnesses",
            )
        })?
    }

    async fn wait_for_tasks(
        &self,
        mut tasks: Vec<Task<()>>,
        deadline: Instant,
        description: &str,
    ) -> std::io::Result<()> {
        if tasks.is_empty() {
            return Ok(());
        }
        let completion = nanocode_sync::join_in_order(tasks.iter_mut());
        match timeout_at(deadline, completion).await {
            Ok(results) => results
                .into_iter()
                .find_map(Result::err)
                .map_or(Ok(()), |error| {
                    Err(std::io::Error::other(format!(
                        "{description} failed during shutdown: {error}"
                    )))
                }),
            Err(_) => {
                for task in tasks {
                    task.abort();
                }
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("timed out waiting for {description} to close"),
                ))
            }
        }
    }

    async fn wait_until_inactive(
        &self,
        root_session_id: &str,
        ids: &[AgentId],
        deadline: Instant,
    ) -> std::io::Result<()> {
        let mut revision = self.revision.subscribe();
        loop {
            let root = root_session_id.to_owned();
            let waiting = ids.to_vec();
            if self
                .state
                .call(move |state| state.all_inactive(&root, &waiting))
                .await?
            {
                return Ok(());
            }
            timeout_at(deadline, revision.changed())
                .await
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "timed out waiting for subagent turns to stop",
                    )
                })?
                .map_err(|_| std::io::Error::other("subagent runtime is closed"))?;
        }
    }

    fn changed(&self) {
        self.revision.send_modify(|revision| {
            *revision = revision.wrapping_add(1);
        });
    }
}

pub(super) fn accept_final_message(
    validator: &Validator,
    schema: &Value,
    final_message: &str,
) -> Option<Value> {
    if crate::sim::mutated(crate::sim::Mutation::PlainFinalMessageRejected) {
        return None;
    }
    let trimmed = final_message.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok((output, _)) =
        validate_submitted_output(validator, schema, Value::String(final_message.to_owned()))
    {
        return Some(output);
    }
    if trimmed != final_message
        && let Ok((output, _)) =
            validate_submitted_output(validator, schema, Value::String(trimmed.to_owned()))
    {
        return Some(output);
    }
    if let Some(block) = extract_json_block(trimmed)
        && let Ok((output, _)) =
            validate_submitted_output(validator, schema, Value::String(block.to_owned()))
    {
        return Some(output);
    }
    extract_embedded_json(trimmed, validator)
}

fn extract_json_block(text: &str) -> Option<&str> {
    let mut rest = text;
    while let Some(open) = rest.find("```") {
        let after = &rest[open + 3..];
        let body_start = after.find('\n')? + 1;
        let body = &after[body_start..];
        let close = body.find("```")?;
        let candidate = body[..close].trim();
        if candidate.starts_with('{') || candidate.starts_with('[') {
            return Some(candidate);
        }
        rest = &body[close + 3..];
    }
    None
}

fn extract_embedded_json(text: &str, validator: &Validator) -> Option<Value> {
    for (idx, ch) in text.char_indices() {
        if ch != '{' && ch != '[' {
            continue;
        }
        let mut stream = serde_json::Deserializer::from_str(&text[idx..]).into_iter::<Value>();
        if let Some(Ok(value)) = stream.next()
            && matches!(value, Value::Object(_) | Value::Array(_))
            && validator.is_valid(&value)
        {
            return Some(value);
        }
    }
    None
}

fn complete_session(session: &mut ChildSession, output: Option<Value>) -> AgentStatus {
    let Some(output) = output else {
        return AgentStatus::Failed {
            error: CompletionError::new(
                CompletionErrorCode::MissingResult,
                false,
                "subagent turn ended without a valid submit_result call",
                "Inspect child evidence before assigning recovery. A plain final answer is not an accepted result; do not replay task side effects.",
            ).to_string(),
        };
    };
    session.last_output = Some(output.clone());
    AgentStatus::Completed { output }
}

fn validate_submitted_output(
    validator: &Validator,
    schema: &Value,
    output: Value,
) -> Result<(Value, bool), CompletionError> {
    if validator.is_valid(&output) {
        return Ok((output, false));
    }
    if let Value::String(text) = &output
        && let Ok(decoded) = serde_json::from_str::<Value>(text)
        && matches!(decoded, Value::Object(_) | Value::Array(_))
        && validator.is_valid(&decoded)
    {
        return Ok((decoded, true));
    }
    let mut errors = validator
        .iter_errors(&output)
        .take(4)
        .map(|error| {
            format!(
                "instance {}: schema {}",
                error.instance_path(),
                error.schema_path()
            )
        })
        .collect::<Vec<_>>();
    errors.push(format!("required schema: {schema}"));
    Err(CompletionError::new(
        CompletionErrorCode::SchemaValidation,
        true,
        "submitted output does not match the required schema",
        "Correct output using the required schema and retry submit_result within this turn; do not repeat task side effects.",
    ).with_details(errors))
}

fn first_error(results: Vec<std::io::Result<()>>) -> std::io::Result<()> {
    results.into_iter().find(Result::is_err).unwrap_or(Ok(()))
}

pub(crate) fn bounded_summary(value: &str) -> String {
    const MAX_BYTES: usize = 160;
    if value.len() <= MAX_BYTES {
        return value.to_owned();
    }
    let end = value
        .char_indices()
        .map(|(index, _)| index)
        .take_while(|index| *index <= MAX_BYTES)
        .last()
        .unwrap_or_default();
    value[..end].to_owned()
}

impl ChildSession {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn restored(
        descriptor: AgentDescriptor,
        host_context: Option<Arc<str>>,
        status: AgentStatus,
        contract: OutputContract,
        stored_runtime: StoredRuntime,
        next_instruction_revision: u64,
        last_output: Option<Value>,
    ) -> Self {
        Self {
            binding_task: descriptor.task.clone(),
            descriptor,
            host_context,
            event_task: None,
            residency: Residency::Evicted,
            harness_task: None,
            status,
            turn: None,
            output_validator: contract.validator,
            output_schema: contract.value,
            stored_runtime,
            next_instruction_revision,
            last_output,
            follow_up_output: None,
            delegated_turn: false,
            last_used: 0,
            resume_attempts: 0,
            in_flight_calls: Vec::new(),
            in_flight_omitted: 0,
            completion: Completion::None,
            cancelled_revision: None,
            in_spawning_turn: false,
            settled_revision: None,
            usage: AgentUsage::default(),
            in_flight_progress: durable::OmittedProgress::default(),
            hibernated: None,
            hibernations: 0,
            claim: ResidencyClaim::Free,
            marks: Arc::default(),
            changes: None,
            announce: true,
            journal_generation: 0,
            conversation: false,
            waited: Vec::new(),
            sent: Vec::new(),
            spawned: None,
        }
    }

    pub(super) const fn active(&self) -> bool {
        self.turn.is_some()
    }

    fn settled(&self) -> bool {
        matches!(
            self.status,
            AgentStatus::Completed { .. } | AgentStatus::Failed { .. } | AgentStatus::Closed
        ) && !self.unsettled()
            && self.hibernated.is_none()
            && self.harness().is_none()
            && self.harness_task.is_none()
            && self.event_task.is_none()
            && matches!(
                self.stored_runtime,
                StoredRuntime::None | StoredRuntime::Journaled
            )
            && self.in_flight_calls.is_empty()
            && self.in_flight_omitted == 0
            && self.follow_up_output.is_none()
            && !self.delegated_turn
            && self.claim == ResidencyClaim::Free
            && self
                .changes
                .as_ref()
                .is_none_or(|changes| changes.receiver_count() == 0)
    }

    const fn unsettled(&self) -> bool {
        self.active()
            || self.status.is_active()
            || self.completion.revision().is_some()
            || (matches!(self.status, AgentStatus::Interrupted) && self.resume_attempts > 0)
    }

    pub(super) fn turn_revision(&self) -> Option<u64> {
        self.turn.as_ref().map(|turn| turn.revision)
    }

    pub(super) const fn submitted_output(&self) -> Option<&Value> {
        match &self.turn {
            Some(ActiveTurn {
                stage: TurnStage::Submitted(output),
                ..
            }) => Some(output),
            _ => None,
        }
    }

    pub(super) const fn harness(&self) -> Option<&HarnessHandle> {
        match &self.residency {
            Residency::Resident(harness) => Some(harness),
            Residency::Detached | Residency::Evicted => None,
        }
    }

    pub(super) fn settle_completion(&mut self, revision: u64) {
        let parked = self
            .cancelled_revision
            .is_some_and(|cancelled| revision <= cancelled);
        self.completion = Completion::journaled(Some(revision), 0, parked);
    }

    const fn clear_completion(&mut self) {
        self.completion = Completion::None;
    }

    pub(super) fn summary(&self) -> AgentSummary {
        let last_output = if matches!(self.status, AgentStatus::Completed { .. }) {
            None
        } else {
            self.last_output.clone()
        };
        AgentSummary {
            agent_id: self.descriptor.id,
            role: self.descriptor.role.clone(),
            task: self.descriptor.task.clone(),
            parent_agent_id: self.descriptor.parent,
            status: self.status.clone(),
            model: self.descriptor.model.clone(),
            thinking: self.descriptor.thinking,
            reasoning_mode: self.descriptor.reasoning_mode,
            budget_usd: self.descriptor.budget_usd,
            last_output,
            completion_revision: self.completion_revision(),
            usage: self.usage.clone(),
        }
    }

    pub(super) fn completion_revision(&self) -> Option<u64> {
        matches!(self.status, AgentStatus::Completed { .. })
            .then_some(self.settled_revision)
            .flatten()
    }
}

#[derive(Clone)]
pub struct SubagentControl {
    pub(super) registry: Arc<Registry>,
}

impl SubagentControl {
    pub async fn shutdown(&self) {
        self.registry.release_all().await;
    }

    pub async fn completion_origin(&self, request_id: &str) -> Option<Arc<str>> {
        let (session_id, _) = request_id
            .strip_prefix(crate::COMPLETION_REQUEST_PREFIX)?
            .split_once(':')?;
        self.registry.host_context_for_session(session_id).await
    }

    pub async fn lineage(&self, session_id: &str) -> Vec<AgentId> {
        self.registry.lineage(session_id).await
    }

    pub fn set_max_concurrency(&self, limit: usize) {
        self.registry.set_max_concurrency(limit);
    }

    pub fn set_queued_spawns(&self, queued: bool) {
        self.registry.set_queued_spawns(queued);
    }

    pub fn set_coordination(&self, coordination: Option<Arc<dyn crate::coordination::Coordination>>) {
        self.registry.set_coordination(coordination);
    }

    pub fn set_max_resident(&self, limit: usize) {
        self.registry.set_max_resident(limit);
    }

    pub fn set_hibernation(&self, hibernation: bool) {
        self.registry.set_hibernation(hibernation);
    }

    pub async fn cancel_all(&self, root_session_id: &str) {
        lifecycle::cancel_all(self, root_session_id).await
    }

    pub async fn close_all(&self, root_session_id: &str) -> std::io::Result<()> {
        lifecycle::close_all(self, root_session_id).await
    }

    pub fn set_deferred_restore(&self, deferred: bool) {
        self.registry
            .deferred_restore
            .store(deferred, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn start_restore(&self, root_session_id: &str) {
        self.registry.start_restore(root_session_id);
    }

    pub fn keep_facts(&self, root_session_id: &str, host: crate::facts::Host) {
        self.registry.keep_facts(root_session_id, host);
    }

    pub async fn reopen_facts(&self, root_session_id: &str, resume: bool) -> std::io::Result<usize> {
        let parent = self.facts_parent(root_session_id)?;
        let tree = if resume {
            crate::tools::reopen_facts(&parent, &self.registry, root_session_id).await
        } else {
            crate::tools::list_facts(&parent, &self.registry, root_session_id).await
        }
        .map_err(|error| std::io::Error::other(error.to_string()))?;
        Ok(tree.children.len())
    }

    fn facts_parent(&self, root_session_id: &str) -> std::io::Result<AgentHandle> {
        self.registry.session_handle(root_session_id).ok_or_else(|| {
            std::io::Error::other(format!(
                "facts-only root {root_session_id} reopens its task tree only once its session is open"
            ))
        })
    }

    pub async fn reopen_moved_facts(
        &self,
        root_session_id: &str,
        moved: &BTreeMap<AgentId, String>,
    ) -> std::io::Result<Vec<AgentId>> {
        let parent = self.facts_parent(root_session_id)?;
        let tree = crate::tools::reopened_facts(
            &parent,
            &self.registry,
            root_session_id,
            crate::tools::Reopen::Moved(moved),
            &|| {},
        )
        .await
        .map_err(|error| std::io::Error::other(error.to_string()))?;
        Ok(tree
            .children
            .into_iter()
            .map(|child| child.of.agent_id)
            .collect())
    }

    pub fn set_manual_resume(&self, manual: bool) {
        self.registry
            .manual_resume
            .store(manual, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn set_journal_version(&self, version: u32) -> std::io::Result<()> {
        if !(durable::TREE_JOURNAL_VERSION..=durable::JOURNAL_VERSION).contains(&version) {
            return Err(std::io::Error::other(format!(
                "subagent journal version {version} is not one this build writes ({} to {})",
                durable::TREE_JOURNAL_VERSION,
                durable::JOURNAL_VERSION
            )));
        }
        self.registry
            .journal_version
            .store(version, Ordering::Relaxed);
        Ok(())
    }

    pub async fn deferred_resume(&self, root_session_id: &str) -> std::io::Result<Vec<AgentId>> {
        lifecycle::deferred_resume(self, root_session_id).await
    }

    pub async fn resume_restored(&self, root_session_id: &str) -> std::io::Result<Resumed> {
        lifecycle::resume_restored(self, root_session_id).await
    }

    pub async fn discard_restored(&self, root_session_id: &str) -> std::io::Result<()> {
        lifecycle::discard_restored(self, root_session_id).await
    }

    pub fn runtime_id(&self) -> SubagentRuntimeId {
        self.registry.id
    }
}

fn overlaps(
    stopping: &BTreeMap<u64, Option<BTreeSet<AgentId>>>,
    ids: Option<&BTreeSet<AgentId>>,
) -> bool {
    stopping.values().any(|stopped| match (stopped, ids) {
        (Some(stopped), Some(ids)) => !stopped.is_disjoint(ids),
        _ => true,
    })
}

#[inline(never)]
fn run_scope_jobs(
    registry: Weak<Registry>,
    root_session_id: String,
    mut jobs: mpsc::UnboundedReceiver<(Footprint, ScopeJob)>,
) -> RegistryFuture<'static, ()> {
    Box::pin(async move {
        let (stopped, mut stops) = mpsc::unbounded_channel::<u64>();
        let mut pending = VecDeque::<(Footprint, ScopeJob)>::new();
        let mut stopping = BTreeMap::<u64, Option<BTreeSet<AgentId>>>::new();
        let mut next_stop = 0_u64;
        let mut open = true;
        loop {
            while let Some(&(footprint, _)) = pending.front() {
                let Some(registry) = registry.upgrade() else {
                    return;
                };
                let ids = registry.footprint_ids(&root_session_id, footprint).await;
                if overlaps(&stopping, ids.as_ref()) {
                    break;
                }
                let (_, job) = pending.pop_front().expect("a front job was just read");
                if crate::sim::mutated(crate::sim::Mutation::ScopeJobsOverlap) {
                    drop(platform::spawn(async move {
                        if let Some(rest) = job(registry).await {
                            rest.await;
                        }
                    }));
                    continue;
                }
                let Some(rest) = job(registry).await else {
                    continue;
                };
                if crate::sim::mutated(crate::sim::Mutation::ScopeJobsStopInline) {
                    rest.await;
                    continue;
                }
                let stop = next_stop;
                next_stop += 1;
                stopping.insert(stop, ids);
                let stopped = stopped.clone();
                drop(platform::spawn(async move {
                    rest.await;
                    let _ = stopped.send(stop);
                }));
            }
            if !open && pending.is_empty() {
                return;
            }
            nanocode_sync::select! {
                job = jobs.recv(), if open => match job {
                    Some(job) => pending.push_back(job),
                    None => open = false,
                },
                stop = stops.recv() => {
                    if let Some(stop) = stop {
                        stopping.remove(&stop);
                    }
                }
            }
        }
    })
}

#[inline(never)]
fn continue_root<'a>(
    registry: Arc<Registry>,
    resolver: ParentResolver,
    root_session_id: String,
    mut completions: mpsc::UnboundedReceiver<(AgentId, u64)>,
) -> RegistryFuture<'a, ()> {
    Box::pin(async move {
        while let Some(first) = completions.recv().await {
            let mut batch = vec![first];
            let mut revision = registry.revision.subscribe();
            loop {
                while let Ok(completion) = completions.try_recv() {
                    batch.push(completion);
                }
                let Some(deadline) = registry.completion_deadline(&root_session_id).await else {
                    break;
                };
                nanocode_sync::select! {
                    completion = completions.recv() => match completion {
                        Some(completion) => batch.push(completion),
                        None => break,
                    },
                    changed = revision.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    },
                    () = platform::sleep(deadline.saturating_duration_since(nanocode_platform::now())) => {}
                }
            }
            match resolver(&root_session_id) {
                Some(parent) => {
                    match registry
                        .continue_parent_batch(&parent, &root_session_id, batch)
                        .await
                    {
                        Ok(steered) => {
                            drop(parent);
                            registry.record_completion_wake(&root_session_id).await;
                            for injected in steered {
                                injected.wait().await;
                            }
                        }
                        Err(error) => {
                            nanocode_trace::warn!(%error, "subagent completions did not continue their parent");
                        }
                    }
                }
                None => {
                    for (id, revision) in batch {
                        registry.retry_completion(&root_session_id, id, revision);
                    }
                }
            }
            if completions.is_empty() {
                completions.close();
                while let Some((id, revision)) = completions.recv().await {
                    registry.schedule_parent_continuation(&root_session_id, id, revision);
                }
                return;
            }
        }
    })
}

pub(super) fn forward_events(
    root_session_id: String,
    id: AgentId,
    parent: Option<AgentId>,
    mut events: AgentEvents,
    start: oneshot::Receiver<(u64, Arc<AgentMarks>)>,
    registry: Weak<Registry>,
    updates: mpsc::UnboundedSender<ScopedAgentUpdate>,
) -> Task<()> {
    platform::spawn(async move {
        let Ok((hibernations, marks)) = start.await else {
            return;
        };
        while let Some(first) = events.recv().await {
            let mut tracked = Vec::new();
            let mut progress = false;
            let mut completed_tool = false;
            let mut started = false;
            let mut next = Some(first);
            while let Some(event) = next {
                let kind = event.kind;
                started |= kind == AgentEventKind::ModelCallStarted;
                let boundary = matches!(
                    kind,
                    AgentEventKind::ModelCallStarted | AgentEventKind::ModelCallCompleted
                );
                progress |= boundary || kind == AgentEventKind::ToolCall;
                completed_tool |= kind == AgentEventKind::ToolResult;
                if boundary {
                    tracked.push(TrackedEvent::Boundary);
                } else if matches!(kind, AgentEventKind::ToolCall | AgentEventKind::ToolResult)
                    && let Ok(call) = serde_json::from_str::<InFlightEvent>(event.payload.get())
                {
                    tracked.push(TrackedEvent::Call(kind, call));
                }
                let _ = send_update(
                    &updates,
                    &root_session_id,
                    AgentUpdate::Event { id, parent, event },
                    false,
                );
                next = events.try_recv();
            }
            if let Some(registry) = registry.upgrade() {
                if !tracked.is_empty() {
                    registry.track_events(&root_session_id, id, tracked).await;
                }
                if completed_tool {
                    marks.completed_tool.store(true, Ordering::Release);
                }
                if progress {
                    registry.capture_progress(&root_session_id, id, &marks);
                }
                if started {
                    let registry = Arc::clone(&registry);
                    let root = root_session_id.clone();
                    drop(platform::spawn(async move {
                        registry
                            .board_steers(&root, id, MessagePriority::Urgent)
                            .await;
                    }));
                }
            }
        }
        if let Some(registry) = registry.upgrade() {
            registry
                .runtime_closed(&root_session_id, id, hibernations)
                .await;
        }
    })
}

fn parent_call<'a>(call_id: &'a str, parent_call_id: Option<&'a str>) -> Option<&'a str> {
    parent_call_id
        .filter(|parent| !parent.is_empty())
        .or_else(|| call_id.split_once("/code-").map(|(parent, _)| parent))
}

fn send_update(
    updates: &mpsc::UnboundedSender<ScopedAgentUpdate>,
    root_session_id: &str,
    update: AgentUpdate,
    detach: bool,
) -> bool {
    updates
        .send(ScopedAgentUpdate {
            detach,
            root_session_id: root_session_id.to_owned(),
            update,
        })
        .is_ok()
}

pub fn channel(
    max_concurrency: usize,
) -> (
    Arc<Registry>,
    SubagentControl,
    mpsc::UnboundedReceiver<ScopedAgentUpdate>,
) {
    let (updates, receiver) = mpsc::unbounded_channel();
    let registry = Arc::new(Registry::new(updates, max_concurrency));
    let _ = registry.this.set(Arc::downgrade(&registry));
    let control = SubagentControl {
        registry: Arc::clone(&registry),
    };
    (registry, control, receiver)
}
