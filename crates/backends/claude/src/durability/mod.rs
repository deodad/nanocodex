use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use nanocode_agent_core::{
    Agent, AgentEvents, BackendRequest, Result as AgentResult, SteerReceiptStatus,
    backend::{BackendFuture, ChildJournalStore, ContinuationAhead, Prefetched},
};
use nanocode_durability::{
    Admission, BeginStep, Branches, CheckpointFormat, DurableAgentExt, DurableBackendRegistration,
    DurableOwner, DurableSession, EncodedPayload, Error, InitialAcquisition, InitialSettings,
    JournalClaim, JournalSeed, OwnerWrite, PayloadReader, SessionRecord, SharedStore, StepState,
    StepStatus, agent_error,
};
use nanocode_trace::Instrument as _;
use serde_json::{Value, value::RawValue};

use crate::{
    Claude, ClaudeBuilder, PreparedWire,
    execution::{
        Admission as ClaudeAdmission, BeginRequest, ClaudeContinuation, ClaudeExecutionPolicy,
        ClaudeSteer, EncodedState, JournalWrite, PolicyFuture, Settlement, Step,
    },
};

mod extract;
mod facts;
pub(crate) mod fold;
mod format;
mod prefetch;
mod prefix;
mod referenced;
mod resume;
mod spliced;
mod steers;
pub(crate) mod v7;
pub use extract::ClaudeExtract;
pub use facts::ClaudeFacts;
#[cfg(not(target_family = "wasm"))]
pub use fold::{check_spliced_wire_body_literal, check_spliced_wire_system_notes};
pub use fold::{ClaudeCourse, ClaudeDecision, ClaudeFold};
pub(crate) use fold::{ColdBlock, Rendering, Restored, RestoredMessage, Standing};
pub(crate) use fold::{tool_output, tool_output_raw};
pub(crate) use prefix::{Prefix, keep_prefix, prefix};
#[doc(hidden)]
pub use prefetch::{Prefetch, Prefetches};
pub(crate) use referenced::{Referenced, content_ref};
pub use resume::{Resumed, pending_wire, recovered, recovered_session, resumed, resumed_wire};
pub use spliced::{spliced, spliced_resumable, spliced_session};

pub use format::ClaudeCheckpointFormat;
pub use prefix::forget_templates;

const MAINTENANCE_KINDS: &[&str] = &["compact", "session_end"];

impl DurableBackendRegistration for ClaudeBuilder {
    fn checkpoint_format(&self) -> Option<Arc<dyn CheckpointFormat>> {
        Some(Arc::new(ClaudeCheckpointFormat))
    }

    fn build_durable(
        &self,
        request: BackendRequest,
        state: DurableSession,
    ) -> BackendFuture<AgentResult<(Agent, AgentEvents)>> {
        let prepared = self.clone().prepare(request);
        Box::pin(async move { prepared?.durability(state).await?.build() })
    }
}

impl DurableBackendRegistration for Claude {
    fn checkpoint_format(&self) -> Option<Arc<dyn CheckpointFormat>> {
        Some(Arc::new(ClaudeCheckpointFormat))
    }

    fn build_durable(
        &self,
        request: BackendRequest,
        state: DurableSession,
    ) -> BackendFuture<AgentResult<(Agent, AgentEvents)>> {
        Agent::builder(self.clone()).build_durable(request, state)
    }
}

impl DurableAgentExt for ClaudeBuilder {
    async fn durability(self, state: DurableSession) -> AgentResult<Self> {
        #[cfg(nanocode_gates_only)]
        {
            return self.folded(state).await;
        }
        #[cfg(not(nanocode_gates_only))]
        {
        if state.facts_only() {
            return self.folded(state).await;
        }
        let state_id = state.state_id().to_owned();
        let journal = state.child_journal();
        let (owner, checkpoint) = async {
            match self.durable_initial_settings() {
                Ok(initial) => Ok(state.acquire_agent_with_initial(initial).await),
                Err(error) => {
                    if state
                        .record()
                        .await
                        .map_err(agent_error)?
                        .is_some_and(|record| record.initial.is_none())
                    {
                        return Err(error);
                    }
                    Ok(state.acquire_agent().await)
                }
            }
        }
        .instrument(nanocode_trace::info_span!(target: "nanocode", "claude.open.acquire"))
        .await?
        .map_err(agent_error)?;
        owner
            .abandon_stale_kinds(MAINTENANCE_KINDS)
            .await
            .map_err(agent_error)?;
        let (preloaded, preloaded_records) = state
            .take_checkpoint_preload_hydrated(checkpoint.as_ref().map_or("", EncodedPayload::key))
            .map(|(preloaded, records, hydrated)| {
                let deferred = preloaded
                    .hydrated()
                    .and_then(nanocode_durability::Hydrated::get::<format::DeferredSnapshot>)
                    .cloned();
                let typed =
                    hydrated.and_then(nanocode_durability::Hydrated::take::<format::TypedSnapshot>);
                let preloaded = match (deferred, typed) {
                    (Some(deferred), _) => Ok(Preload::Deferred(deferred)),
                    (None, Some(typed)) => Ok(Preload::Typed(typed.head, typed.conversation)),
                    (None, None) => preloaded.into_value().map(Preload::Whole),
                };
                (preloaded, records)
            })
            .unzip();
        let preloaded = preloaded.transpose().map_err(agent_error)?;
        let record = state.record().await.map_err(agent_error)?;
        let branches = Branches {
            store: state.shared_store(),
            record,
        };

        let builder = match &branches.record {
            Some(record) => self.lineage(record.lineage.clone()),
            None => self,
        };
        let builder = if checkpoint.is_none()
            && let Some(record) = &branches.record
            && let Some(initial) = record.initial
        {
            record
                .model
                .capabilities(nanocode_agent_core::ModelTransport::Native)
                .check_service_tier(initial.service_tier)?;
            builder
                .thinking(initial.thinking)?
                .fast_mode(initial.service_tier != nanocode_agent_core::ServiceTier::Standard)
        } else {
            builder
        };
        let mut read = preloaded_records
            .flatten()
            .map(Arc::unwrap_or_clone)
            .unwrap_or_default();
        let facts = match state.facts() {
            Some(log) => Some((
                log.logs_facts()
                    .await
                    .map_err(nanocode_durability::agent_store_error)?,
                ClaudeFacts::opened(log, state.facts_only())?,
            )),
            None => None,
        };
        let defers = !crate::sim::mutated(crate::sim::Mutation::AgentReopenReadsHistory)
            && builder.configured_checkpoint()?.is_none()
            && facts.as_ref().is_none_or(|(logged, _)| *logged);
        let mut deferred = None;
        let (checkpoint, pages) = match (checkpoint, preloaded) {
            (Some(_), Some(Preload::Typed(head, pages))) => (Some(head), Some(pages)),
            (Some(_), Some(Preload::Deferred(preloaded))) if defers => {
                let (head, stored, messages) = preloaded.into_parts();
                deferred = Some((stored, messages));
                (Some(head), None)
            }
            (Some(_), Some(Preload::Deferred(preloaded))) => {
                let (_, stored, _) = preloaded.into_parts();
                let (head, pages) = format::hydrate_paged(
                    PayloadReader::from(&owner),
                    stored,
                    &mut read,
                    format::Lazy::Compacted,
                    format::Messages::Loaded,
                )
                .await
                .map_err(agent_error)?;
                (Some(head), pages)
            }
            (Some(_), Some(Preload::Whole(preloaded))) => (
                Some(
                    hydrate(PayloadReader::from(&owner), preloaded, &mut read)
                        .instrument(nanocode_trace::info_span!(
                            target: "nanocode",
                            "claude.open.hydrate",
                            preloaded = true
                        ))
                        .await?,
                ),
                None,
            ),
            (Some(value), None) => {
                let span = nanocode_trace::info_span!(
                    target: "nanocode",
                    "claude.open.hydrate",
                    preloaded = false
                );
                let decoded: Value = span.in_scope(|| value.decode()).map_err(agent_error)?;
                let reader = PayloadReader::from(&owner);
                match format::deferrable(&decoded).map_err(agent_error)? {
                    Some(messages) if defers => {
                        let head = format::hydrate_head(reader, &decoded, &mut read)
                            .instrument(span)
                            .await
                            .map_err(agent_error)?;
                        deferred = Some((decoded, messages));
                        (Some(head), None)
                    }
                    _ => {
                        let (head, pages) = format::hydrate_paged(
                            reader,
                            decoded,
                            &mut read,
                            format::Lazy::Compacted,
                            format::Messages::Loaded,
                        )
                        .instrument(span)
                        .await
                        .map_err(agent_error)?;
                        (Some(head), pages)
                    }
                }
            }
            (None, _) => {
                let imported = builder.configured_checkpoint()?;
                if let Some(checkpoint) = &imported
                    && state
                        .state()
                        .await
                        .map_err(agent_error)?
                        .pending_operations()
                        .is_empty()
                {
                    owner
                        .commit_checkpoint(EncodedPayload::encode(checkpoint).map_err(agent_error)?)
                        .await
                        .map_err(agent_error)?;
                }
                (imported, None)
            }
        };
        let facts = match facts {
            Some((logged, facts)) => {
                if !logged && let Some(head) = &checkpoint {
                    let whole = match &pages {
                        Some(pages) => pages.whole(head).map_err(agent_error)?,
                        None => head.clone(),
                    };
                    import_base(&facts, &state_id, &whole).await?;
                }
                Some(facts)
            }
            None => None,
        };
        let _decode =
            nanocode_trace::info_span!(target: "nanocode", "claude.open.decode").entered();
        let pages = pages.map(format::HydratedConversation::into_pages);
        let (stored, messages) = deferred.unzip();
        let policy = Arc::new(ClaudeExecution {
            state_id,
            durable: Durable::Ready(Box::new((state, owner))),
            branches,
            hydrated: nanocode_sync::Slot::default(),
            prefetching: Prefetches::default(),
            stored: nanocode_sync::Slot::new(Some(read).filter(|read| !read.is_empty())),
            facts,
            deferred: stored,
            pages: true,
            resumes: nanocode_sync::Slot::default(),
            pending: nanocode_sync::Slot::default(),
            kept: nanocode_sync::AtomMap::default(),
        });
        let builder = builder.child_journal(journal);
        match (checkpoint, messages) {
            (Some(head), Some(messages)) => {
                builder.deferred_execution_policy(policy, head, messages)
            }
            (checkpoint, _) => builder.paged_execution_policy(policy, checkpoint, pages),
        }
        }
    }
}

enum Preload {
    Typed(Value, format::HydratedConversation),
    Whole(Value),
    Deferred(format::DeferredSnapshot),
}

async fn import_base(facts: &ClaudeFacts, state_id: &str, whole: &Value) -> AgentResult<()> {
    if facts.seq().await? != 0 {
        return Ok(());
    }
    let base = nanocode_durability::facts::Fact::Base(nanocode_durability::facts::Base {
        state: state_id.to_owned(),
        revision: 0,
        checkpoint: serde_json::value::to_raw_value(whole)
            .map_err(|error| agent_error(nanocode_durability::Error::InvalidPayload(error)))?,
    });
    facts.commit(base).await.map(drop)
}

async fn import_payload(
    facts: &ClaudeFacts,
    owner: &DurableOwner,
    state_id: &str,
    payload: &EncodedPayload,
) -> AgentResult<()> {
    if facts.seq().await? != 0 {
        return Ok(());
    }
    let stored = payload.decode().map_err(agent_error)?;
    let whole = hydrate(PayloadReader::from(owner), stored, &mut HashSet::new()).await?;
    import_base(facts, state_id, &whole).await
}

impl ClaudeBuilder {
    async fn folded(self, state: DurableSession) -> AgentResult<Self> {
        let bounded = state.memory_budget().is_bounded();
        let log = state.facts().ok_or_else(|| {
            agent_error(nanocode_durability::Error::InvalidState(
                "a facts-only durable session keeps a fact log".to_owned(),
            ))
        })?;
        let state_id = state.state_id().to_owned();
        let scratch = Arc::new(Scratch {
            log: Arc::clone(&log),
            state_id: state_id.clone(),
            opened: nanocode_sync::OnceCell::new(),
        });
        let folded = nanocode_durability::facts::fold_facts::<ClaudeFold>(&*log)
            .await
            .map_err(nanocode_durability::agent_store_error)?;
        let restored = folded.state().restored();
        let standing = folded.state().standing();
        let empty = folded.seq() == 0;
        let kept = (!empty).then_some(folded);
        let facts = ClaudeFacts::opened_folded(log, true, bounded, kept, empty)?;
        let journal = nanocode_agent_core::backend::ChildJournal::new(Arc::new(ScratchJournal(
            Arc::clone(&scratch),
        )));
        if crate::sim::mutated(crate::sim::Mutation::ScratchOpenedEagerly) {
            scratch.opened().await?;
        }
        let policy = Arc::new(ClaudeExecution {
            state_id,
            durable: Durable::Scratch(scratch),
            branches: Branches {
                store: state.shared_store(),
                record: None,
            },
            hydrated: nanocode_sync::Slot::default(),
            prefetching: Prefetches::default(),
            stored: nanocode_sync::Slot::default(),
            facts: Some(facts),
            deferred: None,
            pages: false,
            resumes: nanocode_sync::Slot::new(restored.open.clone()),
            pending: nanocode_sync::Slot::new(Some(restored.steers.clone())),
            kept: nanocode_sync::AtomMap::default(),
        });
        let execution = Arc::clone(&policy);
        let (builder, synced, synced_stamp) = self
            .child_journal(journal)
            .folded_execution_policy(policy, restored)?;
        if let Some(facts) = &execution.facts {
            facts.seed_synced(synced_stamp, synced);
        }
        Ok(builder.folded_standing(standing))
    }

    pub(crate) async fn deferred_durability(
        self,
        state: &DurableSession,
        record: SessionRecord,
        notice: String,
    ) -> AgentResult<(Self, Arc<AtomicBool>, JournalSeed)> {
        let initial = self.durable_initial_settings()?;
        record
            .model
            .capabilities(nanocode_agent_core::ModelTransport::Native)
            .check_service_tier(initial.service_tier)?;
        let existing = Arc::new(AtomicBool::new(false));
        let folded = match state.facts_only()
            && !crate::sim::mutated(crate::sim::Mutation::DeferredJournalOnStore)
        {
            true => Some(Folded::open(state).await?),
            false => None,
        };
        let (journal, seed) = match &folded {
            Some(folded) => folded.scratch.seeded_child_journal(),
            None => state.seeded_child_journal(),
        };
        let lineage = record.lineage.clone();
        let lazy = LazyClaudeExecution {
            facts_only: folded.is_some(),
            folded: nanocode_sync::Slot::new(folded),
            ..LazyClaudeExecution::deferred(
                state.shared_store(),
                record,
                initial,
                Arc::clone(&existing),
                seed.claim(),
            )
        };
        let builder = self
            .lineage(lineage)
            .thinking(initial.thinking)?
            .fast_mode(initial.service_tier != nanocode_agent_core::ServiceTier::Standard)
            .initial_developer_notices(vec![(nanocode_platform::uuid_v7().to_string(), notice)])
            .child_journal(journal)
            .execution_policy(Arc::new(lazy), None)?;
        Ok((builder, existing, seed))
    }
}

struct Folded {
    log: Arc<dyn nanocode_durability::FactLog>,
    scratch: DurableSession,
}

impl Folded {
    async fn open(state: &DurableSession) -> AgentResult<Self> {
        let log = state.facts().ok_or_else(|| {
            agent_error(nanocode_durability::Error::InvalidState(
                "a facts-only durable session keeps a fact log".to_owned(),
            ))
        })?;
        let scratch = scratch(&log, state.state_id().to_owned()).await?;
        Ok(Self { log, scratch })
    }
}

async fn scratch(
    log: &Arc<dyn nanocode_durability::FactLog>,
    state_id: String,
) -> AgentResult<DurableSession> {
    let store = nanocode_durability::MemoryStore::owned().map_err(agent_error)?;
    let window = log.resend_turns().map(|turns| {
        match crate::sim::mutated(crate::sim::Mutation::ReceiptsBelowWindow) {
            true => turns.saturating_sub(1),
            false => turns,
        }
    });
    let limit = window
        .map(|turns| {
            usize::try_from(turns).map_err(|_| {
                agent_error(nanocode_durability::Error::InvalidState(format!(
                    "a resend window of {turns} turns does not fit in memory"
                )))
            })
        })
        .transpose()?;
    DurableSession::open_scratch(store, state_id, limit)
        .await
        .map_err(agent_error)
}

struct Scratch {
    log: Arc<dyn nanocode_durability::FactLog>,
    state_id: String,
    opened: nanocode_sync::OnceCell<Box<Opened>>,
}

struct Opened {
    session: DurableSession,
    owner: DurableOwner,
    journal: Arc<dyn ChildJournalStore>,
}

impl Scratch {
    async fn opened(&self) -> AgentResult<&Opened> {
        self.opened
            .get_or_try_init(|| async {
                crate::sim::opened_scratch();
                let session = scratch(&self.log, self.state_id.clone()).await?;
                let journal = session.child_journal().store();
                let (owner, _) = session.acquire_agent().await.map_err(agent_error)?;
                Ok::<_, nanocode_agent_core::NanocodeError>(Box::new(Opened {
                    session,
                    owner,
                    journal,
                }))
            })
            .await
            .map(|opened| &**opened)
    }

    async fn journal(&self) -> std::io::Result<Arc<dyn ChildJournalStore>> {
        self.opened()
            .await
            .map(|opened| Arc::clone(&opened.journal))
            .map_err(std::io::Error::other)
    }
}

struct ScratchJournal(Arc<Scratch>);

impl ChildJournalStore for ScratchJournal {
    fn pending_turn(
        &self,
        session_id: String,
    ) -> BackendFuture<std::io::Result<Option<(String, Value)>>> {
        let scratch = Arc::clone(&self.0);
        Box::pin(async move { scratch.journal().await?.pending_turn(session_id).await })
    }

    fn cancelled_turns(
        &self,
        session_id: String,
        operation_ids: Vec<String>,
    ) -> BackendFuture<std::io::Result<Vec<String>>> {
        let scratch = Arc::clone(&self.0);
        Box::pin(async move {
            scratch
                .journal()
                .await?
                .cancelled_turns(session_id, operation_ids)
                .await
        })
    }

    fn load(&self) -> BackendFuture<std::io::Result<Option<String>>> {
        let scratch = Arc::clone(&self.0);
        Box::pin(async move { scratch.journal().await?.load().await })
    }

    fn save(
        &self,
        payload: String,
        records: Vec<(Arc<str>, Arc<str>)>,
    ) -> BackendFuture<std::io::Result<()>> {
        let scratch = Arc::clone(&self.0);
        Box::pin(async move { scratch.journal().await?.save(payload, records).await })
    }

    fn save_deferred(
        &self,
    ) -> BackendFuture<std::io::Result<Option<nanocode_agent_core::backend::DeferredJournal>>> {
        let scratch = Arc::clone(&self.0);
        Box::pin(async move { scratch.journal().await?.save_deferred().await })
    }

    fn load_record(&self, key: String) -> BackendFuture<std::io::Result<String>> {
        let scratch = Arc::clone(&self.0);
        Box::pin(async move { scratch.journal().await?.load_record(key).await })
    }

    fn load_records(&self, keys: Vec<String>) -> BackendFuture<std::io::Result<Vec<String>>> {
        let scratch = Arc::clone(&self.0);
        Box::pin(async move { scratch.journal().await?.load_records(keys).await })
    }

    fn record_child(
        &self,
        checkpoint: nanocode_agent_core::SessionCheckpoint,
    ) -> BackendFuture<std::io::Result<()>> {
        let scratch = Arc::clone(&self.0);
        Box::pin(async move { scratch.journal().await?.record_child(checkpoint).await })
    }

    fn flush(&self) -> BackendFuture<std::io::Result<()>> {
        let scratch = Arc::clone(&self.0);
        Box::pin(async move { scratch.journal().await?.flush().await })
    }

    fn records_children(&self) -> bool {
        self.0
            .opened
            .get()
            .is_some_and(|opened| opened.journal.records_children())
    }

    fn verifies_records(&self) -> bool {
        self.0
            .opened
            .get()
            .is_none_or(|opened| opened.journal.verifies_records())
    }

    fn keeps_only_facts(&self) -> bool {
        self.0
            .opened
            .get()
            .is_some_and(|opened| opened.journal.keeps_only_facts())
    }
}

enum Durable {
    Ready(Box<(DurableSession, DurableOwner)>),
    Scratch(Arc<Scratch>),
}

impl Durable {
    fn ready(&self) -> Option<(&DurableSession, &DurableOwner)> {
        match self {
            Self::Ready(ready) => Some((&ready.0, &ready.1)),
            Self::Scratch(_) => None,
        }
    }

    fn opened(&self) -> Option<&DurableOwner> {
        match self {
            Self::Ready(ready) => Some(&ready.1),
            Self::Scratch(scratch) => scratch.opened.get().map(|opened| &opened.owner),
        }
    }

    async fn get(&self) -> AgentResult<(&DurableSession, &DurableOwner)> {
        match self {
            Self::Ready(ready) => Ok((&ready.0, &ready.1)),
            Self::Scratch(scratch) => scratch
                .opened()
                .await
                .map(|opened| (&opened.session, &opened.owner)),
        }
    }
}

struct ClaudeExecution {
    state_id: String,
    durable: Durable,
    branches: Branches,
    hydrated: nanocode_sync::Slot<(String, ClaudeContinuation, bool)>,
    prefetching: Prefetches,
    stored: nanocode_sync::Slot<HashSet<String>>,
    facts: Option<ClaudeFacts>,
    deferred: Option<Value>,
    pages: bool,
    resumes: nanocode_sync::Slot<(String, u32)>,
    pending: nanocode_sync::Slot<Vec<(String, fold::PendingSteer)>>,
    kept: nanocode_sync::AtomMap<(String, String), KeptStep>,
}

#[derive(Clone)]
enum KeptStep {
    Begun(Arc<str>),
    Notice(Arc<Value>),
    Completed(Arc<RawValue>),
}

struct Deferred {
    initial: InitialSettings,
    existing: Arc<AtomicBool>,
    journal: JournalClaim,
    attempted: AtomicBool,
}

struct Acquired {
    execution: ClaudeExecution,
    reopened: bool,
}

struct LazyClaudeExecution {
    store: SharedStore,
    record: SessionRecord,
    ready: nanocode_sync::OnceCell<Acquired>,

    initialized: std::sync::atomic::AtomicBool,

    model: nanocode_sync::Atom<Option<nanocode_agent_core::ModelSelection>>,

    deferred: Option<Deferred>,

    /// A continuation read ahead before the owner was acquired: the
    /// acquired execution starts with it, under its key.
    ahead: nanocode_sync::Slot<(String, Value)>,

    facts_only: bool,
    folded: nanocode_sync::Slot<Folded>,
}

impl LazyClaudeExecution {
    fn new(store: SharedStore, record: SessionRecord) -> Self {
        Self {
            store,
            record,
            ready: nanocode_sync::OnceCell::new(),
            initialized: std::sync::atomic::AtomicBool::new(false),
            model: nanocode_sync::Atom::default(),
            deferred: None,
            ahead: nanocode_sync::Slot::default(),
            facts_only: false,
            folded: nanocode_sync::Slot::default(),
        }
    }

    fn deferred(
        store: SharedStore,
        record: SessionRecord,
        initial: InitialSettings,
        existing: Arc<AtomicBool>,
        journal: JournalClaim,
    ) -> Self {
        Self {
            deferred: Some(Deferred {
                initial,
                existing,
                journal,
                attempted: AtomicBool::new(false),
            }),
            ..Self::new(store, record)
        }
    }

    fn acquired(&self) -> Option<&ClaudeExecution> {
        self.ready.get().map(|acquired| &acquired.execution)
    }

    async fn get(&self) -> AgentResult<&ClaudeExecution> {
        self.acquire(None)
            .await
            .map(|(acquired, _)| &acquired.execution)
    }

    async fn acquire(&self, initial: Option<EncodedPayload>) -> AgentResult<(&Acquired, bool)> {
        let committed = AtomicBool::new(false);
        let policy = self
            .ready
            .get_or_try_init(|| async {
                #[cfg(nanocode_gates_only)]
                {
                    let folded = self.folded.take().ok_or_else(|| {
                        agent_error(nanocode_durability::Error::InvalidState(
                            "a facts-only deferred session opens its scratch journal once"
                                .to_owned(),
                        ))
                    })?;
                    return self.folded_acquired(folded, initial, &committed).await;
                }
                #[cfg(not(nanocode_gates_only))]
                {
                if self.facts_only {
                    let folded = self.folded.take().ok_or_else(|| {
                        agent_error(nanocode_durability::Error::InvalidState(
                            "a facts-only deferred session opens its scratch journal once"
                                .to_owned(),
                        ))
                    })?;
                    return self.folded_acquired(folded, initial, &committed).await;
                }
                let mut record = self.record.clone();
                if let Some(model) = Option::clone(&self.model.get()) {
                    record.model = model;
                }
                let state = DurableSession::prepare_shared_described(
                    self.store.clone(),
                    record.session_id.clone(),
                    None,
                    Some(record),
                )
                .await
                .map_err(agent_error)?;
                let seeded = initial.clone();
                let (owner, checkpoint) = match (
                    initial,
                    self.deferred.as_ref().map(|deferred| deferred.initial),
                ) {
                    (Some(payload), settings) => {
                        match match self.deferred.as_ref().map(|deferred| &deferred.journal) {
                            Some(journal) => {
                                state
                                    .acquire_agent_with_initial_checkpoint_and_journal(
                                        settings, payload, journal,
                                    )
                                    .await
                            }
                            None => {
                                state
                                    .acquire_agent_with_initial_checkpoint(settings, payload)
                                    .await
                            }
                        }
                        .map_err(agent_error)?
                        {
                            (owner, InitialAcquisition::Committed) => {
                                committed.store(true, Ordering::SeqCst);
                                (owner, None)
                            }
                            (owner, InitialAcquisition::Existing(checkpoint)) => {
                                (owner, checkpoint)
                            }
                        }
                    }
                    (None, Some(settings)) => state
                        .acquire_agent_with_initial(settings)
                        .await
                        .map_err(agent_error)?,
                    (None, None) => state.acquire_agent().await.map_err(agent_error)?,
                };
                owner
                    .abandon_stale_kinds(MAINTENANCE_KINDS)
                    .await
                    .map_err(agent_error)?;
                let record = state.record().await.map_err(agent_error)?.ok_or_else(|| {
                    agent_error(nanocode_durability::Error::InvalidState(
                        "described durable session has no record".to_owned(),
                    ))
                })?;
                let reopened = checkpoint.is_some()
                    || !state
                        .state()
                        .await
                        .map_err(agent_error)?
                        .pending_operations()
                        .is_empty();
                let based = checkpoint
                    .clone()
                    .or_else(|| seeded.filter(|_| committed.load(Ordering::SeqCst)));
                let facts = match state.facts() {
                    Some(log) => {
                        let logged = log
                            .logs_facts()
                            .await
                            .map_err(nanocode_durability::agent_store_error)?;
                        let facts = ClaudeFacts::opened(log, state.facts_only())?;
                        if let Some(payload) = based.as_ref().filter(|_| !logged) {
                            import_payload(&facts, &owner, &record.session_id, payload).await?;
                        }
                        Some(facts)
                    }
                    None => None,
                };
                let hydrated = nanocode_sync::Slot::default();
                if let Some((key, cursor)) = self.ahead.take() {
                    hydrated.put((key, ClaudeContinuation::whole(cursor), true));
                }
                Ok::<_, nanocode_agent_core::NanocodeError>(Acquired {
                    execution: ClaudeExecution {
                        state_id: record.session_id.clone(),
                        durable: Durable::Ready(Box::new((state, owner))),
                        branches: Branches {
                            store: self.store.clone(),
                            record: Some(record),
                        },
                        hydrated,
                        prefetching: Prefetches::default(),
                        stored: nanocode_sync::Slot::default(),
                        facts,
                        deferred: None,
                        pages: true,
                        resumes: nanocode_sync::Slot::default(),
                        pending: nanocode_sync::Slot::default(),
                        kept: nanocode_sync::AtomMap::default(),
                    },
                    reopened,
                })
                }
            })
            .await?;
        Ok((policy, committed.load(Ordering::SeqCst)))
    }

    async fn folded_acquired(
        &self,
        folded: Folded,
        initial: Option<EncodedPayload>,
        committed: &AtomicBool,
    ) -> AgentResult<Acquired> {
        let Folded { log, scratch } = folded;
        let deferred = self.deferred.as_ref().ok_or_else(|| {
            agent_error(nanocode_durability::Error::InvalidState(
                "a facts-only deferred execution acquires only its deferred session".to_owned(),
            ))
        })?;
        let facts = ClaudeFacts::opened(log, true)?;
        let reopened = facts.seq().await? != 0;
        let restored = facts.read(ClaudeFold::restored).await?;
        let owner = match initial.filter(|_| !reopened) {
            Some(payload) => match scratch
                .acquire_agent_with_initial_checkpoint_and_journal(
                    Some(deferred.initial),
                    payload,
                    &deferred.journal,
                )
                .await
                .map_err(agent_error)?
            {
                (owner, InitialAcquisition::Committed) => {
                    committed.store(true, Ordering::SeqCst);
                    owner
                }
                (owner, InitialAcquisition::Existing(_)) => owner,
            },
            None => scratch.acquire_agent().await.map_err(agent_error)?.0,
        };
        let hydrated = nanocode_sync::Slot::default();
        if let Some((key, cursor)) = self.ahead.take() {
            hydrated.put((key, ClaudeContinuation::whole(cursor), true));
        }
        Ok(Acquired {
            execution: ClaudeExecution {
                state_id: self.record.session_id.clone(),
                durable: Durable::Ready(Box::new((scratch, owner))),
                branches: Branches {
                    store: self.store.clone(),
                    record: None,
                },
                hydrated,
                prefetching: Prefetches::default(),
                stored: nanocode_sync::Slot::default(),
                facts: Some(facts),
                deferred: None,
                pages: false,
                pending: nanocode_sync::Slot::new(Some(restored.steers)),
                resumes: nanocode_sync::Slot::new(restored.open),
                kept: nanocode_sync::AtomMap::default(),
            },
            reopened,
        })
    }
}

fn facts_store(branches: &Branches) -> Option<SharedStore> {
    Some(branches.store.clone()).filter(|store| {
        branches.record.is_none() && nanocode_durability::StateStore::facts_only(store)
    })
}

fn branch_child(
    branches: &Branches,
    child: &nanocode_agent_core::SessionInfo,
) -> AgentResult<Option<Arc<dyn ClaudeExecutionPolicy>>> {
    if branches.record.is_none() {
        return Ok(None);
    }
    Ok(Some(Arc::new(LazyClaudeExecution::new(
        branches.store.clone(),
        branches.child_record(child)?,
    ))))
}

impl ClaudeExecutionPolicy for LazyClaudeExecution {
    fn facts(&self) -> Option<&ClaudeFacts> {
        self.acquired()?.facts.as_ref()
    }

    fn state_id(&self) -> &str {
        &self.record.session_id
    }

    fn admit(
        &self,
        id: String,
        input: Value,
        automatic: bool,
    ) -> PolicyFuture<'_, (String, ClaudeAdmission)> {
        Box::pin(async move { self.get().await?.admit(id, input, automatic).await })
    }

    fn begin_attempt(&self, id: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.begin_attempt(id).await })
    }

    fn supports_steering(&self) -> bool {
        true
    }

    fn identified_steer_accepted(
        &self,
        message_id: String,
        identity_json: String,
        input_json: String,
    ) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            self.get()
                .await?
                .identified_steer_accepted(message_id, identity_json, input_json)
                .await
        })
    }

    fn unfinished_operation(&self, id: String) -> PolicyFuture<'_, bool> {
        Box::pin(async move { self.get().await?.unfinished_operation(id).await })
    }

    fn steer_receipt(
        &self,
        message_id: String,
        identity_json: String,
        input_json: String,
    ) -> PolicyFuture<'_, SteerReceiptStatus> {
        Box::pin(async move {
            self.get()
                .await?
                .steer_receipt(message_id, identity_json, input_json)
                .await
        })
    }

    fn accept_steer(
        &self,
        id: String,
        message_id: Option<String>,
        after: u32,
        identity_json: String,
        input_json: String,
    ) -> PolicyFuture<'_, Option<u32>> {
        Box::pin(async move {
            self.get()
                .await?
                .accept_steer(id, message_id, after, identity_json, input_json)
                .await
        })
    }

    fn carry_steers(
        &self,
        id: String,
        steers: Vec<(String, String, String)>,
    ) -> PolicyFuture<'_, Vec<Option<(u32, u32)>>> {
        Box::pin(async move { self.get().await?.carry_steers(id, steers).await })
    }

    fn retained_steers(&self, id: String) -> PolicyFuture<'_, Vec<ClaudeSteer>> {
        Box::pin(async move { self.get().await?.retained_steers(id).await })
    }

    fn withdraw_steer(&self, id: String, index: u32) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.withdraw_steer(id, index).await })
    }

    fn bind_steer(&self, id: String, index: u32, boundary: u32) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.bind_steer(id, index, boundary).await })
    }

    fn bind_steers(
        &self,
        id: String,
        steers: std::ops::RangeInclusive<u32>,
        boundary: u32,
    ) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.bind_steers(id, steers, boundary).await })
    }

    fn compaction_started(&self, id: String, step: String) -> PolicyFuture<'_, bool> {
        Box::pin(async move { self.get().await?.compaction_started(id, step).await })
    }

    fn continuation(&self, id: String) -> PolicyFuture<'_, Option<Value>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = id;
            Box::pin(std::future::ready(Ok(None)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move { self.get().await?.continuation(id).await })
    }

    fn continuation_model(&self, id: String) -> PolicyFuture<'_, Option<String>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = id;
            Box::pin(std::future::ready(Ok(None)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move { self.get().await?.continuation_model(id).await })
    }

    fn continuation_paged(&self, id: String) -> PolicyFuture<'_, Option<ClaudeContinuation>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = id;
            Box::pin(std::future::ready(Ok(None)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move { self.get().await?.continuation_paged(id).await })
    }

    fn prefetch_continuation(&self, id: String) -> PolicyFuture<'_, bool> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = id;
            Box::pin(std::future::ready(Ok(false)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            match self.acquired() {
                Some(execution) => execution.prefetch_continuation(id).await,
                None => Ok(false),
            }
        })
    }

    fn prefetch_continuation_ahead(
        &self,
        id: String,
        ahead: BackendFuture<Option<ContinuationAhead>>,
    ) -> PolicyFuture<'_, Prefetched> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = (id, ahead);
            Box::pin(std::future::ready(Ok(Prefetched::Nothing)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if let Some(execution) = self.acquired() {
                return execution.prefetch_continuation_ahead(id, ahead).await;
            }
            let ahead = ahead.await;
            if let Some(execution) = self.acquired() {
                return execution
                    .prefetch_continuation_ahead(id, Box::pin(async move { ahead }))
                    .await;
            }
            // No owner yet: the execution it acquires starts with the
            // continuation read ahead, which its run's read keeps only while
            // the stored continuation has that key.
            let Some(ahead) = ahead else {
                return Ok(Prefetched::Nothing);
            };
            self.ahead.put(ahead.into_parts());
            Ok(Prefetched::Seeded)
        })
    }

    fn advance(&self, id: String, state: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.advance(id, state).await })
    }

    fn advance_encoded(&self, id: String, state: Box<RawValue>) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.advance_encoded(id, state).await })
    }

    fn begin_step(
        &self,
        id: String,
        step_id: String,
        kind: String,
        input: Value,
    ) -> PolicyFuture<'_, Step> {
        Box::pin(async move { self.get().await?.begin_step(id, step_id, kind, input).await })
    }

    fn commit_writes<'a>(
        &'a self,
        id: String,
        writes: Vec<JournalWrite>,
        begin: Option<BeginRequest<'a>>,
    ) -> PolicyFuture<'a, Option<Step>> {
        Box::pin(async move { self.get().await?.commit_writes(id, writes, begin).await })
    }

    fn defer_writes(&self, id: String, writes: Vec<JournalWrite>) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.defer_writes(id, writes).await })
    }

    fn complete_step(&self, id: String, step_id: String, output: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.complete_step(id, step_id, output).await })
    }

    fn complete(&self, id: String, checkpoint: Value, output: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.complete(id, checkpoint, output).await })
    }

    fn fail(&self, id: String, checkpoint: Value, error: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.fail(id, checkpoint, error).await })
    }

    fn fail_attempt(&self, id: String, checkpoint: Value, error: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.fail_attempt(id, checkpoint, error).await })
    }

    fn cancel(&self, id: String, checkpoint: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.cancel(id, checkpoint).await })
    }

    fn pages_messages(&self) -> bool {
        !self.facts_only
    }

    fn passed(&self, id: &str, round: u32) {
        if let Some(acquired) = self.acquired() {
            acquired.passed(id, round);
        }
    }

    fn journals_continuation(&self) -> bool {
        !self.facts_only
    }

    fn take_stored_records(&self) -> Option<HashSet<String>> {
        self.ready
            .get()
            .and_then(|acquired| acquired.execution.stored.take())
    }

    fn load_sequence(
        &self,
        sequence: nanocode_durability::Sequence,
    ) -> PolicyFuture<'_, Vec<EncodedPayload>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = sequence;
            Box::pin(std::future::ready(Ok(Vec::new())))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move { self.get().await?.load_sequence(sequence).await })
    }

    fn sequence_references(
        &self,
        sequence: nanocode_durability::Sequence,
        from: usize,
    ) -> PolicyFuture<'_, Vec<EncodedPayload>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = (sequence, from);
            Box::pin(std::future::ready(Ok(Vec::new())))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move { self.get().await?.sequence_references(sequence, from).await })
    }

    fn load_records(&self, records: Vec<EncodedPayload>) -> PolicyFuture<'_, Vec<EncodedPayload>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = records;
            Box::pin(std::future::ready(Ok(Vec::new())))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move { self.get().await?.load_records(records).await })
    }

    fn pool(&self, payload: EncodedPayload) -> PolicyFuture<'_, bool> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = payload;
            Box::pin(std::future::ready(Ok(false)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move { self.get().await?.pool(payload).await })
    }

    fn settle_encoded(
        &self,
        id: String,
        checkpoint: EncodedState,
        settlement: Settlement,
    ) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.get()
                .await?
                .settle_encoded(id, checkpoint, settlement)
                .await
        })
    }

    fn release(&self, id: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            match self.acquired() {
                Some(policy) => policy.release(id).await,
                None => Ok(()),
            }
        })
    }

    fn shutdown(&self) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            match self.acquired() {
                Some(policy) => policy.shutdown().await,
                None => Ok(()),
            }
        })
    }

    fn snapshot_due(&self, gates: u64, bytes: u64) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            match self.acquired() {
                Some(policy) => policy.snapshot_due(gates, bytes).await,
                None => Ok(false),
            }
        })
    }

    fn snapshot(&self) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            match self.acquired() {
                Some(policy) => policy.snapshot().await,
                None => Ok(false),
            }
        })
    }

    fn checkpoint(&self, state: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.get().await?.checkpoint(state).await })
    }

    fn developer_notices(&self, id: String) -> PolicyFuture<'_, Vec<(String, String)>> {
        Box::pin(async move { self.get().await?.developer_notices(id).await })
    }

    fn initial_checkpoint(
        &self,
        state: Value,
        model: nanocode_agent_core::ModelSelection,
    ) -> PolicyFuture<'_, ()> {
        match serde_json::value::to_raw_value(&state) {
            Ok(state) => self.initial_checkpoint_encoded(state, model),
            Err(error) => Box::pin(async move {
                Err(agent_error(nanocode_durability::Error::InvalidPayload(
                    error,
                )))
            }),
        }
    }

    fn initial_checkpoint_encoded(
        &self,
        state: Box<RawValue>,
        model: nanocode_agent_core::ModelSelection,
    ) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            if self.initialized.load(std::sync::atomic::Ordering::SeqCst) {
                return Ok(());
            }
            if self
                .deferred
                .as_ref()
                .is_some_and(|deferred| deferred.attempted.swap(true, Ordering::SeqCst))
            {
                return Err(nanocode_agent_core::NanocodeError::InvalidExecutionPolicy(
                    "the deferred durable acquisition already failed".to_owned(),
                ));
            }
            self.model.set(Some(model));

            let prepared = self
                .ready
                .get()
                .is_none()
                .then(|| EncodedPayload::from_json(Arc::from(state.get())));
            let (acquired, committed) = self.acquire(prepared).await?;
            if let Some(deferred) = self.deferred.as_ref().filter(|_| !committed) {
                deferred.existing.store(true, Ordering::SeqCst);
                return Err(nanocode_agent_core::NanocodeError::InvalidExecutionPolicy(
                    "the prepared durable session already holds state".to_owned(),
                ));
            }
            if acquired.reopened {
                return Ok(());
            }
            if !committed {
                acquired
                    .execution
                    .owner()
                    .await?
                    .commit_checkpoint(EncodedPayload::from_json(Arc::from(state.get())))
                    .await
                    .map_err(agent_error)?;
            }
            self.initialized
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        })
    }

    fn discard_initial(&self) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let Some(policy) = self.acquired() else {
                return Ok(());
            };
            if !self.initialized.load(std::sync::atomic::Ordering::SeqCst) {
                return Ok(());
            }
            policy
                .owner()
                .await?
                .discard_unused()
                .await
                .map_err(agent_error)
        })
    }

    fn branch(
        &self,
        child: &nanocode_agent_core::SessionInfo,
    ) -> AgentResult<Option<Arc<dyn ClaudeExecutionPolicy>>> {
        branch_child(
            &Branches {
                store: self.store.clone(),
                record: Some(self.record.clone()).filter(|_| !self.facts_only),
            },
            child,
        )
    }

    fn facts_store(&self) -> Option<SharedStore> {
        Some(self.store.clone()).filter(|_| {
            self.facts_only
                && !crate::sim::mutated(crate::sim::Mutation::FactsDeferredChildInMemory)
        })
    }
}

impl ClaudeExecution {
    async fn owner(&self) -> AgentResult<&DurableOwner> {
        self.durable.get().await.map(|(_, owner)| owner)
    }

    async fn session(&self) -> AgentResult<&DurableSession> {
        self.durable.get().await.map(|(session, _)| session)
    }

    fn kept_facts(&self) -> Option<&ClaudeFacts> {
        self.facts.as_ref().filter(|facts| facts.facts_only())
    }

    #[inline(always)]
    const fn uses_pages(&self) -> bool {
        #[cfg(nanocode_gates_only)]
        {
            false
        }
        #[cfg(not(nanocode_gates_only))]
        {
            self.pages
        }
    }

    async fn read_continuation(
        &self,
        value: EncodedPayload,
        read: &mut HashSet<String>,
    ) -> nanocode_agent_core::Result<ClaudeContinuation> {
        let (head, pages) = format::hydrate_cursor_paged(
            PayloadReader::from(self.owner().await?),
            value.decode().map_err(agent_error)?,
            read,
        )
        .await
        .map_err(agent_error)?;
        Ok(ClaudeContinuation {
            head,
            pages: pages.map(format::HydratedConversation::into_pages),
        })
    }
}

impl ClaudeExecutionPolicy for ClaudeExecution {
    fn state_id(&self) -> &str {
        &self.state_id
    }

    fn facts(&self) -> Option<&ClaudeFacts> {
        self.facts.as_ref()
    }

    fn branch(
        &self,
        child: &nanocode_agent_core::SessionInfo,
    ) -> AgentResult<Option<Arc<dyn ClaudeExecutionPolicy>>> {
        branch_child(&self.branches, child)
    }

    fn facts_store(&self) -> Option<SharedStore> {
        facts_store(&self.branches)
    }

    fn admit(
        &self,
        id: String,
        input: Value,
        automatic: bool,
    ) -> PolicyFuture<'_, (String, ClaudeAdmission)> {
        Box::pin(async move {
            let (id, admission) = if automatic {
                self.owner()
                    .await?
                    .admit_automatic_typed::<_, Value, Value>(id, &input)
                    .await
                    .map_err(agent_error)?
                    .into_parts()
            } else {
                let admission = self
                    .owner()
                    .await?
                    .admit_typed::<_, Value, Value>(id.clone(), &input)
                    .await
                    .map_err(agent_error)?;
                (id, admission)
            };
            let admission = match admission {
                Admission::Completed { checkpoint, output } => {
                    #[cfg(nanocode_gates_only)]
                    let (checkpoint, output) = {
                        let _ = checkpoint;
                        (Value::Null, output)
                    };
                    #[cfg(not(nanocode_gates_only))]
                    let (checkpoint, output) = if self.uses_pages() {
                        let reader = PayloadReader::from(self.owner().await?);
                        let checkpoint = match checkpoint {
                            Some(checkpoint) => {
                                hydrate(reader, checkpoint, &mut HashSet::new()).await?
                            }
                            None => Value::Null,
                        };
                        let output = format::hydrate_output(reader, output)
                            .await
                            .map_err(agent_error)?;
                        (checkpoint, output)
                    } else {
                        (Value::Null, output)
                    };
                    ClaudeAdmission::Completed { checkpoint, output }
                }
                // Nothing reads a failed request's checkpoint: replay only
                // reports its error.
                Admission::Failed { error, .. } => ClaudeAdmission::Failed {
                    checkpoint: Value::Null,
                    error,
                },
                admission => map_admission(admission),
            };
            Ok((id, admission))
        })
    }

    fn begin_attempt(&self, id: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.owner()
                .await?
                .begin_attempt(id)
                .await
                .map_err(agent_error)
        })
    }

    fn supports_steering(&self) -> bool {
        true
    }

    fn identified_steer_accepted(
        &self,
        message_id: String,
        identity_json: String,
        input_json: String,
    ) -> PolicyFuture<'_, bool> {
        if let Some(facts) = self.kept_facts() {
            return Box::pin(async move {
                match steers::receipt(
                    self.owner().await?,
                    facts,
                    message_id.clone(),
                    identity_json,
                    input_json,
                )
                .await?
                {
                    SteerReceiptStatus::Accepted => Ok(true),
                    SteerReceiptStatus::Different => {
                        Err(agent_error(Error::SteerConflict { message_id }))
                    }
                    SteerReceiptStatus::Withdrawn => {
                        Err(agent_error(Error::SteerWithdrawn { message_id }))
                    }
                    SteerReceiptStatus::Absent | SteerReceiptStatus::Unknown => Ok(false),
                }
            });
        }
        Box::pin(async move {
            let raw = |json: &str| {
                serde_json::from_str::<Box<RawValue>>(json).map_err(|error| {
                    nanocode_agent_core::NanocodeError::InvalidRequest(error.to_string())
                })
            };
            let owner = self.owner().await?;
            let input = raw(&input_json)?;
            match owner
                .identified_steer_accepted(message_id.clone(), &input)
                .await
            {
                Err(Error::SteerConflict { .. }) if identity_json != input_json => owner
                    .identified_steer_accepted(message_id, &raw(&identity_json)?)
                    .await
                    .map_err(agent_error),
                result => result.map_err(agent_error),
            }
        })
    }

    fn unfinished_operation(&self, id: String) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            self.owner()
                .await?
                .unfinished_operation(id)
                .await
                .map_err(agent_error)
        })
    }

    fn steer_receipt(
        &self,
        message_id: String,
        identity_json: String,
        input_json: String,
    ) -> PolicyFuture<'_, SteerReceiptStatus> {
        if let Some(facts) = self.kept_facts() {
            return Box::pin(async move {
                steers::receipt(
                    self.owner().await?,
                    facts,
                    message_id,
                    identity_json,
                    input_json,
                )
                .await
            });
        }
        Box::pin(async move {
            let raw = |json: &str| {
                serde_json::from_str::<Box<RawValue>>(json).map_err(|error| {
                    nanocode_agent_core::NanocodeError::InvalidRequest(error.to_string())
                })
            };
            let owner = self.owner().await?;
            let status = owner
                .steer_receipt(message_id.clone(), &raw(&input_json)?)
                .await
                .map_err(agent_error)?;
            if status == SteerReceiptStatus::Different && identity_json != input_json {
                let legacy = owner
                    .steer_receipt(message_id, &raw(&identity_json)?)
                    .await
                    .map_err(agent_error)?;
                if legacy != SteerReceiptStatus::Different {
                    return Ok(legacy);
                }
            }
            Ok(status)
        })
    }

    fn accept_steer(
        &self,
        id: String,
        message_id: Option<String>,
        after: u32,
        identity_json: String,
        input_json: String,
    ) -> PolicyFuture<'_, Option<u32>> {
        Box::pin(async move {
            let raw = |json: &str| {
                serde_json::from_str::<Box<RawValue>>(json).map_err(|error| {
                    nanocode_agent_core::NanocodeError::InvalidRequest(error.to_string())
                })
            };
            let input = raw(&input_json)?;
            let Some(message_id) = message_id else {
                return self
                    .owner()
                    .await?
                    .accept_steer(id, after, &input, None)
                    .await
                    .map_err(agent_error);
            };
            let owner = self.owner().await?;
            let accepted = match owner
                .accept_identified_steer(id.clone(), message_id.clone(), after, &input, &input)
                .await
            {
                Err(Error::SteerConflict { .. }) if identity_json != input_json => owner
                    .accept_identified_steer(
                        id.clone(),
                        message_id.clone(),
                        after,
                        &raw(&identity_json)?,
                        &input,
                    )
                    .await
                    .map_err(agent_error)?,
                result => result.map_err(agent_error)?,
            };
            if let Some(facts) = self.kept_facts()
                && facts.reconciles()
                && accepted.is_some()
            {
                steers::write(facts, id, message_id, input, after).await?;
            }
            Ok(accepted)
        })
    }
    fn carry_steers(
        &self,
        id: String,
        steers: Vec<(String, String, String)>,
    ) -> PolicyFuture<'_, Vec<Option<(u32, u32)>>> {
        if let Some(facts) = self.kept_facts() {
            return Box::pin(
                async move { steers::carry(self.owner().await?, facts, id, steers).await },
            );
        }
        Box::pin(async move {
            let raw = |json: &str| {
                serde_json::from_str::<Box<RawValue>>(json).map_err(|error| {
                    nanocode_agent_core::NanocodeError::InvalidRequest(error.to_string())
                })
            };
            let owner = self.owner().await?;
            let mut prepared = Vec::with_capacity(steers.len());
            for (message_id, identity_json, input_json) in steers {
                let input = raw(&input_json)?;
                let mut identity = input.clone();
                if identity_json != input_json {
                    let status = owner
                        .steer_receipt(message_id.clone(), &input)
                        .await
                        .map_err(agent_error)?;
                    if status == SteerReceiptStatus::Different {
                        let legacy = raw(&identity_json)?;
                        if owner
                            .steer_receipt(message_id.clone(), &legacy)
                            .await
                            .map_err(agent_error)?
                            != SteerReceiptStatus::Different
                        {
                            identity = legacy;
                        }
                    }
                }
                prepared.push((message_id, identity, input));
            }
            owner.carry_steers(id, &prepared).await.map_err(agent_error)
        })
    }
    fn retained_steers(&self, id: String) -> PolicyFuture<'_, Vec<ClaudeSteer>> {
        Box::pin(async move {
            let pending = self.pending.take().unwrap_or_default();
            for (message_id, steer) in pending {
                if steer.turn != id {
                    continue;
                }
                let input =
                    serde_json::from_str::<Box<RawValue>>(&steer.input).map_err(|error| {
                        nanocode_agent_core::NanocodeError::InvalidRequest(error.to_string())
                    })?;
                self.owner()
                    .await?
                    .accept_identified_steer(id.clone(), message_id, steer.after, &input, &input)
                    .await
                    .map_err(agent_error)?;
            }
            self.owner()
                .await?
                .retained_steers(id)
                .await
                .and_then(|steers| {
                    steers
                        .into_iter()
                        .map(|steer| {
                            Ok(ClaudeSteer {
                                message_id: steer.state.message_id,
                                index: steer.index,
                                accepted_after_model_call_index: steer
                                    .state
                                    .accepted_after_model_call_index,
                                model_call_index: steer.state.model_call_index,
                                input_json: steer.state.input.json()?.to_owned(),
                            })
                        })
                        .collect()
                })
                .map_err(agent_error)
        })
    }
    fn withdraw_steer(&self, id: String, index: u32) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.owner()
                .await?
                .withdraw_steer(id, index)
                .await
                .map_err(agent_error)
        })
    }
    fn bind_steer(&self, id: String, index: u32, boundary: u32) -> PolicyFuture<'_, ()> {
        if let Some(facts) = self.kept_facts() {
            return Box::pin(async move {
                steers::bind(self.owner().await?, facts, id, index..=index, boundary).await
            });
        }
        Box::pin(async move {
            self.owner()
                .await?
                .bind_steer(id, index, boundary)
                .await
                .map_err(agent_error)
        })
    }
    fn bind_steers(
        &self,
        id: String,
        steers: std::ops::RangeInclusive<u32>,
        boundary: u32,
    ) -> PolicyFuture<'_, ()> {
        if let Some(facts) = self.kept_facts() {
            return Box::pin(async move {
                steers::bind(self.owner().await?, facts, id, steers, boundary).await
            });
        }
        Box::pin(async move {
            self.owner()
                .await?
                .bind_steers(id, steers, boundary)
                .await
                .map_err(agent_error)
        })
    }
    fn compaction_started(&self, id: String, step: String) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            if !self.uses_pages() {
                return Ok(false);
            }
            let operation = self.session().await?.operation(id).await.map_err(agent_error)?;
            Ok(operation.is_some_and(|operation| {
                operation.steps.contains_key(&step)
                    || operation.steps.contains_key(&format!("{step}-server"))
            }))
        })
    }

    fn continuation(&self, id: String) -> PolicyFuture<'_, Option<Value>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = id;
            Box::pin(std::future::ready(Ok(None)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return Ok(None);
            }
            let Some(continuation) = self.continuation_paged(id).await? else {
                return Ok(None);
            };
            match &continuation.pages {
                Some(pages) => format::assemble_cursor(continuation.head, pages)
                    .map(Some)
                    .map_err(agent_error),
                None => Ok(Some(continuation.head)),
            }
        })
    }

    fn continuation_paged(&self, id: String) -> PolicyFuture<'_, Option<ClaudeContinuation>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = id;
            Box::pin(std::future::ready(Ok(None)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return Ok(None);
            }
            let span = nanocode_trace::info_span!(
                target: "nanocode",
                "agent.continuation",
                hydrated = nanocode_trace::field::Empty,
            );
            self.prefetching.settled(&id).instrument(span.clone()).await;
            let Some(value) = self
                .owner()
                .await?
                .continuation(id)
                .instrument(span.clone())
                .await
                .map_err(agent_error)?
            else {
                self.hydrated.take();
                return Ok(None);
            };
            if let Some((key, hydrated, ahead)) = self.hydrated.take()
                && key == value.key()
            {
                span.record("hydrated", if ahead { "ahead" } else { "kept" });
                return Ok(Some(hydrated));
            }
            span.record("hydrated", "read");
            let mut read = HashSet::new();
            let hydrated = self
                .read_continuation(value, &mut read)
                .instrument(span)
                .await?;
            self.stored.put(read);
            Ok(Some(hydrated))
        })
    }

    fn continuation_model(&self, id: String) -> PolicyFuture<'_, Option<String>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = id;
            Box::pin(std::future::ready(Ok(None)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return Ok(None);
            }
            let span = nanocode_trace::info_span!(
                target: "nanocode",
                "agent.continuation",
                hydrated = nanocode_trace::field::Empty,
                model_only = true,
            );
            self.prefetching.settled(&id).instrument(span.clone()).await;
            let Some(value) = self
                .owner()
                .await?
                .continuation(id)
                .instrument(span.clone())
                .await
                .map_err(agent_error)?
            else {
                self.hydrated.take();
                return Ok(None);
            };
            let (key, hydrated) = match self.hydrated.take() {
                Some((key, hydrated, ahead)) if key == value.key() => {
                    span.record("hydrated", if ahead { "ahead" } else { "kept" });
                    (key, hydrated)
                }
                _ => {
                    span.record("hydrated", "read");
                    let mut read = HashSet::new();
                    let key = value.key().to_owned();
                    let hydrated = self
                        .read_continuation(value, &mut read)
                        .instrument(span)
                        .await?;
                    self.stored.put(read);
                    (key, hydrated)
                }
            };
            let model = hydrated.model().map(str::to_owned);
            self.hydrated.put((key, hydrated, false));
            Ok(model)
        })
    }

    fn prefetch_continuation(&self, id: String) -> PolicyFuture<'_, bool> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = id;
            Box::pin(std::future::ready(Ok(false)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return Ok(false);
            }
            let _prefetch = self.prefetching.claim(&id);
            let Some(value) = self
                .owner()
                .await?
                .peek_continuation(id)
                .await
                .map_err(agent_error)?
            else {
                return Ok(false);
            };
            if let Some((key, hydrated, ahead)) = self.hydrated.take()
                && key == value.key()
            {
                self.hydrated.put((key, hydrated, ahead));
                return Ok(true);
            }
            let mut read = HashSet::new();
            let key = value.key().to_owned();
            let hydrated = self.read_continuation(value, &mut read).await?;
            self.stored.put(read);
            self.hydrated.put((key, hydrated, true));
            Ok(true)
        })
    }

    fn prefetch_continuation_ahead(
        &self,
        id: String,
        ahead: BackendFuture<Option<ContinuationAhead>>,
    ) -> PolicyFuture<'_, Prefetched> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = (id, ahead);
            Box::pin(std::future::ready(Ok(Prefetched::Nothing)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            let _prefetch = self.prefetching.claim(&id);
            let ahead = ahead.await;
            let Some(value) = self
                .owner()
                .await?
                .peek_continuation(id.clone())
                .await
                .map_err(agent_error)?
            else {
                return Ok(Prefetched::Nothing);
            };
            if let Some((key, hydrated, kept)) = self.hydrated.take()
                && key == value.key()
            {
                self.hydrated.put((key, hydrated, kept));
                return Ok(Prefetched::Kept);
            }
            // Read ahead from the store: kept only under the key of the
            // continuation the owner holds now, so a stale one is read again.
            if let Some(ahead) = ahead
                && ahead.operation_id() == id
                && ahead.key() == value.key()
            {
                let (key, cursor) = ahead.into_parts();
                self.hydrated
                    .put((key, ClaudeContinuation::whole(cursor), true));
                return Ok(Prefetched::Kept);
            }
            let mut read = HashSet::new();
            let key = value.key().to_owned();
            let hydrated = self.read_continuation(value, &mut read).await?;
            self.stored.put(read);
            self.hydrated.put((key, hydrated, true));
            Ok(Prefetched::Read)
        })
    }

    fn advance_encoded(&self, id: String, state: Box<RawValue>) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let state = EncodedPayload::from_json(Arc::from(state.get()));
            self.owner()
                .await?
                .advance(id, state)
                .await
                .map_err(agent_error)
        })
    }

    fn begin_step_encoded(
        &self,
        id: String,
        step_id: String,
        kind: String,
        input: Box<RawValue>,
    ) -> PolicyFuture<'_, Step> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = input;
            Box::pin(std::future::ready(self.begin_kept(&id, step_id, &kind, None)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return self.begin_kept(&id, step_id, &kind, None);
            }
            let begun = self
                .owner()
                .await?
                .begin_step(id, step_id, kind.clone(), &*input)
                .await;
            self.admitted(begun, &kind).await
        })
    }

    fn commit_writes<'a>(
        &'a self,
        id: String,
        writes: Vec<JournalWrite>,
        begin: Option<BeginRequest<'a>>,
    ) -> PolicyFuture<'a, Option<Step>> {
        #[cfg(nanocode_gates_only)]
        {
            let result = (|| {
                for write in writes {
                    self.keep_write(&id, write)?;
                }
                begin
                    .map(|begin| self.begin_kept(&id, begin.step_id, &begin.kind, None))
                    .transpose()
            })();
            Box::pin(std::future::ready(result))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                for write in writes {
                    self.keep_write(&id, write)?;
                }
                return begin
                    .map(|begin| self.begin_kept(&id, begin.step_id, &begin.kind, None))
                    .transpose();
            }
            let fused = writes.iter().map(owner_write).collect::<Vec<_>>();
            let Some(begin) = begin else {
                if !fused.is_empty() {
                    self.owner()
                        .await?
                        .commit_writes(id, fused)
                        .await
                        .map_err(agent_error)?;
                }
                return Ok(None);
            };
            let BeginRequest {
                step_id,
                kind,
                input,
                wire,
                recovery,
            } = begin;
            let payload = EncodedPayload::from_json(Arc::from(input.get()));
            drop(input);
            let committed = self
                .owner()
                .await?
                .admit_step(
                    id.clone(),
                    fused,
                    step_id.clone(),
                    kind.clone(),
                    payload,
                    recovery,
                )
                .await;
            let begun = match committed {
                Err(error @ nanocode_durability::Error::StepChanged { .. })
                    if let Some(wire) = wire =>
                {
                    if !writes.is_empty() {
                        self.owner()
                            .await?
                            .commit_writes(id.clone(), writes.iter().map(owner_write).collect())
                            .await
                            .map_err(agent_error)?;
                    }
                    let state = self.session().await?.state().await.map_err(agent_error)?;
                    let Some(step) = state
                        .operation(&id)
                        .and_then(|operation| operation.steps.get(&step_id))
                        .filter(|step| step.kind == kind)
                    else {
                        return Err(agent_error(error));
                    };
                    let Some(earlier) = self.earlier_input(wire, &step_id, step).await? else {
                        return Err(agent_error(error));
                    };
                    self.owner()
                        .await?
                        .begin_step(id, step_id, kind.clone(), &*earlier)
                        .await
                }
                begun => begun,
            };
            self.admitted(begun, &kind).await.map(Some)
        })
    }

    fn defer_writes(&self, id: String, writes: Vec<JournalWrite>) -> PolicyFuture<'_, ()> {
        #[cfg(nanocode_gates_only)]
        {
            let result = (|| {
                for write in writes {
                    self.keep_write(&id, write)?;
                }
                Ok(())
            })();
            Box::pin(std::future::ready(result))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                for write in writes {
                    self.keep_write(&id, write)?;
                }
                return Ok(());
            }
            for write in &writes {
                match owner_write(write) {
                    OwnerWrite::Advance { continuation } => {
                        self.owner()
                            .await?
                            .advance_deferred(id.clone(), continuation)
                            .await
                    }
                    OwnerWrite::CompleteStep { step_id, output } => {
                        self.owner()
                            .await?
                            .complete_step_deferred_encoded(id.clone(), step_id, output)
                            .await
                    }
                    OwnerWrite::BeginStep { .. } => Err(nanocode_durability::Error::InvalidState(
                        "a deferred journal write cannot begin a step".to_owned(),
                    )),
                }
                .map_err(agent_error)?;
            }
            Ok(())
        })
    }

    fn advance(&self, id: String, state: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.owner()
                .await?
                .advance(id, payload(&state)?)
                .await
                .map_err(agent_error)
        })
    }

    fn begin_step(
        &self,
        id: String,
        step_id: String,
        kind: String,
        input: Value,
    ) -> PolicyFuture<'_, Step> {
        #[cfg(nanocode_gates_only)]
        {
            Box::pin(std::future::ready(
                self.begin_kept(&id, step_id, &kind, Some(input)),
            ))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return self.begin_kept(&id, step_id, &kind, Some(input));
            }
            let begun = self
                .owner()
                .await?
                .begin_step(id, step_id, kind.clone(), &input)
                .await;
            self.admitted(begun, &kind).await
        })
    }

    fn complete_step(&self, id: String, step_id: String, output: Value) -> PolicyFuture<'_, ()> {
        #[cfg(nanocode_gates_only)]
        {
            let result = serde_json::value::to_raw_value(&output)
                .map_err(|error| agent_error(nanocode_durability::Error::InvalidPayload(error)))
                .map(|output| self.complete_kept(&id, step_id, Arc::from(output)));
            Box::pin(std::future::ready(result))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                let output = serde_json::value::to_raw_value(&output).map_err(|error| {
                    agent_error(nanocode_durability::Error::InvalidPayload(error))
                })?;
                self.complete_kept(&id, step_id, Arc::from(output));
                return Ok(());
            }
            self.owner()
                .await?
                .complete_step(id, step_id, &output)
                .await
                .map_err(agent_error)
        })
    }

    fn complete(&self, id: String, checkpoint: Value, output: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.forget_kept(&id);
            if self.kept_facts().is_some() {
                steers::consume(self.owner().await?, &id).await?;
            }
            self.owner()
                .await?
                .complete(id, payload(&checkpoint)?, &output)
                .await
                .map_err(agent_error)
        })
    }

    fn fail(&self, id: String, checkpoint: Value, error: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.forget_kept(&id);
            self.owner()
                .await?
                .fail(id, payload(&checkpoint)?, error)
                .await
                .map_err(agent_error)
        })
    }

    fn fail_attempt(&self, id: String, _checkpoint: Value, error: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.owner()
                .await?
                .fail_attempt(id, error)
                .await
                .map_err(agent_error)
        })
    }

    fn cancel(&self, id: String, checkpoint: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.forget_kept(&id);
            self.owner()
                .await?
                .cancel(id, Some(payload(&checkpoint)?))
                .await
                .map_err(agent_error)
        })
    }

    fn pages_messages(&self) -> bool {
        self.uses_pages()
    }

    fn journals_continuation(&self) -> bool {
        self.uses_pages()
    }

    fn passed(&self, id: &str, round: u32) {
        if self.uses_pages() {
            return;
        }
        let passed = |step: &str| {
            step.strip_prefix("tool-")
                .and_then(|step| step.split_once('-'))
                .and_then(|(index, _)| index.parse::<u32>().ok())
                .is_some_and(|index| index < round)
        };
        self.kept.update(|kept| {
            kept.retain(|(operation, step), kept| {
                operation != id || matches!(kept, KeptStep::Notice(_)) || !passed(step)
            });
        });
    }

    fn resumed(&self, id: &str) -> Option<u32> {
        let (turn, calls) = self.resumes.take()?;
        if turn == id {
            return Some(calls);
        }
        self.resumes.put((turn, calls));
        None
    }

    fn take_stored_records(&self) -> Option<HashSet<String>> {
        self.stored.take()
    }

    fn restored_conversation(&self) -> PolicyFuture<'_, Option<ClaudeContinuation>> {
        #[cfg(nanocode_gates_only)]
        {
            Box::pin(std::future::ready(Ok(None)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return Ok(None);
            }
            let Some(stored) = self.deferred.clone() else {
                return Ok(None);
            };
            let mut read = self.stored.take().unwrap_or_default();
            let known = read.len();
            let lazy = if crate::sim::mutated(crate::sim::Mutation::FirstTurnRehydratesConversation)
            {
                format::Lazy::Whole
            } else if crate::formats::writes(crate::formats::CODE_CALL_PAGES) {
                format::Lazy::History
            } else {
                format::Lazy::Compacted
            };
            let form = if self.session().await?.memory_budget().is_bounded()
                && lazy != format::Lazy::Whole
            {
                format::Messages::Referenced
            } else {
                format::Messages::Loaded
            };
            let hydrated = format::hydrate_paged(
                PayloadReader::from(self.owner().await?),
                stored,
                &mut read,
                lazy,
                form,
            )
            .await;
            let keys = read.len().saturating_sub(known) as u64;
            self.stored.put(read);
            let (head, pages) = hydrated.map_err(agent_error)?;
            crate::sim::loaded(
                keys,
                pages
                    .as_ref()
                    .map_or(0, format::HydratedConversation::loaded_bytes),
            );
            Ok(Some(ClaudeContinuation {
                head,
                pages: pages.map(format::HydratedConversation::into_pages),
            }))
        })
    }

    fn load_sequence(
        &self,
        sequence: nanocode_durability::Sequence,
    ) -> PolicyFuture<'_, Vec<EncodedPayload>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = sequence;
            Box::pin(std::future::ready(Ok(Vec::new())))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return Ok(Vec::new());
            }
            nanocode_durability::load_sequence_payloads(
                PayloadReader::from(self.owner().await?),
                sequence,
                &mut HashSet::new(),
            )
            .await
            .map_err(agent_error)
        })
    }

    fn sequence_references(
        &self,
        sequence: nanocode_durability::Sequence,
        from: usize,
    ) -> PolicyFuture<'_, Vec<EncodedPayload>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = (sequence, from);
            Box::pin(std::future::ready(Ok(Vec::new())))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return Ok(Vec::new());
            }
            let mut read = HashSet::new();
            let references = nanocode_durability::sequence_references_from(
                PayloadReader::from(self.owner().await?),
                sequence,
                from,
                &mut read,
            )
            .await
            .map_err(agent_error)?;
            let referenced = references
                .iter()
                .map(EncodedPayload::key)
                .collect::<HashSet<_>>();
            let pages = read
                .iter()
                .filter(|key| !referenced.contains(key.as_str()))
                .count();
            crate::sim::loaded(pages as u64, 0);
            Ok(references)
        })
    }

    fn load_records(&self, records: Vec<EncodedPayload>) -> PolicyFuture<'_, Vec<EncodedPayload>> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = records;
            Box::pin(std::future::ready(Ok(Vec::new())))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return Ok(Vec::new());
            }
            PayloadReader::from(self.owner().await?)
                .take_payloads(records)
                .await
                .map_err(agent_error)
        })
    }

    fn memory_budget(&self) -> Option<nanocode_sync::Budget> {
        self.durable
            .ready()
            .filter(|_| self.uses_pages())
            .map(|(session, _)| session.memory_budget())
    }

    fn pool(&self, payload: EncodedPayload) -> PolicyFuture<'_, bool> {
        #[cfg(nanocode_gates_only)]
        {
            let _ = payload;
            Box::pin(std::future::ready(Ok(false)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            self.session()
                .await?
                .pool(payload)
                .await
                .map_err(agent_error)?;
            Ok(true)
        })
    }

    fn settle_encoded(
        &self,
        id: String,
        checkpoint: EncodedState,
        settlement: Settlement,
    ) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let checkpoint = EncodedPayload::from_json(Arc::from(checkpoint.json.get()))
                .with_payloads(checkpoint.records);
            if !matches!(settlement, Settlement::FailAttempt(_)) {
                self.forget_kept(&id);
            }
            if matches!(settlement, Settlement::Complete(_)) && self.kept_facts().is_some() {
                steers::consume(self.owner().await?, &id).await?;
            }
            match settlement {
                Settlement::Complete(output) => {
                    self.owner().await?.complete(id, checkpoint, &*output).await
                }
                Settlement::Fail(error) => self.owner().await?.fail(id, checkpoint, error).await,
                Settlement::FailAttempt(error) => self.owner().await?.fail_attempt(id, error).await,
                Settlement::Cancel => self.owner().await?.cancel(id, Some(checkpoint)).await,
            }
            .map_err(agent_error)
        })
    }

    fn cancel_unstarted(&self, id: String) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            if self.kept_any(&id) {
                return Ok(false);
            }
            match self.owner().await?.cancel(id, None).await {
                Ok(()) => Ok(true),
                Err(nanocode_durability::Error::CancellationCheckpointRequired { .. }) => Ok(false),
                Err(error) => Err(agent_error(error)),
            }
        })
    }

    fn release(&self, id: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            match self.durable.opened() {
                Some(owner) => owner.release_claim(id).await.map_err(agent_error),
                None => Ok(()),
            }
        })
    }

    fn shutdown(&self) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            if let Some(facts) = &self.facts {
                facts.close().await?;
            }
            match self.durable.opened() {
                Some(owner) => owner.shutdown().await.map_err(agent_error),
                None => Ok(()),
            }
        })
    }

    fn snapshot_due(&self, gates: u64, bytes: u64) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            match &self.facts {
                Some(facts) => facts.snapshot_due(gates, bytes).await,
                None => Ok(false),
            }
        })
    }

    fn snapshot(&self) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            match &self.facts {
                Some(facts) => facts.snapshot().await,
                None => Ok(false),
            }
        })
    }

    fn developer_notices(&self, id: String) -> PolicyFuture<'_, Vec<(String, String)>> {
        #[cfg(nanocode_gates_only)]
        {
            Box::pin(std::future::ready(self.kept_notices(&id)))
        }
        #[cfg(not(nanocode_gates_only))]
        Box::pin(async move {
            if !self.uses_pages() {
                return self.kept_notices(&id);
            }
            let operation = if crate::sim::mutated(crate::sim::Mutation::FirstTurnRestoresHistory) {
                let state = self.session().await?.state().await.map_err(agent_error)?;
                state.operation(&id).cloned()
            } else {
                self.session()
                    .await?
                    .operation(id.clone())
                    .await
                    .map_err(agent_error)?
            };
            let operation = operation.ok_or_else(|| {
                nanocode_agent_core::NanocodeError::InvalidCheckpoint(
                    "Claude notice operation is missing".into(),
                )
            })?;
            let mut notices = Vec::new();
            for (step_id, step) in &operation.steps {
                if step.kind != "developer_notice" {
                    continue;
                }
                let notice = self
                    .owner()
                    .await?
                    .load_payload(step.input.clone())
                    .await
                    .map_err(agent_error)?
                    .decode()
                    .map_err(agent_error)?;
                if matches!(step.status, nanocode_durability::StepStatus::EffectPending) {
                    self.owner()
                        .await?
                        .complete_step(id.clone(), step_id.clone(), &Value::Null)
                        .await
                        .map_err(agent_error)?;
                }
                notices.push(notice);
            }
            Ok(notices)
        })
    }

    fn checkpoint(&self, state: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.owner()
                .await?
                .commit_checkpoint(payload(&state)?)
                .await
                .map_err(agent_error)
        })
    }
}

async fn hydrate(
    reader: PayloadReader<'_>,
    checkpoint: Value,
    read: &mut HashSet<String>,
) -> AgentResult<Value> {
    format::hydrate_snapshot(reader, checkpoint, read)
        .await
        .map_err(agent_error)
}

fn owner_write(write: &JournalWrite) -> OwnerWrite {
    match write {
        JournalWrite::Advance(state) => OwnerWrite::Advance {
            continuation: EncodedPayload::from_json(Arc::from(state.json.get()))
                .with_payloads(state.records.clone()),
        },
        JournalWrite::Complete {
            step_id,
            output,
            records,
        } => OwnerWrite::CompleteStep {
            step_id: step_id.clone(),
            output: EncodedPayload::from_json(Arc::from(output.get()))
                .with_payloads(records.clone()),
        },
    }
}

impl ClaudeExecution {
    fn begin_kept(
        &self,
        id: &str,
        step_id: String,
        kind: &str,
        input: Option<Value>,
    ) -> AgentResult<Step> {
        let key = (id.to_owned(), step_id);
        let notice = input.filter(|_| kind == "developer_notice").map(Arc::new);
        let kept = self.kept.update(|kept| {
            let found = kept.get(&key).cloned();
            if found.is_none() {
                match &notice {
                    Some(notice) => {
                        kept.insert(key.clone(), KeptStep::Notice(Arc::clone(notice)));
                    }
                    None if kind == "tool" => {
                        kept.insert(key.clone(), KeptStep::Begun(Arc::from(kind)));
                    }
                    None => {}
                }
            }
            found
        });
        match kept {
            None | Some(KeptStep::Notice(_)) => Ok(Step::Execute),
            Some(KeptStep::Begun(begun)) if *begun == *kind => Ok(Step::Interrupted),
            Some(KeptStep::Begun(begun)) => {
                Err(agent_error(nanocode_durability::Error::InvalidState(
                    format!("step `{}` began as {begun} and again as {kind}", key.1),
                )))
            }
            Some(KeptStep::Completed(output)) => serde_json::from_str(output.get())
                .map(Step::Replay)
                .map_err(|error| agent_error(nanocode_durability::Error::InvalidPayload(error))),
        }
    }

    fn complete_kept(&self, id: &str, step_id: String, output: Arc<RawValue>) {
        let key = (id.to_owned(), step_id);
        self.kept.update(|kept| {
            if !matches!(kept.get(&key), Some(KeptStep::Notice(_))) {
                kept.insert(key.clone(), KeptStep::Completed(Arc::clone(&output)));
            }
        });
    }

    fn keep_write(&self, id: &str, write: JournalWrite) -> AgentResult<()> {
        match write {
            JournalWrite::Complete {
                step_id, output, ..
            } => {
                self.complete_kept(id, step_id, Arc::from(output));
                Ok(())
            }
            JournalWrite::Advance(_) => Err(agent_error(nanocode_durability::Error::InvalidState(
                "a facts-only Claude execution holds its continuation in memory".to_owned(),
            ))),
        }
    }

    fn kept_any(&self, id: &str) -> bool {
        self.kept
            .update(|kept| kept.iter().any(|((operation, _), _)| operation == id))
    }

    fn forget_kept(&self, id: &str) {
        if self.kept_any(id) {
            self.kept
                .update(|kept| kept.retain(|(operation, _), _| operation != id));
        }
    }

    fn kept_notices(&self, id: &str) -> AgentResult<Vec<(String, String)>> {
        let mut notices = self.kept.update(|kept| {
            kept.iter()
                .filter(|((operation, _), _)| operation == id)
                .filter_map(|((_, step), kept)| match kept {
                    KeptStep::Notice(notice) => Some((step.clone(), Arc::clone(notice))),
                    _ => None,
                })
                .collect::<Vec<_>>()
        });
        nanocode_sync::sort::insertion_by(&mut notices, |(left, _), (right, _)| left.cmp(right));
        notices
            .into_iter()
            .map(|(_, notice)| {
                serde_json::from_value((*notice).clone())
                    .map_err(|error| agent_error(nanocode_durability::Error::InvalidPayload(error)))
            })
            .collect()
    }

    async fn earlier_input(
        &self,
        wire: &PreparedWire,
        step_id: &str,
        step: &StepState,
    ) -> AgentResult<Option<Box<RawValue>>> {
        let resolved;
        let wire = if wire.planned() {
            resolved = wire
                .resolved()
                .await
                .map_err(crate::agent::provider_error)?;
            &resolved
        } else {
            wire
        };
        let recorded = self
            .owner()
            .await?
            .load_payload(step.input.clone())
            .await
            .map_err(agent_error)?;
        let recorded = recorded.json().map_err(agent_error)?;
        if matches!(step.status, StepStatus::Completed(_)) {
            if !wire.same_conversation(recorded) {
                return Ok(None);
            }
            nanocode_trace::warn!(
                target: "nanocode_claude",
                step_id,
                "replaying a completed model step whose tools or system prompt changed since it was recorded"
            );
            nanocode_trace::event!(
                target: "nc_metrics",
                nanocode_trace::Level::INFO,
                { monotonic_counter.nc.claude.steps_replayed_across_prefix = 1_u64 }
            );
        } else {
            nanocode_trace::warn!(
                target: "nanocode_claude",
                step_id,
                "sending again a model step that recorded no result although its request changed since it was recorded"
            );
            nanocode_trace::event!(
                target: "nc_metrics",
                nanocode_trace::Level::INFO,
                { monotonic_counter.nc.claude.steps_rerun_across_request = 1_u64 }
            );
        }
        RawValue::from_string(recorded.to_owned())
            .map(Some)
            .map_err(|error| agent_error(nanocode_durability::Error::InvalidPayload(error)))
    }

    async fn admitted(
        &self,
        begun: nanocode_durability::Result<BeginStep>,
        kind: &str,
    ) -> AgentResult<Step> {
        match begun.map_err(agent_error)? {
            BeginStep::Execute => Ok(Step::Execute),
            BeginStep::Interrupted if kind == "tool" => Ok(Step::Interrupted),
            BeginStep::Interrupted => Ok(Step::Execute),
            BeginStep::Replay(value) if kind == "model" || kind == "model_call" => {
                format::hydrate_receipt(
                    PayloadReader::from(self.owner().await?),
                    value.decode().map_err(agent_error)?,
                )
                .await
                .map(Step::Replay)
                .map_err(agent_error)
            }
            BeginStep::Replay(value) => Ok(Step::Replay(value.decode().map_err(agent_error)?)),
        }
    }
}

fn payload(value: &Value) -> AgentResult<EncodedPayload> {
    EncodedPayload::encode(value).map_err(agent_error)
}

fn map_admission(admission: Admission<Value, Value>) -> ClaudeAdmission {
    match admission {
        Admission::Accepted => ClaudeAdmission::Execute,
        Admission::Pending => ClaudeAdmission::Resume,
        Admission::Completed { checkpoint, output } => ClaudeAdmission::Completed {
            checkpoint: checkpoint.unwrap_or(Value::Null),
            output,
        },
        Admission::Failed { checkpoint, error } => ClaudeAdmission::Failed { checkpoint, error },
        Admission::Cancelled => ClaudeAdmission::Cancelled,
    }
}
