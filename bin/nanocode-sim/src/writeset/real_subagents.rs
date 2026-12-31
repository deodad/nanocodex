use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode_durability_core::{
    BlockRef, Decision, EffectResult, Fact, FactLog, Input, InputKind, Intent, IntentTarget,
    Marker, ModelOut, Outcome, StoreError, StoreFuture, StoredFact, TurnStatus, Value,
};
use nanocode_gatelog::{
    AtRisk, Block, ChunkKey, ChunkSink, Codec, Content, Encoded, Entry, GateError, GateStore, Hash,
    Head, InputClass, LiveSink, MemoryGates, Session, ThinkingRetention, Tip,
};
use nanocode::{
    Claude, ClaudeClient, DurableAgentExt,
    claude::{
        ClaudeTools,
        durability::ClaudeExtract,
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
};
use nanocode_backend_codex::durability::CodexExtract;
use nanocode_gates::{Decided, Extract, GateConfig, GateFacts, Messages, Policy, Tools, Window};
use nanocode_subagents::facts::{self, Calls, ChildOf, Recovered, SEND, SPAWN, Tree, Use};
use nanocode_subagents::sim::Mutation as Crate;
use nanocode_tool_host::effects::{EffectClass, Recovered as Recovery};
use nanocode_tool_host::embedded::HostFuture;
use serde_json::{json, value::RawValue};

use super::{Invariant, Run, workload::Workload};

mod gemini;
mod mixed;
use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::Rng,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    MessageUnkeyed,
    SpawnUnprobed,
    TreeFromResults,
    TurnUnlogged,
    ChildUnkeyed,
    ReopenRestarts,
    ReopenForgetsSends,
    ProbeSkipped,
    ChildInMemory,
    SettledUnsubmitted,
    CodexChildInMemory,
    ReopenPending,
    MessageIdsReused,
    ModelUnrestored,
    RedeliveryRenumbered,
    BatchSpawnUnlogged,
    ForkSpawnUnlogged,
    BatchIdsRandom,
    SpawnsUnread,
    GeminiForkIdMinted,
    GeminiResultFormatted,
    ListingResumes,
    ReopenByNumber,
    UnlistedUsesDropped,
    ChildrenExtractDefault,
    FamilyResolvePinsBound,
    FamilyDescribedBypassesReplace,
    FamilyResolveRereadsLive,
    FamilyResolveLocksBeforeOpen,
    FamilyBindMutatesInsideCas,
    CompactionReadAsModelOut,
    RefusedSendReplayed,
    MessageThreadsSkipped,
}

pub const ALL: [Mutation; 33] = [
    Mutation::MessageUnkeyed,
    Mutation::SpawnUnprobed,
    Mutation::TreeFromResults,
    Mutation::TurnUnlogged,
    Mutation::ChildUnkeyed,
    Mutation::ReopenRestarts,
    Mutation::ReopenForgetsSends,
    Mutation::ProbeSkipped,
    Mutation::ChildInMemory,
    Mutation::SettledUnsubmitted,
    Mutation::CodexChildInMemory,
    Mutation::ReopenPending,
    Mutation::MessageIdsReused,
    Mutation::ModelUnrestored,
    Mutation::RedeliveryRenumbered,
    Mutation::BatchSpawnUnlogged,
    Mutation::ForkSpawnUnlogged,
    Mutation::BatchIdsRandom,
    Mutation::SpawnsUnread,
    Mutation::GeminiForkIdMinted,
    Mutation::GeminiResultFormatted,
    Mutation::ListingResumes,
    Mutation::ReopenByNumber,
    Mutation::UnlistedUsesDropped,
    Mutation::ChildrenExtractDefault,
    Mutation::FamilyResolvePinsBound,
    Mutation::FamilyDescribedBypassesReplace,
    Mutation::FamilyResolveRereadsLive,
    Mutation::FamilyResolveLocksBeforeOpen,
    Mutation::FamilyBindMutatesInsideCas,
    Mutation::CompactionReadAsModelOut,
    Mutation::RefusedSendReplayed,
    Mutation::MessageThreadsSkipped,
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::MessageUnkeyed => "subagents_message_unkeyed",
            Self::SpawnUnprobed => "subagents_spawn_unprobed",
            Self::TreeFromResults => "subagents_tree_from_results",
            Self::TurnUnlogged => "subagents_turn_unlogged",
            Self::ChildUnkeyed => "subagents_child_unkeyed",
            Self::ReopenRestarts => "subagents_reopen_restarts",
            Self::ReopenForgetsSends => "subagents_reopen_forgets_sends",
            Self::ProbeSkipped => "subagents_probe_skipped",
            Self::ChildInMemory => "subagents_child_in_memory",
            Self::SettledUnsubmitted => "subagents_settled_unsubmitted",
            Self::CodexChildInMemory => "subagents_codex_child_in_memory",
            Self::ReopenPending => "subagents_reopen_pending",
            Self::MessageIdsReused => "subagents_message_ids_reused",
            Self::ModelUnrestored => "subagents_model_unrestored",
            Self::RedeliveryRenumbered => "subagents_redelivery_renumbered",
            Self::BatchSpawnUnlogged => "subagents_batch_spawn_unlogged",
            Self::ForkSpawnUnlogged => "subagents_fork_spawn_unlogged",
            Self::BatchIdsRandom => "subagents_batch_ids_random",
            Self::SpawnsUnread => "subagents_spawns_unread",
            Self::GeminiForkIdMinted => "subagents_gemini_fork_id_minted",
            Self::GeminiResultFormatted => "subagents_gemini_result_formatted",
            Self::ListingResumes => "subagents_listing_resumes",
            Self::ReopenByNumber => "subagents_reopen_by_number",
            Self::UnlistedUsesDropped => "subagents_unlisted_uses_dropped",
            Self::ChildrenExtractDefault => "subagents_children_extract_default",
            Self::FamilyResolvePinsBound => "subagents_family_resolve_pins_bound",
            Self::FamilyDescribedBypassesReplace => "subagents_family_described_bypasses_replace",
            Self::FamilyResolveRereadsLive => "subagents_family_resolve_rereads_live",
            Self::FamilyResolveLocksBeforeOpen => "subagents_family_resolve_locks_before_open",
            Self::FamilyBindMutatesInsideCas => "subagents_family_bind_mutates_inside_cas",
            Self::CompactionReadAsModelOut => "subagents_compaction_read_as_model_out",
            Self::RefusedSendReplayed => "subagents_refused_send_replayed",
            Self::MessageThreadsSkipped => "subagents_message_threads_skipped",
        }
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::MessageUnkeyed => Invariant::D3,
            Self::SpawnUnprobed => Invariant::D3,
            Self::TreeFromResults
            | Self::UnlistedUsesDropped
            | Self::ChildrenExtractDefault
            | Self::FamilyResolvePinsBound
            | Self::FamilyDescribedBypassesReplace
            | Self::FamilyResolveRereadsLive
            | Self::FamilyResolveLocksBeforeOpen
            | Self::FamilyBindMutatesInsideCas
            | Self::CompactionReadAsModelOut
            | Self::RefusedSendReplayed
            | Self::MessageThreadsSkipped => Invariant::D1,
            Self::TurnUnlogged => Invariant::D1,
            Self::ChildUnkeyed => Invariant::D1,
            Self::ReopenRestarts | Self::ListingResumes | Self::ReopenByNumber => Invariant::D3,
            Self::ReopenForgetsSends => Invariant::D2,
            Self::ProbeSkipped => Invariant::D6,
            Self::ChildInMemory | Self::CodexChildInMemory => Invariant::D1,
            Self::SettledUnsubmitted => Invariant::D1,
            Self::BatchSpawnUnlogged
            | Self::ForkSpawnUnlogged
            | Self::BatchIdsRandom
            | Self::SpawnsUnread
            | Self::GeminiForkIdMinted
            | Self::GeminiResultFormatted => Invariant::D1,
            Self::ReopenPending
            | Self::MessageIdsReused
            | Self::ModelUnrestored
            | Self::RedeliveryRenumbered => Invariant::D5,
        }
    }

    const fn crate_mutation(self) -> Crate {
        match self {
            Self::MessageUnkeyed => Crate::FactsMessageUnkeyed,
            Self::SpawnUnprobed => Crate::FactsSpawnUnprobed,
            Self::TreeFromResults => Crate::FactsTreeFromResults,
            Self::TurnUnlogged => Crate::FactsTurnUnlogged,
            Self::ChildUnkeyed => Crate::FactsChildUnkeyed,
            Self::ReopenRestarts => Crate::FactsReopenRestarts,
            Self::ReopenForgetsSends => Crate::FactsReopenForgetsSends,
            Self::ProbeSkipped => Crate::FactsProbeSkipped,
            Self::SettledUnsubmitted => Crate::FactsSettledUnsubmitted,
            Self::ReopenPending => Crate::FactsReopenPending,
            Self::MessageIdsReused => Crate::FactsMessageIdsReused,
            Self::RedeliveryRenumbered => Crate::FactsRedeliveryRenumbered,
            Self::BatchSpawnUnlogged => Crate::FactsBatchSpawnUnlogged,
            Self::ForkSpawnUnlogged => Crate::FactsForkSpawnUnlogged,
            Self::BatchIdsRandom => Crate::FactsSpawnIdsRandom,
            Self::SpawnsUnread => Crate::FactsSpawnsUnread,
            Self::ListingResumes => Crate::FactsListingResumes,
            Self::ReopenByNumber => Crate::FactsReopenByNumber,
            Self::CompactionReadAsModelOut => Crate::FactsCompactionReadAsModelOut,
            Self::RefusedSendReplayed => Crate::FactsRefusedSendReplayed,
            Self::MessageThreadsSkipped => Crate::FactsMessageThreadsSkipped,
            Self::ChildInMemory
            | Self::CodexChildInMemory
            | Self::UnlistedUsesDropped
            | Self::ChildrenExtractDefault
            | Self::FamilyResolvePinsBound
            | Self::FamilyDescribedBypassesReplace
            | Self::FamilyResolveRereadsLive
            | Self::FamilyResolveLocksBeforeOpen
            | Self::FamilyBindMutatesInsideCas
            | Self::ModelUnrestored
            | Self::GeminiForkIdMinted
            | Self::GeminiResultFormatted => Crate::None,
        }
    }

    const fn antigravity(self) -> nanocode_backend_antigravity::sim::Mutation {
        match self {
            Self::GeminiForkIdMinted => nanocode_backend_antigravity::sim::Mutation::ForkIdMinted,
            Self::GeminiResultFormatted => {
                nanocode_backend_antigravity::sim::Mutation::FactsResultFormatted
            }
            _ => nanocode_backend_antigravity::sim::Mutation::None,
        }
    }

    const fn gates(self) -> nanocode_agent::gate_log_sim::Mutation {
        match self {
            Self::UnlistedUsesDropped => nanocode_agent::gate_log_sim::Mutation::UnlistedUsesDropped,
            Self::ChildrenExtractDefault => {
                nanocode_agent::gate_log_sim::Mutation::ChildrenExtractDefault
            }
            _ => nanocode_agent::gate_log_sim::Mutation::None,
        }
    }

    const fn claude(self) -> nanocode::claude::sim::Mutation {
        match self {
            Self::ChildInMemory => nanocode::claude::sim::Mutation::FactsChildInMemory,
            Self::ModelUnrestored => nanocode::claude::sim::Mutation::FactsModelUnrestored,
            _ => nanocode::claude::sim::Mutation::None,
        }
    }

    const fn codex(self) -> nanocode_backend_codex::sim::Mutation {
        match self {
            Self::ChildInMemory | Self::CodexChildInMemory => {
                nanocode_backend_codex::sim::Mutation::FactsChildInMemory
            }
            Self::ModelUnrestored => nanocode_backend_codex::sim::Mutation::FactsModelUnrestored,
            _ => nanocode_backend_codex::sim::Mutation::None,
        }
    }
}

pub const COVERAGE: &[&str] = &[
    "subagents_live_listed",
    "subagents_crash_before_gate",
    "subagents_crash_after_gate",
    "subagents_spawn_started",
    "subagents_spawn_redispatched",
    "subagents_child_restarted",
    "subagents_child_resumed",
    "subagents_send_delivered",
    "subagents_send_redelivered",
    "subagents_nested",
    "subagents_live",
    "subagents_crash_after_child_gate",
    "subagents_live_crashed",
    "subagents_live_reopened_started",
    "subagents_live_redelivered",
    "subagents_live_crash_after_reply",
    "subagents_message_to_root",
    "subagents_message_to_sibling",
    "subagents_message_to_nested",
    "subagents_message_to_parent",
    "subagents_message_folded",
    "subagents_crash_child_absent",
    "subagents_live_settled_output",
    "subagents_live_request_identical",
    "subagents_live_resumed_history_identical",
    "subagents_live_codex",
    "subagents_live_gemini",
    "subagents_live_gemini_request_identical",
    "subagents_live_gemini_resumed_history_identical",
    "subagents_live_codex_request_identical",
    "subagents_live_resumed_regrouped",
    "subagents_live_resumed_renumbered",
    "subagents_live_reopened_other_model",
    "subagents_live_codex_resumed_history_identical",
    "subagents_live_crash_before_child_gate",
    "subagents_live_crash_between_deliveries",
    "subagents_live_crash_between_sends",
    "subagents_live_sends_added",
    "subagents_live_later_sends",
    "subagents_live_crash_after_child_closed",
    "subagents_live_crash_after_children_closed",
    "subagents_live_batch",
    "subagents_live_batch_observed",
    "subagents_live_single",
    "subagents_live_fork",
    "subagents_live_fork_restored",
    "subagents_live_fork_unrecorded",
    "subagents_live_crash_before_spawn_record",
    "subagents_live_crash_after_spawn_record",
    "subagents_compacted_reopened",
    "subagents_mixed_family_extract",
    "subagents_refused_send_reopen",
    "subagents_in_reply_to_reopen",
    "subagents_compacted_in_reply_to_reopen",
];

const SCOPE: &str = "write-set-subagents";
const ROOT: &str = "0190f5a2-7c1e-7000-8000-00000005ab7e";
const ROOT_TURN: &str = "root-turn";
const CHILDREN: (u64, u64) = (1, 3);
const SENDS: (u64, u64) = (0, 3);
const TELLS: (u64, u64) = (0, 2);
const SYNC_PPM: u64 = 500_000;
const NESTED_PPM: u64 = 500_000;
const LATE_PPM: u64 = 500_000;
const CHILD_CRASH_PPM: u64 = 750_000;
const START_CRASH_PPM: u64 = 750_000;
const ABSENT_PPM: u64 = 500_000;
const AFTER_PPM: u64 = 500_000;
const SEEN_TURNS: u64 = 8;
const EPOCH_LIMIT: Duration = Duration::from_secs(600);

type Local<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + 'a>>;

#[derive(Clone)]
struct Agent {
    state: String,
    parent: String,
    call: String,
    id: u64,
    sync: bool,
    late: bool,
    spawns: Vec<usize>,
}

#[derive(Clone)]
struct Send {
    call: String,
    to: usize,
    sync: bool,
    after: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Peer {
    Root,
    Agent(usize),
}

#[derive(Clone)]
struct Tell {
    call: String,
    from: usize,
    to: Peer,
    sync: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    Call,
    Batch,
    Observed,
    Single,
}

#[derive(Clone)]
struct Plan {
    agents: Vec<Agent>,
    roots: Vec<usize>,
    sends: Vec<Send>,
    tells: Vec<Tell>,
    arm: Arm,
    fork: Option<Agent>,
    listed: bool,
}

fn plan(rng: &mut Rng) -> Plan {
    let mut agents = Vec::new();
    let mut roots = Vec::new();
    for at in 0..rng.range(CHILDREN.0, CHILDREN.1) {
        let call = format!("spawn-{at}");
        roots.push(agents.len());
        agents.push(Agent {
            state: facts::child_state(ROOT, &call),
            parent: ROOT.to_owned(),
            call,
            id: agents.len() as u64 + 1,
            sync: rng.chance(SYNC_PPM),
            late: rng.chance(LATE_PPM),
            spawns: Vec::new(),
        });
    }
    if rng.chance(NESTED_PPM) {
        let parent = agents[0].state.clone();
        let call = "nested-0".to_owned();
        let at = agents.len();
        agents.push(Agent {
            state: facts::child_state(&parent, &call),
            parent,
            call,
            id: at as u64 + 1,
            sync: rng.chance(SYNC_PPM),
            late: false,
            spawns: Vec::new(),
        });
        agents[0].spawns.push(at);
    }
    let sends = (0..rng.range(SENDS.0, SENDS.1))
        .map(|at| Send {
            call: format!("send-{at}"),
            to: roots[rng.pick(roots.len())],
            sync: rng.chance(SYNC_PPM),
            after: at > 0 && rng.chance(AFTER_PPM),
        })
        .collect();
    let mut tells = Vec::new();
    for from in 0..agents.len() {
        let mut peers = vec![Peer::Root];
        peers.extend(agents[from].spawns.iter().map(|&at| Peer::Agent(at)));
        peers.extend(
            agents
                .iter()
                .position(|agent| agent.state == agents[from].parent)
                .map(Peer::Agent),
        );
        if let Some(rank) = roots.iter().position(|&at| at == from) {
            peers.extend(roots[..rank].iter().map(|&at| Peer::Agent(at)));
        }
        for _ in 0..rng.range(TELLS.0, TELLS.1) {
            tells.push(Tell {
                call: format!("tell-{}", tells.len()),
                from,
                to: peers[rng.pick(peers.len())],
                sync: rng.chance(SYNC_PPM),
            });
        }
    }
    Plan {
        agents,
        roots,
        sends,
        tells,
        arm: Arm::Call,
        fork: None,
        listed: true,
    }
}

struct Effects;

impl Tools for Effects {
    fn effect(&self, _tool: &str) -> EffectClass {
        EffectClass::External
    }

    fn recover<'a>(
        &'a self,
        _tool: &'a str,
        _key: &'a nanocode_gatelog::Key,
    ) -> HostFuture<'a, Result<Recovery, String>> {
        Box::pin(async { Ok(Recovery::NotDispatched) })
    }
}

struct Tips(Arc<MemoryGates>);

impl facts::Probe for Tips {
    fn holds<'a>(&'a self, state: &'a str) -> StoreFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move { Ok(self.0.tip(&Session::new(state)).await?.is_some()) })
    }
}

struct Uses(Messages);

impl Calls for Uses {
    fn uses(&self, response: &RawValue) -> Result<Vec<Use>, String> {
        let blocks = self.0.blocks(response)?.blocks;
        Ok((0..blocks.len())
            .filter_map(|at| {
                let Block::ToolUse { id, input, .. } = &blocks[at] else {
                    return None;
                };
                let intended = self.0.intended(&blocks, at)?;
                Some(Use {
                    id: id.clone(),
                    tool: intended.tool,
                    input: input.clone(),
                })
            })
            .collect())
    }

    fn bytes(&self, output: &RawValue) -> Result<Vec<u8>, String> {
        self.0.result(output).map(|(_, bytes)| bytes)
    }

    fn compaction(&self, decision: &RawValue) -> bool {
        self.0.decided(decision) == Decided::Compaction
    }
}

fn table() -> Vec<String> {
    vec![SPAWN.to_owned(), SEND.to_owned()]
}

#[derive(Clone, Copy)]
enum Crash {
    Never,
    Before(u64),
    After(u64),
}

struct CrashGates {
    inner: Arc<MemoryGates>,
    crash: Crash,
    appends: AtomicU64,
    children: nanocode_sync::Atom<Vec<u64>>,
    deliveries: nanocode_sync::Atom<Vec<u64>>,
    sent: nanocode_sync::Atom<Vec<u64>>,
    lasts: nanocode_sync::Atom<BTreeMap<u64, u64>>,
    starts: nanocode_sync::Atom<Vec<(u64, u64)>>,
    ops: nanocode_sync::Atom<Vec<(u64, u64)>>,
    claims: nanocode_sync::Atom<Vec<(u64, u64)>>,
    opened: nanocode_sync::Atom<Vec<u64>>,
    root_last: AtomicU64,
    dead: std::sync::atomic::AtomicBool,
    ledgers: Vec<u64>,
    spawns: nanocode_sync::Atom<Vec<u64>>,
    spawn_bytes: AtomicU64,
}

impl GateStore for CrashGates {
    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        let next = self.appends.load(Ordering::Acquire);
        self.claims.update(|claims| {
            if claims.iter().all(|(key, _)| *key != session.key()) {
                claims.push((session.key(), next));
            }
        });
        self.inner.claim(session)
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        self.inner.tip(session)
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(async move {
            let op = self.appends.fetch_add(1, Ordering::AcqRel);
            if self.dead.load(Ordering::Acquire) {
                return std::future::pending().await;
            }
            self.ops.update(|ops| ops.push((session.key(), op)));
            if self.ledgers.contains(&session.key()) {
                self.spawns.update(|spawns| spawns.push(op));
                self.spawn_bytes
                    .fetch_add(gate.bytes.len() as u64, Ordering::AcqRel);
            } else if session.key() == Session::new(ROOT).key() {
                self.root_last.fetch_max(op, Ordering::AcqRel);
                if gate
                    .bytes
                    .windows(RECEIPT_ID_MARK.len())
                    .any(|window| window == RECEIPT_ID_MARK.as_bytes())
                {
                    self.sent.update(|sent| sent.push(op));
                }
            } else {
                self.children.update(|children| children.push(op));
                if nanocode_gatelog::decode(session.key(), &gate.bytes).is_ok_and(|decoded| {
                    decoded.entries.iter().any(|entry| {
                        matches!(
                            entry,
                            Entry::Input {
                                class: InputClass::AgentMessage,
                                ..
                            }
                        )
                    })
                }) {
                    self.deliveries.update(|deliveries| deliveries.push(op));
                }
                self.lasts.update(|lasts| {
                    lasts.insert(session.key(), op);
                });
                self.starts.update(|starts| {
                    if starts.iter().all(|(key, _)| *key != session.key()) {
                        starts.push((session.key(), op));
                    }
                });
            }
            match self.crash {
                Crash::Before(at) if at == op => {
                    self.dead.store(true, Ordering::Release);
                    std::future::pending().await
                }
                Crash::After(at) if at == op => {
                    drop(self.inner.append(session, head, gate).await);
                    self.dead.store(true, Ordering::Release);
                    std::future::pending().await
                }
                Crash::Never | Crash::Before(_) | Crash::After(_) => {
                    self.inner.append(session, head, gate).await
                }
            }
        })
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.opened.update(|opened| opened.push(session.key()));
        self.inner.live(session, sink)
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.chunks(session, keys, sink)
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        self.inner.template(digest)
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.put_template(digest, body)
    }
}

fn gate_facts(store: Arc<CrashGates>) -> GateFacts {
    GateFacts::new(GateConfig {
        store,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(Messages::new(table())),
        tools: Arc::new(Effects),
        workspace: None,
    })
}

enum Later {
    Start(usize),
    Message(Peer, String),
}

#[derive(Default)]
struct World {
    starts: BTreeMap<String, u64>,
    deliveries: BTreeMap<(String, String), u64>,
    later: Vec<Later>,
    last: Vec<Later>,
    covered: BTreeSet<&'static str>,
    headed: Vec<String>,
    turns: BTreeMap<String, String>,
    next_message: u64,
}

struct Ctx<'a> {
    facts: GateFacts,
    plan: &'a Plan,
    tree: Option<Tree>,
    world: RefCell<World>,
}

fn raw(value: &serde_json::Value) -> Result<Box<RawValue>, String> {
    serde_json::value::to_raw_value(value).map_err(|error| error.to_string())
}

fn stored(input: Input<Box<RawValue>>) -> StoredFact {
    Fact::Input(Input {
        turn: input.turn,
        kind: input.kind,
        value: Value::Inline(input.value),
        metadata: Value::Inline(input.metadata),
        hand: input.hand,
        first: input.first,
        session_id: None,
        item_id: None,
    })
}

async fn put(log: &dyn FactLog, last: u64, fact: StoredFact) -> Result<u64, String> {
    log.append(last, Box::new(move |_unseen, sink| sink.append(fact)))
        .await
        .map_err(|error| format!("append: {error}"))
}

#[derive(Default)]
struct Done {
    uses: BTreeSet<String>,
    results: BTreeSet<String>,
    inputs: BTreeSet<String>,
    open: Vec<String>,
    finished: BTreeSet<String>,
}

impl Ctx<'_> {
    async fn append(&self, state: &str, fact: StoredFact) -> Result<u64, String> {
        let log = self.facts.log(state);
        put(&*log, log.last(), fact)
            .await
            .map_err(|error| format!("{state}: {error}"))
    }

    async fn done(&self, state: &str) -> Result<Done, String> {
        if self.tree.is_none() {
            return Ok(Done::default());
        }
        let replay = self
            .facts
            .log(state)
            .replay()
            .await
            .map_err(|error| format!("replay {state}: {error}"))?;
        let uses = Uses(Messages::new(table()));
        let mut done = Done::default();
        for (_, fact) in &replay.facts {
            match fact {
                Fact::Input(input) => {
                    done.inputs.insert(input.turn.clone());
                    done.open.push(input.turn.clone());
                }
                Fact::ModelOut(ModelOut {
                    response: Value::Inline(response),
                    ..
                }) => done
                    .uses
                    .extend(uses.uses(response)?.into_iter().map(|call| call.id)),
                Fact::EffectResult(result) => {
                    done.results.insert(result.call_id.clone());
                }
                Fact::Marker(Marker::Status {
                    status: TurnStatus::Finished { .. },
                    ..
                }) => done.finished.extend(done.open.drain(..)),
                _ => {}
            }
        }
        Ok(done)
    }

    fn cover(&self, point: &'static str) {
        self.world.borrow_mut().covered.insert(point);
    }

    fn recovered(&self, parent: &str, tool: &str, call: &str) -> Option<Recovered> {
        self.tree
            .as_ref()
            .and_then(|tree| facts::recovered(tree, parent, tool, call))
    }

    async fn reply(&self, state: &str, turn: &str, done: &Done) -> Result<(), String> {
        if done.finished.contains(turn) {
            return Ok(());
        }
        let text = json!({"role": "assistant", "content": [{"type": "text", "text": format!("{turn} done")}]});
        self.append(
            state,
            Fact::ModelOut(ModelOut {
                turn: turn.to_owned(),
                response: Value::Inline(raw(&text)?),
                content: None,
                duration_ns: None,
                attempt: None,
                replayed: false,
                time_to_first_event_ns: None,
                time_to_first_output_ns: None,
            }),
        )
        .await?;
        let last = self.facts.log(state).last();
        self.append(
            state,
            Fact::Marker(Marker::Status {
                turn: turn.to_owned(),
                status: TurnStatus::Finished {
                    last,
                    outcome: Outcome::Completed,
                    result: raw(&json!("done"))?,
                    cost_usd: None,
                },
            }),
        )
        .await?;
        Ok(())
    }

    fn of(&self, at: usize) -> ChildOf {
        let agent = &self.plan.agents[at];
        ChildOf {
            agent_id: nanocode_subagents::AgentId::new(agent.id),
            parent: agent.parent.clone(),
            call: agent.call.clone(),
        }
    }

    async fn start(&self, at: usize) -> Result<(), String> {
        let agent = &self.plan.agents[at];
        *self
            .world
            .borrow_mut()
            .starts
            .entry(agent.state.clone())
            .or_default() += 1;
        let prompt = raw(&json!(format!("task {}", agent.id)))?;
        let input =
            facts::started(&self.of(at), &agent.call, prompt).map_err(|error| error.to_string())?;
        self.append(&agent.state, stored(input)).await?;
        if agent.sync {
            self.run_start(at, &Done::default()).await
        } else {
            let mut world = self.world.borrow_mut();
            if agent.late && agent.parent == ROOT {
                world.last.push(Later::Start(at));
            } else {
                world.later.push(Later::Start(at));
            }
            Ok(())
        }
    }

    fn run_start<'a>(&'a self, at: usize, done: &'a Done) -> Local<'a> {
        Box::pin(async move {
            let agent = &self.plan.agents[at];
            self.world
                .borrow_mut()
                .turns
                .insert(agent.state.clone(), agent.call.clone());
            self.spawns(&agent.state, &agent.call, &agent.spawns, done)
                .await?;
            let tells: Vec<(&str, Peer, bool)> = self
                .plan
                .tells
                .iter()
                .filter(|tell| tell.from == at)
                .map(|tell| (tell.call.as_str(), tell.to, tell.sync))
                .collect();
            self.posts(&agent.state, &agent.call, &tells, done).await?;
            self.reply(&agent.state, &agent.call, done).await?;
            self.world.borrow_mut().turns.remove(&agent.state);
            Ok(())
        })
    }

    fn state(&self, peer: Peer) -> &str {
        match peer {
            Peer::Root => ROOT,
            Peer::Agent(at) => &self.plan.agents[at].state,
        }
    }

    async fn deliver(&self, to: Peer, call: &str, sync: bool, from: &str) -> Result<(), String> {
        let state = self.state(to).to_owned();
        *self
            .world
            .borrow_mut()
            .deliveries
            .entry((state.clone(), call.to_owned()))
            .or_default() += 1;
        let running = self.world.borrow().turns.get(&state).cloned();
        let prompt = raw(&json!(format!("message {call}")))?;
        let input = facts::delivered(
            &[(from.to_owned(), call.to_owned())],
            &[],
            running.as_deref().unwrap_or(call),
            prompt,
        )
        .map_err(|error| error.to_string())?;
        self.append(&state, stored(input)).await?;
        if running.is_some() {
            self.cover("subagents_message_folded");
            return Ok(());
        }
        let mut world = self.world.borrow_mut();
        if world
            .later
            .iter()
            .chain(&world.last)
            .any(|later| matches!(later, Later::Start(at) if Peer::Agent(*at) == to))
        {
            return Ok(());
        }
        let queued = world
            .later
            .iter()
            .position(|later| matches!(later, Later::Message(peer, _) if *peer == to));
        if sync {
            if let Some(queued) = queued {
                world.later.remove(queued);
            }
            drop(world);
            self.reply(&state, call, &Done::default()).await
        } else {
            if queued.is_none() {
                world.later.push(Later::Message(to, call.to_owned()));
            }
            Ok(())
        }
    }

    async fn drain(&self) -> Result<(), String> {
        loop {
            let later = std::mem::take(&mut self.world.borrow_mut().later);
            if later.is_empty() {
                return Ok(());
            }
            for later in later {
                match later {
                    Later::Start(at) => self.run_start(at, &Done::default()).await?,
                    Later::Message(to, turn) => {
                        self.reply(self.state(to), &turn, &Done::default()).await?;
                    }
                }
            }
        }
    }

    async fn uses(
        &self,
        state: &str,
        turn: &str,
        calls: &[(String, &str, serde_json::Value)],
        done: &Done,
    ) -> Result<(), String> {
        if calls.is_empty() || calls.iter().all(|(id, _, _)| done.uses.contains(id)) {
            return Ok(());
        }
        let content: Vec<serde_json::Value> = calls
            .iter()
            .map(|(id, tool, input)| json!({"type": "tool_use", "id": id, "name": tool, "input": input}))
            .collect();
        let seq = self
            .append(
                state,
                Fact::ModelOut(ModelOut {
                    turn: turn.to_owned(),
                    response: Value::Inline(raw(
                        &json!({"role": "assistant", "content": content}),
                    )?),
                    content: None,
                    duration_ns: None,
                    attempt: None,
                    replayed: false,
                    time_to_first_event_ns: None,
                    time_to_first_output_ns: None,
                }),
            )
            .await?;
        for (block, (id, tool, _)) in calls.iter().enumerate() {
            self.append(
                state,
                Fact::Intent(Intent {
                    turn: Some(turn.to_owned()),
                    call_id: id.clone(),
                    tool: (*tool).to_owned(),
                    target: IntentTarget::ToolUse(BlockRef {
                        model_out: seq,
                        block: u32::try_from(block).map_err(|error| error.to_string())?,
                    }),
                    cell: false,
                }),
            )
            .await?;
        }
        Ok(())
    }

    async fn result(
        &self,
        state: &str,
        call: &str,
        output: serde_json::Value,
    ) -> Result<(), String> {
        self.append(
            state,
            Fact::EffectResult(EffectResult {
                call_id: call.to_owned(),
                output: Value::Inline(raw(&output)?),
                duration_ns: None,
                status: None,
                structured_result: None,
                tool: None,
            }),
        )
        .await
        .map(drop)
    }

    async fn spawns(
        &self,
        state: &str,
        turn: &str,
        children: &[usize],
        done: &Done,
    ) -> Result<(), String> {
        let calls: Vec<(String, &str, serde_json::Value)> = children
            .iter()
            .map(|&at| {
                let agent = &self.plan.agents[at];
                (agent.call.clone(), SPAWN, json!({"role": format!("role {}", agent.id), "task": format!("task {}", agent.id)}))
            })
            .collect();
        self.uses(state, turn, &calls, done).await?;
        for &at in children {
            let agent = &self.plan.agents[at];
            if done.results.contains(&agent.call) {
                continue;
            }
            match self.recovered(state, SPAWN, &agent.call) {
                Some(Recovered::Started(_)) => self.cover("subagents_spawn_started"),
                Some(Recovered::NotDispatched) => {
                    self.cover("subagents_spawn_redispatched");
                    self.start(at).await?;
                }
                Some(Recovered::Delivered) => {
                    return Err(format!("a spawn of {} recovered as a delivery", agent.call));
                }
                None => self.start(at).await?,
            }
            self.result(
                state,
                &agent.call,
                json!({"agent_id": agent.id, "role": format!("role {}", agent.id), "status": {"state": "running"}}),
            )
            .await?;
        }
        self.drain().await
    }

    async fn posts(
        &self,
        from: &str,
        turn: &str,
        posts: &[(&str, Peer, bool)],
        done: &Done,
    ) -> Result<(), String> {
        let calls: Vec<(String, &str, serde_json::Value)> = posts
            .iter()
            .map(|&(call, to, _)| {
                let message = format!("message {call}");
                let input = match to {
                    Peer::Root => json!({"message": message}),
                    Peer::Agent(at) => {
                        json!({"agent_id": self.plan.agents[at].id, "message": message})
                    }
                };
                (call.to_owned(), SEND, input)
            })
            .collect();
        self.uses(from, turn, &calls, done).await?;
        for &(call, to, sync) in posts {
            if done.results.contains(call) {
                continue;
            }
            match self.recovered(from, SEND, call) {
                Some(Recovered::Delivered) => self.cover("subagents_send_delivered"),
                Some(Recovered::NotDispatched) => {
                    self.cover("subagents_send_redelivered");
                    self.deliver(to, call, sync, from).await?;
                }
                Some(Recovered::Started(_)) => {
                    return Err(format!("a send {call} recovered as a spawn"));
                }
                None => self.deliver(to, call, sync, from).await?,
            }
            let message_id = {
                let mut world = self.world.borrow_mut();
                world.next_message += 1;
                world.next_message
            };
            self.result(
                from,
                call,
                json!({"message_id": message_id, "thread_id": message_id, "state": "sent"}),
            )
            .await?;
        }
        self.drain().await
    }

    async fn sends(&self, done: &Done) -> Result<(), String> {
        let sends: Vec<(&str, Peer, bool)> = self
            .plan
            .sends
            .iter()
            .map(|send| (send.call.as_str(), Peer::Agent(send.to), send.sync))
            .collect();
        self.posts(ROOT, ROOT_TURN, &sends, done).await
    }

    fn inbound(&self, to: Peer) -> Vec<(&str, &str, bool)> {
        self.plan
            .sends
            .iter()
            .filter(|send| Peer::Agent(send.to) == to)
            .map(|send| (ROOT, send.call.as_str(), send.sync))
            .chain(
                self.plan
                    .tells
                    .iter()
                    .filter(|tell| tell.to == to)
                    .map(|tell| {
                        (
                            self.plan.agents[tell.from].state.as_str(),
                            tell.call.as_str(),
                            tell.sync,
                        )
                    }),
            )
            .collect()
    }

    async fn redeliver(&self, tree: &Tree, to: Peer) -> Result<(), String> {
        for (from, call, sync) in self.inbound(to) {
            if tree
                .undelivered()
                .any(|sent| sent.parent == from && sent.call == call)
            {
                self.cover("subagents_send_redelivered");
                self.deliver(to, call, sync, from).await?;
            }
        }
        self.drain().await
    }

    async fn resumable(&self) -> Result<(), String> {
        if self.tree.is_none() {
            return Ok(());
        }
        let turns = self
            .plan
            .agents
            .iter()
            .map(|agent| (agent.state.as_str(), agent.call.as_str()))
            .chain([(ROOT, ROOT_TURN)]);
        for (state, turn) in turns {
            let done = self.done(state).await?;
            if done.inputs.contains(turn) && !done.finished.contains(turn) {
                self.world
                    .borrow_mut()
                    .turns
                    .insert(state.to_owned(), turn.to_owned());
            }
        }
        Ok(())
    }

    async fn root(&self) -> Result<(), String> {
        let done = self.done(ROOT).await?;
        let prompt = Input {
            turn: ROOT_TURN.to_owned(),
            kind: nanocode_durability_core::InputKind::Prompt,
            value: raw(&json!("orchestrate"))?,
            metadata: raw(&json!({}))?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        };
        if !done.inputs.contains(ROOT_TURN) {
            self.append(ROOT, stored(prompt)).await?;
        }
        if !done.finished.contains(ROOT_TURN) {
            self.world
                .borrow_mut()
                .turns
                .insert(ROOT.to_owned(), ROOT_TURN.to_owned());
        }
        self.spawns(ROOT, ROOT_TURN, &self.plan.roots, &done)
            .await?;
        self.sends(&done).await?;
        self.reply(ROOT, ROOT_TURN, &done).await?;
        self.world.borrow_mut().turns.remove(ROOT);
        if done.finished.contains(ROOT_TURN)
            && let Some(turn) = done.open.last()
        {
            self.reply(ROOT, turn, &Done::default()).await?;
        }
        let last = std::mem::take(&mut self.world.borrow_mut().last);
        self.world.borrow_mut().later.extend(last);
        self.drain().await
    }

    async fn children(&self) -> Result<(), String> {
        let Some(tree) = &self.tree else {
            return Ok(());
        };
        for (at, agent) in self.plan.agents.iter().enumerate() {
            let rebuilt = tree
                .children
                .iter()
                .find(|child| child.state == agent.state);
            let done = self.done(&agent.state).await?;
            if !done.inputs.contains(&agent.call) {
                if rebuilt.is_some_and(|child| child.acknowledged) {
                    self.cover("subagents_child_restarted");
                    self.start(at).await?;
                    self.drain().await?;
                }
            } else if !done.finished.contains(&agent.call) {
                self.cover("subagents_child_resumed");
                self.run_start(at, &done).await?;
            } else if let Some(turn) = done.open.last() {
                self.reply(&agent.state, turn, &Done::default()).await?;
            }
            self.redeliver(tree, Peer::Agent(at)).await?;
        }
        self.redeliver(tree, Peer::Root).await
    }
}

fn epoch<T>(
    seed: u64,
    clock: &Arc<Clock>,
    work: impl Future<Output = Result<T, String>>,
) -> (Ended, Option<Result<T, String>>) {
    let result = RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let task: Task<'_> = Box::pin(async {
        result.replace(Some(work.await));
    });
    let limit = u64::try_from(EPOCH_LIMIT.as_nanos()).expect("the deadline fits in u64");
    let ended = executor.run(vec![task], Some(clock.now_ns() + limit));
    while !crate::host::spawned().is_empty() {}
    (ended, result.into_inner())
}

fn finished<T>(what: &str, outcome: (Ended, Option<Result<T, String>>)) -> Result<T, String> {
    match outcome {
        (Ended::Finished, Some(Ok(value))) => Ok(value),
        (ended, Some(Err(error))) => Err(format!("{what} ended {ended:?}: {error}")),
        (ended, Some(Ok(_))) => Err(format!("{what} answered but ended {ended:?}")),
        (ended, None) => Err(format!("{what} ended {ended:?} with no answer")),
    }
}

#[derive(Default)]
struct Gated {
    gates: Vec<Vec<u8>>,
}

impl LiveSink for Gated {
    fn head(&mut self, _head: Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, _seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.gates.push(record.to_vec());
        Ok(())
    }
}

#[derive(Default)]
struct Durable {
    prompts: u64,
    messages: Vec<Vec<u8>>,
    open: u64,
    empty: u64,
}

async fn durable(memory: &MemoryGates, state: &str) -> Result<Durable, String> {
    let session = Session::new(state);
    let mut durable = Durable::default();
    if memory
        .tip(&session)
        .await
        .map_err(|error| format!("read {state}: {error}"))?
        .is_none()
    {
        return Ok(durable);
    }
    let mut gated = Gated::default();
    memory
        .live(&session, &mut gated)
        .await
        .map_err(|error| format!("read {state}: {error}"))?;
    for record in &gated.gates {
        let decoded = nanocode_gatelog::decode(session.key(), record)
            .map_err(|error| format!("decode a gate of {state}: {error:?}"))?;
        for entry in decoded.entries {
            match entry {
                Entry::Input {
                    class: InputClass::Prompt,
                    ..
                } => {
                    durable.prompts += 1;
                    durable.open += 1;
                }
                Entry::Input {
                    class: InputClass::AgentMessage,
                    content,
                    ..
                } => {
                    durable.open += 1;
                    durable.messages.push(match content {
                        Content::Inline(bytes) => bytes,
                        other => format!("{other:?}").into_bytes(),
                    });
                }
                Entry::Close(_) if durable.open == 0 => durable.empty += 1,
                Entry::Close(_) => durable.open = 0,
                _ => {}
            }
        }
    }
    Ok(durable)
}

async fn everything(memory: &MemoryGates, plan: &Plan) -> Result<Vec<Durable>, String> {
    let mut all = Vec::with_capacity(plan.agents.len() + 1);
    for agent in &plan.agents {
        all.push(durable(memory, &agent.state).await?);
    }
    all.push(durable(memory, ROOT).await?);
    Ok(all)
}

async fn absent(
    memory: &MemoryGates,
    plan: &Plan,
    ops: &[(u64, u64)],
    claims: &[(u64, u64)],
) -> Result<Vec<u64>, String> {
    let mut absent = Vec::new();
    for agent in &plan.agents {
        let parent = Session::new(agent.parent.as_str());
        let child = Session::new(agent.state.as_str()).key();
        let Some(&(_, claimed)) = claims.iter().find(|(key, _)| *key == child) else {
            continue;
        };
        let mut gated = Gated::default();
        memory
            .live(&parent, &mut gated)
            .await
            .map_err(|error| format!("read {}: {error}", agent.parent))?;
        let mut spawned = None;
        for (at, record) in gated.gates.iter().enumerate() {
            let decoded = nanocode_gatelog::decode(parent.key(), record)
                .map_err(|error| format!("decode a gate of {}: {error:?}", agent.parent))?;
            if decoded.entries.iter().any(|entry| {
                matches!(entry, Entry::Output { blocks, .. } if blocks.iter().any(|block| matches!(block, Block::ToolUse { id, .. } if *id == agent.call)))
            }) {
                spawned = Some(at);
                break;
            }
        }
        let op = spawned.and_then(|at| {
            ops.iter()
                .filter(|(key, _)| *key == parent.key())
                .nth(at)
                .map(|(_, op)| *op)
        });
        if op.is_some_and(|op| op < claimed) {
            absent.push(claimed - 1);
        }
    }
    Ok(absent)
}

fn store(memory: &Arc<MemoryGates>, crash: Crash) -> Arc<CrashGates> {
    ledger_store(memory, crash, Vec::new())
}

fn ledger_store(memory: &Arc<MemoryGates>, crash: Crash, ledgers: Vec<u64>) -> Arc<CrashGates> {
    Arc::new(CrashGates {
        inner: Arc::clone(memory),
        crash,
        appends: AtomicU64::new(0),
        children: nanocode_sync::Atom::default(),
        deliveries: nanocode_sync::Atom::default(),
        sent: nanocode_sync::Atom::default(),
        lasts: nanocode_sync::Atom::default(),
        starts: nanocode_sync::Atom::default(),
        ops: nanocode_sync::Atom::default(),
        claims: nanocode_sync::Atom::default(),
        opened: nanocode_sync::Atom::default(),
        root_last: AtomicU64::new(0),
        dead: std::sync::atomic::AtomicBool::new(false),
        ledgers,
        spawns: nanocode_sync::Atom::default(),
        spawn_bytes: AtomicU64::new(0),
    })
}

async fn life(ctx: &Ctx<'_>) -> Result<(), String> {
    ctx.resumable().await?;
    ctx.children().await?;
    ctx.root().await
}

async fn reopened<'a>(
    memory: &Arc<MemoryGates>,
    plan: &'a Plan,
) -> Result<(Tree, BTreeSet<&'static str>, World), String> {
    let gates = store(memory, Crash::Never);
    let facts = gate_facts(Arc::clone(&gates));
    let mut headless = Vec::new();
    for agent in &plan.agents {
        if memory
            .tip(&Session::new(agent.state.as_str()))
            .await
            .map_err(|error| error.to_string())?
            .is_none()
        {
            headless.push(agent.state.clone());
        }
    }
    let tree = facts::rebuild(
        &facts,
        &Uses(Messages::new(table())),
        Some(&Tips(Arc::clone(memory))),
        ROOT,
        false,
    )
    .await
    .map_err(|error| format!("rebuild the task tree: {error}"))?;
    let opened = gates.opened.read(Clone::clone);
    let mut headed = Vec::new();
    for state in headless {
        let key = Session::new(state.as_str()).key();
        let wrote = memory
            .tip(&Session::new(state.as_str()))
            .await
            .map_err(|error| error.to_string())?
            .is_some();
        if wrote || opened.contains(&key) {
            headed.push(state);
        }
    }
    let ctx = Ctx {
        facts,
        plan,
        tree: Some(tree.clone()),
        world: RefCell::new(World {
            headed,
            ..World::default()
        }),
    };
    life(&ctx).await?;
    let world = ctx.world.into_inner();
    let covered = world.covered.clone();
    Ok((tree, covered, world))
}

fn ends(run: &mut Run, name: &str, after: &Durable, messages: u64) {
    run.checked(Invariant::D1);
    if after.prompts != 1 || after.open > 0 || (after.messages.len() as u64) < messages {
        run.fail(
            Invariant::D1,
            format!(
                "subagents: {name} ends with {} durable prompts, {} of {messages} messages and {} inputs no turn answered",
                after.prompts,
                after.messages.len(),
                after.open
            ),
        );
    }
    run.checked(Invariant::D2);
    let distinct: BTreeSet<&Vec<u8>> = after.messages.iter().collect();
    if distinct.len() != after.messages.len() {
        run.fail(
            Invariant::D2,
            format!(
                "subagents: {name} holds {} messages, {} distinct",
                after.messages.len(),
                distinct.len()
            ),
        );
    }
    run.checked(Invariant::D3);
    if after.empty > 0 {
        run.fail(
            Invariant::D3,
            format!(
                "subagents: {name} ran {} turns with no new input",
                after.empty
            ),
        );
    }
}

fn inbound(plan: &Plan, to: Peer) -> u64 {
    let sends = plan
        .sends
        .iter()
        .filter(|send| Peer::Agent(send.to) == to)
        .count();
    let tells = plan.tells.iter().filter(|tell| tell.to == to).count();
    (sends + tells) as u64
}

fn judge(
    run: &mut Run,
    plan: &Plan,
    before: &[Durable],
    after: &[Durable],
    tree: &Tree,
    world: &World,
) {
    for (at, agent) in plan.agents.iter().enumerate() {
        run.checked(Invariant::D1);
        let rebuilt = tree
            .children
            .iter()
            .find(|child| child.state == agent.state);
        if before[at].prompts > 0
            && rebuilt.is_none_or(|child| {
                !child.started || child.of.agent_id != nanocode_subagents::AgentId::new(agent.id)
            })
        {
            run.fail(
                Invariant::D1,
                format!(
                    "subagents: child {} started durably before the crash, yet the rebuilt task tree holds {rebuilt:?}",
                    agent.call
                ),
            );
        }
        ends(
            run,
            &format!("child {}", agent.call),
            &after[at],
            inbound(plan, Peer::Agent(at)),
        );
        run.checked(Invariant::D3);
        if before[at].prompts > 0 && world.starts.contains_key(&agent.state) {
            run.fail(
                Invariant::D3,
                format!(
                    "subagents: child {} started durably before the crash and was dispatched again",
                    agent.call
                ),
            );
        }
    }
    ends(
        run,
        "the root",
        &after[plan.agents.len()],
        inbound(plan, Peer::Root),
    );
    run.checked(Invariant::D6);
    if !world.headed.is_empty() {
        run.fail(
            Invariant::D6,
            format!(
                "subagents: rebuilding the task tree opened or wrote a head for {} child sessions that held no gate",
                world.headed.len()
            ),
        );
    }
    for ((to, call), _) in &world.deliveries {
        let at = plan
            .agents
            .iter()
            .position(|agent| agent.state == *to)
            .unwrap_or(plan.agents.len());
        run.checked(Invariant::D3);
        let tag = format!("message {call}");
        if before[at]
            .messages
            .iter()
            .any(|bytes| String::from_utf8_lossy(bytes).contains(&tag))
        {
            run.fail(
                Invariant::D3,
                format!("subagents: {call} reached its child durably before the crash and was delivered again"),
            );
        }
    }
}

fn scenario(run: &mut Run) -> Result<(), String> {
    let plan = plan(&mut run.rng);
    let clock = Clock::new();
    let seed = run.seed;
    let reference = Arc::new(MemoryGates::new());
    let counted = store(&reference, Crash::Never);
    finished(
        "the crash-free run",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, async {
                let ctx = Ctx {
                    facts: gate_facts(Arc::clone(&counted)),
                    plan: &plan,
                    tree: None,
                    world: RefCell::new(World::default()),
                };
                life(&ctx).await
            })
        }),
    )?;
    let total = counted.appends.load(Ordering::Acquire);
    let children = counted.children.get();
    let root_last = counted.root_last.load(Ordering::Acquire);
    let starts: Vec<u64> = counted
        .starts
        .get()
        .iter()
        .map(|(_, op)| *op)
        .filter(|op| *op < root_last)
        .collect();
    let absent = finished(
        "reading the crash-free logs",
        crate::host::entered(seed, &clock, || {
            epoch(
                seed,
                &clock,
                absent(&reference, &plan, &counted.ops.get(), &counted.claims.get()),
            )
        }),
    )?;
    let (at, after) = if !absent.is_empty() && run.rng.chance(ABSENT_PPM) {
        run.cover("subagents_crash_child_absent");
        (absent[run.rng.pick(absent.len())], true)
    } else if !children.is_empty() && run.rng.chance(CHILD_CRASH_PPM) {
        run.cover("subagents_crash_after_child_gate");
        if !starts.is_empty() && run.rng.chance(START_CRASH_PPM) {
            (starts[run.rng.pick(starts.len())], true)
        } else {
            (children[run.rng.pick(children.len())], true)
        }
    } else {
        (run.rng.below(total), run.rng.below(2) == 0)
    };
    run.cover(if after {
        "subagents_crash_after_gate"
    } else {
        "subagents_crash_before_gate"
    });
    let memory = Arc::new(MemoryGates::new());
    let crashing = store(
        &memory,
        if after {
            Crash::After(at)
        } else {
            Crash::Before(at)
        },
    );
    let first = crate::host::entered(seed, &clock, || {
        epoch(seed, &clock, async {
            let ctx = Ctx {
                facts: gate_facts(Arc::clone(&crashing)),
                plan: &plan,
                tree: None,
                world: RefCell::new(World::default()),
            };
            life(&ctx).await
        })
    });
    if !matches!(first, (Ended::Crashed | Ended::Stuck, None)) {
        return Err(format!(
            "the run never crashed at gate append {at}: it ended {:?}",
            first.0
        ));
    }
    let before = finished(
        "reading the crashed logs",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, everything(&memory, &plan))
        }),
    )?;
    let (tree, covered, world) = finished(
        &format!(
            "the reopened run (crash {} gate append {at} of {total})",
            if after { "after" } else { "before" }
        ),
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, reopened(&memory, &plan))
        }),
    )?;
    let after_all = finished(
        "reading the resumed logs",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, everything(&memory, &plan))
        }),
    )?;
    for point in covered {
        run.cover(point);
    }
    if plan.agents.len() > plan.roots.len()
        && tree.children.iter().any(|child| child.of.parent != ROOT)
    {
        run.cover("subagents_nested");
    }
    judge(run, &plan, &before, &after_all, &tree, &world);
    for tell in &plan.tells {
        run.cover(match tell.to {
            Peer::Root => "subagents_message_to_root",
            Peer::Agent(at) if plan.agents[at].parent == plan.agents[tell.from].state => {
                "subagents_message_to_nested"
            }
            Peer::Agent(at) if plan.agents[tell.from].parent == plan.agents[at].state => {
                "subagents_message_to_parent"
            }
            Peer::Agent(_) => "subagents_message_to_sibling",
        });
    }
    let mut live_plan = plan.clone();
    live_plan.tells.clear();
    live_plan.agents.truncate(plan.roots.len());
    for agent in &mut live_plan.agents {
        agent.spawns.clear();
    }
    live_plan.listed = run.seed & 2 == 0;
    live_scenario(run, &live_plan, Family::of(run.seed))?;
    live_scenario(run, &live_plan, Family::Gemini)?;
    compacted_scenario(run, &live_plan)?;
    reopen_send_bugs_scenario(run, &live_plan)?;
    mixed::scenario(run, &live_plan)?;
    run.count("subagents_children", plan.agents.len() as u64);
    run.count("subagents_sends", plan.sends.len() as u64);
    run.count("subagents_appends", total);
    run.mix(format!("{tree:?}").as_bytes());
    Ok(())
}

pub fn drive(run: &mut Run, _workload: &Workload) {
    let mutation = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::Subagents(*mutation)));
    nanocode_subagents::sim::mutate(mutation.map_or(Crate::None, Mutation::crate_mutation));
    nanocode_gates::sim::mutate(match mutation {
        Some(Mutation::ProbeSkipped) => nanocode_gates::sim::Mutation::ReplayedUntipped,
        Some(Mutation::FamilyResolvePinsBound) => {
            nanocode_gates::sim::Mutation::FamilyResolvePinsBound
        }
        Some(Mutation::FamilyDescribedBypassesReplace) => {
            nanocode_gates::sim::Mutation::FamilyDescribedBypassesReplace
        }
        Some(Mutation::FamilyResolveRereadsLive) => {
            nanocode_gates::sim::Mutation::FamilyResolveRereadsLive
        }
        Some(Mutation::FamilyResolveLocksBeforeOpen) => {
            nanocode_gates::sim::Mutation::FamilyResolveLocksBeforeOpen
        }
        Some(Mutation::FamilyBindMutatesInsideCas) => {
            nanocode_gates::sim::Mutation::FamilyBindMutatesInsideCas
        }
        _ => nanocode_gates::sim::Mutation::None,
    });
    nanocode_agent::gate_log_sim::mutate(
        mutation.map_or(nanocode_agent::gate_log_sim::Mutation::None, Mutation::gates),
    );
    nanocode::claude::sim::mutate(
        mutation.map_or(nanocode::claude::sim::Mutation::None, Mutation::claude),
    );
    nanocode_backend_codex::sim::mutate(
        mutation.map_or(nanocode_backend_codex::sim::Mutation::None, Mutation::codex),
    );
    nanocode_backend_antigravity::sim::mutate(mutation.map_or(
        nanocode_backend_antigravity::sim::Mutation::None,
        Mutation::antigravity,
    ));
    if let Err(error) = scenario(run) {
        run.fail(Invariant::D1, format!("subagents: {error}"));
    }
    nanocode_subagents::sim::mutate(Crate::None);
    nanocode_gates::sim::mutate(nanocode_gates::sim::Mutation::None);
    nanocode::claude::sim::mutate(nanocode::claude::sim::Mutation::None);
    nanocode_backend_codex::sim::mutate(nanocode_backend_codex::sim::Mutation::None);
    nanocode_backend_antigravity::sim::mutate(nanocode_backend_antigravity::sim::Mutation::None);
}

const LIVE_HOST: &str = "0190f5a2-7c1e-7000-8000-0000000c1a0d";
const LIVE_MODEL: &str = "claude-haiku-5-5";
const LIVE_MODEL_MOVED: &str = "claude-sonnet-5-5";
const LIVE_DONE: &str = "done";
const LIVE_TASK: &str = "live task ";
const LIVE_TASK_END: char = '.';
const LIVE_RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const LIVE_POLL: Duration = Duration::from_millis(1);
const LIVE_POLLS: u64 = 60_000;
const LIVE_SETTLE: u64 = 64;

#[derive(Clone, Copy)]
enum LiveCrash {
    BetweenSends,
    Reply,
    Anywhere,
    BetweenDeliveries,
    BeforeChild,
    AfterChild,
    ChildClosed,
    ChildrenClosed,
    Spawned,
    Spawning,
}

impl LiveCrash {
    const ALL: [Self; 21] = [
        Self::Reply,
        Self::Reply,
        Self::Reply,
        Self::Reply,
        Self::Reply,
        Self::Reply,
        Self::Reply,
        Self::Reply,
        Self::Anywhere,
        Self::BetweenDeliveries,
        Self::BetweenDeliveries,
        Self::BetweenDeliveries,
        Self::BetweenDeliveries,
        Self::BeforeChild,
        Self::AfterChild,
        Self::ChildClosed,
        Self::ChildrenClosed,
        Self::Spawned,
        Self::Spawned,
        Self::Spawned,
        Self::Spawning,
    ];
}
const LIVE_MODEL_MS: (u64, u64) = (1, 5);
const CACHE_CONTROL: &str = "cache_control";
const LIVE_SHOWN: usize = 400;
const MESSAGE_ID_MARK: &str = "Message ID: ";
const THREAD_ID_MARK: &str = "Thread ID: ";
const AGENT_ID_MARK: &str = "Your agent ID is ";
const RECEIPT_ID_MARK: &str = "message_id";
const AGENT_RECORD_MARK: &str = "agent_id";
const RECEIPT_ID_GLUE: [char; 4] = ['"', '\\', ':', ' '];
const MINTED: [(&str, [&str; 2]); 2] = [
    (MESSAGE_ID_MARK, [MESSAGE_ID_MARK, RECEIPT_ID_MARK]),
    (AGENT_ID_MARK, [AGENT_ID_MARK, AGENT_RECORD_MARK]),
];

fn numbers_after<'a>(text: &'a str, mark: &'a str) -> impl Iterator<Item = u64> + 'a {
    text.match_indices(mark).filter_map(move |(at, _)| {
        let rest = text[at + mark.len()..].trim_start_matches(RECEIPT_ID_GLUE);
        let end = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        rest[..end].parse().ok()
    })
}

fn unnumbered(text: &str) -> String {
    [MESSAGE_ID_MARK, THREAD_ID_MARK, AGENT_ID_MARK]
        .iter()
        .fold(text.to_owned(), |text, mark| {
            let mut out = String::with_capacity(text.len());
            let mut rest = text.as_str();
            while let Some(at) = rest.find(mark) {
                let (head, tail) = rest.split_at(at + mark.len());
                out.push_str(head);
                rest = tail.trim_start_matches(|c: char| c.is_ascii_digit());
            }
            out.push_str(rest);
            out
        })
}

async fn held_ids(memory: &MemoryGates, plan: &Plan) -> Result<Vec<BTreeSet<u64>>, String> {
    let mut held = vec![BTreeSet::new(); MINTED.len()];
    for state in std::iter::once(ROOT).chain(plan.agents.iter().map(|agent| agent.state.as_str())) {
        let session = Session::new(state);
        if memory
            .tip(&session)
            .await
            .map_err(|error| format!("read {state}: {error}"))?
            .is_none()
        {
            continue;
        }
        let mut gated = Gated::default();
        memory
            .live(&session, &mut gated)
            .await
            .map_err(|error| format!("read {state}: {error}"))?;
        for record in &gated.gates {
            let text = String::from_utf8_lossy(record);
            for (kind, (_, marks)) in held.iter_mut().zip(MINTED) {
                for mark in marks {
                    kind.extend(numbers_after(&text, mark));
                }
            }
        }
    }
    Ok(held)
}

fn live_table() -> Vec<String> {
    vec![SPAWN.to_owned(), SEND.to_owned(), facts::SUBMIT.to_owned()]
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Family {
    Claude,
    Codex,
    Gemini,
}

type Called<'a> = (String, &'a str, serde_json::Value);

impl Family {
    const fn of(seed: u64) -> Self {
        if seed % 2 == 0 {
            Self::Claude
        } else {
            Self::Codex
        }
    }

    fn extract(self, listed: bool) -> Arc<dyn Extract> {
        let table = if listed { live_table() } else { Vec::new() };
        match self {
            Self::Claude => Arc::new(ClaudeExtract::new(table)),
            Self::Codex => Arc::new(CodexExtract::new(false, table)),
            Self::Gemini => Arc::new(nanocode_backend_antigravity::AntigravityExtract::new(table)),
        }
    }

    fn called(self, uses: &[Called<'_>]) -> serde_json::Value {
        match self {
            Self::Claude => json!({
                "role": "assistant",
                "content": uses
                    .iter()
                    .map(|(id, tool, input)| json!({"type": "tool_use", "id": id, "name": tool, "input": input}))
                    .collect::<Vec<_>>(),
            }),
            Self::Codex => json!({
                "id": format!("resp_{}", uses.first().map_or("", |(id, _, _)| id.as_str())),
                "output": uses
                    .iter()
                    .map(|(id, tool, input)| json!({"type": "function_call", "id": format!("fc_{id}"), "call_id": id, "name": tool, "arguments": input.to_string()}))
                    .collect::<Vec<_>>(),
            }),
            Self::Gemini => gemini::called(uses),
        }
    }

    fn said(self, text: &str) -> serde_json::Value {
        match self {
            Self::Claude => {
                json!({"role": "assistant", "content": [{"type": "text", "text": text}]})
            }
            Self::Codex => json!({
                "id": format!("resp_{ROOT_TURN}"),
                "output": [{"type": "message", "id": format!("msg_{ROOT_TURN}"), "role": "assistant", "content": [{"type": "output_text", "text": text}]}],
            }),
            Self::Gemini => gemini::said(text),
        }
    }
}

struct LiveEffects;

impl Tools for LiveEffects {
    fn effect(&self, tool: &str) -> EffectClass {
        if tool == facts::SUBMIT {
            EffectClass::Idempotent
        } else {
            EffectClass::External
        }
    }

    fn recover<'a>(
        &'a self,
        _tool: &'a str,
        _key: &'a nanocode_gatelog::Key,
    ) -> HostFuture<'a, Result<Recovery, String>> {
        Box::pin(async { Ok(Recovery::NotDispatched) })
    }
}

fn wired_output(text: &serde_json::Value) -> Result<Box<RawValue>, String> {
    raw(&json!({"output": text.to_string(), "success": true}))
}

#[derive(Clone)]
struct Body {
    child: u64,
    count: usize,
    messages: String,
    items: Vec<serde_json::Value>,
    minted: Vec<(usize, String)>,
    text: String,
}

struct Answers {
    seed: u64,
    bodies: nanocode_sync::Atom<Vec<Body>>,
}

impl Answers {
    fn new(seed: u64) -> Arc<Self> {
        Arc::new(Self {
            seed,
            bodies: nanocode_sync::Atom::default(),
        })
    }

    fn latency(&self, child: u64, at: usize) -> Duration {
        let mut rng = Rng::derive(self.seed ^ (child << u32::BITS) ^ at as u64, SCOPE);
        Duration::from_millis(rng.range(LIVE_MODEL_MS.0, LIVE_MODEL_MS.1))
    }
}

fn stripped(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(fields) => serde_json::Value::Object(
            fields
                .iter()
                .filter(|(key, _)| *key != CACHE_CONTROL)
                .map(|(key, value)| (key.clone(), stripped(value)))
                .collect(),
        ),
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(stripped).collect())
        }
        other => other.clone(),
    }
}

fn text_of(content: &serde_json::Value) -> String {
    match content {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Array(blocks) => blocks
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn task_of(messages: &[serde_json::Value]) -> Option<u64> {
    let first = messages.iter().find(|message| message["role"] == "user")?;
    let text = text_of(&first["content"]);
    let (_, after) = text.split_once(LIVE_TASK)?;
    let (id, _) = after.split_once(LIVE_TASK_END)?;
    id.parse().ok()
}

fn answered(messages: &[serde_json::Value]) -> bool {
    messages.last().is_some_and(|message| {
        message["role"] == "user"
            && message["content"].as_array().is_some_and(|blocks| {
                blocks
                    .iter()
                    .any(|block| block["type"] == "tool_result")
            })
    })
}

struct AnswerWire(Arc<Answers>);

impl HttpTransport for AnswerWire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let text = String::from_utf8_lossy(request.body.as_bytes()).into_owned();
            let body: serde_json::Value =
                serde_json::from_str(&text).expect("Claude sends a JSON request");
            let messages = body["messages"].as_array().cloned().unwrap_or_default();
            let child = task_of(&messages).expect("a live child names its task");
            let at = messages.len();
            self.0.bodies.update(|bodies| {
                bodies.push(Body {
                    child,
                    count: at,
                    messages: stripped(&serde_json::Value::Array(messages.clone())).to_string(),
                    items: messages.iter().map(stripped).collect(),
                    minted: Vec::new(),
                    text: text.clone(),
                });
            });
            nanocode_platform::sleep(self.0.latency(child, at)).await;
            let id = format!("{child}_{at}");
            let sse = if answered(&messages) {
                crate::server::events(
                    LIVE_MODEL,
                    &id,
                    &json!({"type": "text", "text": ""}),
                    Some(json!({"type": "text_delta", "text": LIVE_DONE})),
                    "end_turn",
                )
            } else {
                let input = json!({"output": format!("child {child} at {at}")}).to_string();
                crate::server::events(
                    LIVE_MODEL,
                    &id,
                    &json!({"type": "tool_use", "id": format!("toolu_{id}"), "name": facts::SUBMIT, "input": {}}),
                    Some(json!({"type": "input_json_delta", "partial_json": input})),
                    "tool_use",
                )
            };
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                crate::memory::event_stream(),
                Box::pin(nanocode_sync::stream::once(async { Ok(sse.into_bytes()) })),
            ))
        })
    }
}

fn codex_task(input: &[serde_json::Value]) -> Option<u64> {
    input
        .iter()
        .filter(|item| item["role"] == "user")
        .find_map(|item| {
            let text = text_of(&item["content"]);
            let (_, after) = text.split_once(LIVE_TASK)?;
            let (id, _) = after.split_once(LIVE_TASK_END)?;
            id.parse().ok()
        })
}

fn codex_spoken(input: &[serde_json::Value]) -> usize {
    1 + input
        .iter()
        .filter(|item| item["type"] == "function_call" || item["role"] == "assistant")
        .count()
}

fn codex_fresh(input: &mut [serde_json::Value], text: &mut String) {
    let spoken = input
        .iter()
        .rposition(|item| {
            item["type"] == "function_call"
                || item["type"] == "function_call_output"
                || item["role"] == "assistant"
        })
        .map_or(0, |at| at + 1);
    for (fresh, item) in input[spoken..].iter_mut().enumerate() {
        if let Some(id) = item.as_object_mut().and_then(|item| item.remove("id")) {
            if let Some(id) = id.as_str() {
                *text = text.replace(id, &format!("fresh_{fresh}"));
            }
        }
    }
}

struct CodexWire(Arc<Answers>);

impl nanocode::http::Layer for CodexWire {
    fn send<'a>(
        &'a self,
        request: nanocode::http::Request,
        _next: nanocode::http::Next<'a>,
    ) -> nanocode::http::BoxFuture<'a, Result<nanocode::http::Response, nanocode::http::Error>>
    {
        Box::pin(async move {
            let bytes = request.body.collect().await?;
            drop(request);
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let body: serde_json::Value =
                serde_json::from_str(&text).expect("Codex sends a JSON request");
            let input = body["input"].as_array().cloned().unwrap_or_default();
            let Some(child) = codex_task(&input) else {
                return Ok(nanocode::http::Response::new(
                    nanocode_http::types::StatusCode::BAD_REQUEST,
                    crate::memory::event_stream(),
                    Box::pin(nanocode_sync::stream::once(async {
                        Ok(json!({"error": {"type": "invalid_request_error", "message": "a live child request names no task"}}).to_string().into_bytes())
                    })),
                ));
            };
            let at = codex_spoken(&input);
            let answered = input
                .last()
                .is_some_and(|item| item["type"] == "function_call_output");
            let mut history = input.clone();
            let mut seen = text.clone();
            codex_fresh(&mut history, &mut seen);
            let minted: Vec<(usize, String)> = history
                .iter_mut()
                .enumerate()
                .filter(|(_, item)| item["role"] == "user" || item["role"] == "developer")
                .filter_map(|(at, item)| {
                    let id = item.as_object_mut()?.remove("id")?;
                    Some((at, id.as_str()?.to_owned()))
                })
                .collect();
            self.0.bodies.update(|bodies| {
                bodies.push(Body {
                    child,
                    count: at,
                    messages: serde_json::Value::Array(history.clone()).to_string(),
                    items: history.clone(),
                    minted: minted.clone(),
                    text: seen.clone(),
                });
            });
            nanocode_platform::sleep(self.0.latency(child, at)).await;
            let id = format!("{child}_{at}");
            let item = if answered {
                json!({"type": "message", "id": format!("msg_{id}"), "role": "assistant", "content": [{"type": "output_text", "text": LIVE_DONE}]})
            } else {
                json!({"type": "function_call", "id": format!("fc_{id}"), "call_id": format!("call_{id}"), "name": facts::SUBMIT, "arguments": json!({"output": format!("child {child} at {at}")}).to_string()})
            };
            let response = format!("resp_{id}");
            let events = [
                json!({"type": "response.created", "response": {"id": response}}),
                json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
                json!({"type": "response.completed", "response": {"id": response, "status": "completed", "output": [], "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}}),
            ];
            let sse: String = events
                .iter()
                .map(|event| {
                    format!(
                        "event: {}
data: {event}

",
                        event["type"].as_str().unwrap_or_default()
                    )
                })
                .collect();
            Ok(nanocode::http::Response::new(
                nanocode_http::types::StatusCode::OK,
                crate::memory::event_stream(),
                Box::pin(nanocode_sync::stream::once(async { Ok(sse.into_bytes()) })),
            ))
        })
    }
}

struct Via(nanocode_agent_core::AgentHandle);

impl nanocode_agent_core::backend::AgentFactory for Via {
    fn spawn(
        &self,
        _parent: nanocode_agent_core::AgentHandle,
        options: nanocode_agent_core::SpawnOptions,
        host_context: Option<Arc<str>>,
    ) -> nanocode_agent_core::backend::BackendFuture<
        nanocode_agent_core::Result<(nanocode_agent_core::Agent, nanocode_agent_core::AgentEvents)>,
    > {
        let host = self.0.clone();
        Box::pin(async move {
            host.spawn_native_with_host_context(options, host_context)
                .await
        })
    }
}

fn ledgers(plan: &Plan) -> Vec<u64> {
    std::iter::once(ROOT)
        .chain(plan.fork.as_ref().map(|fork| fork.parent.as_str()))
        .map(|parent| Session::new(facts::spawns_state(parent)).key())
        .collect()
}

fn live_facts(
    memory: &Arc<MemoryGates>,
    crash: Crash,
    family: Family,
    plan: &Plan,
) -> (Arc<GateFacts>, Arc<CrashGates>) {
    let crashing = ledger_store(memory, crash, ledgers(plan));
    let facts = GateFacts::new(GateConfig {
        store: crashing.clone(),
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: family.extract(plan.listed),
        tools: Arc::new(LiveEffects),
        workspace: None,
    });
    (Arc::new(facts), crashing)
}

async fn put_live(facts: &GateFacts, state: &str, fact: StoredFact) -> Result<u64, String> {
    let log = facts.log(state);
    put(&*log, log.last(), fact)
        .await
        .map_err(|error| format!("{state}: {error}"))
}

async fn done_of(facts: &Arc<GateFacts>, state: &str) -> Result<Done, String> {
    let replay = facts
        .log(state)
        .replay()
        .await
        .map_err(|error| format!("replay {state}: {error}"))?;
    let uses = nanocode::gates::gate_children(facts).calls;
    let mut done = Done::default();
    for (_, fact) in &replay.facts {
        match fact {
            Fact::Input(input) => {
                done.inputs.insert(input.turn.clone());
            }
            Fact::ModelOut(ModelOut {
                response: Value::Inline(response),
                ..
            }) => done
                .uses
                .extend(uses.uses(response)?.into_iter().map(|call| call.id)),
            Fact::EffectResult(result) => {
                done.results.insert(result.call_id.clone());
            }
            Fact::Marker(Marker::Status {
                turn,
                status: TurnStatus::Finished { .. },
            }) => {
                done.finished.insert(turn.clone());
            }
            _ => {}
        }
    }
    Ok(done)
}

type AgentIds = BTreeMap<String, nanocode_subagents::AgentId>;

struct Live {
    facts: Arc<GateFacts>,
    root: nanocode_agent_core::AgentHandle,
    registry: Arc<nanocode_subagents::Registry>,
    control: nanocode_subagents::SubagentControl,
    updates: nanocode_sync::mpsc::UnboundedReceiver<nanocode_subagents::ScopedAgentUpdate>,
    _host: nanocode::Agent,
    _runtime: Option<nanocode::Nanocode>,
    _session: nanocode_durability::DurableSession,
}

async fn claude_host(
    facts: &Arc<GateFacts>,
    answers: &Arc<Answers>,
    registry: &Arc<nanocode_subagents::Registry>,
    model: &str,
) -> Result<(nanocode::Agent, nanocode_agent_core::AgentHandle), String> {
    let state = nanocode_durability::DurableSession::open(
        nanocode_gates::GateStateStore::new(Arc::clone(facts)),
        LIVE_HOST,
    )
    .await
    .map_err(|error| format!("open the Claude host: {error}"))?;
    let client = ClaudeClient::messages_api(
        "http://model.sim/v1",
        "sk-sim",
        LIVE_RESPONSE_TIMEOUT,
        LIVE_RESPONSE_TIMEOUT,
    )
    .map_err(|error| error.to_string())?
    .with_transport(AnswerWire(Arc::clone(answers)));
    let host = Arc::new(nanocode_sync::Slot::default());
    let kept = Arc::clone(&host);
    let delegated = Arc::clone(registry);
    let (agent, _): (nanocode::Agent, _) = Claude::builder(client, model)
        .session_id(LIVE_HOST)
        .tools_factory(move |handle| {
            if handle.session_id() == LIVE_HOST {
                kept.put(handle.clone());
            }
            nanocode_subagents::install_claude_tools(
                ClaudeTools::new(),
                handle,
                Arc::clone(&delegated),
            )
        })
        .durability(state)
        .await
        .map_err(|error| format!("durability: {error}"))?
        .build()
        .map_err(|error| format!("build the Claude host: {error}"))?;
    let handle = host
        .take()
        .ok_or("the Claude host built no tools for its own session")?;
    Ok((agent, handle))
}

async fn codex_host(
    facts: &Arc<GateFacts>,
    answers: &Arc<Answers>,
    registry: &Arc<nanocode_subagents::Registry>,
    model: nanocode::codex::Model,
) -> Result<(nanocode::Agent, nanocode_agent_core::AgentHandle), String> {
    let state = nanocode_durability::DurableSession::open(
        nanocode_gates::GateStateStore::new(Arc::clone(facts)),
        LIVE_HOST,
    )
    .await
    .map_err(|error| format!("open the Codex host: {error}"))?;
    let openai = nanocode::OpenAi::builder(nanocode::codex::OpenAiAuth::api_key("sk-sim"))
        .api_base_url("http://model.sim/v1")
        .transport(nanocode::codex::transport::ResponsesTransport::Https)
        .http_layer(CodexWire(Arc::clone(answers)))
        .model(model)
        .store(false)
        .build()
        .map_err(|error| format!("openai client: {error}"))?;
    let host = Arc::new(nanocode_sync::Slot::default());
    let kept = Arc::clone(&host);
    let delegated = Arc::clone(registry);
    let (agent, _): (nanocode::Agent, _) = nanocode::Agent::builder(openai)
        .workspace(std::env::temp_dir())
        .tools_factory(move |handle| {
            if handle.session_id() == LIVE_HOST {
                kept.put(handle.clone());
            }
            let direct = nanocode::Tools::builder()
                .without_defaults()
                .exposure(nanocode_tool_host::ToolExposure::DirectOnly)
                .build()?;
            nanocode_subagents::install_tools(direct, handle, Arc::clone(&delegated))
        })
        .durability(state)
        .await
        .map_err(|error| format!("durability: {error}"))?
        .build()
        .map_err(|error| format!("build the Codex host: {error}"))?;
    let handle = host
        .take()
        .ok_or("the Codex host built no tools for its own session")?;
    Ok((agent, handle))
}

async fn open_live(
    memory: &Arc<MemoryGates>,
    facts: Arc<GateFacts>,
    answers: &Arc<Answers>,
    family: Family,
    model: &str,
) -> Result<Live, String> {
    let session = nanocode_durability::DurableSession::open(
        nanocode_gates::GateStateStore::new(Arc::clone(&facts)),
        ROOT,
    )
    .await
    .map_err(|error| format!("open the facts-only root: {error}"))?;
    let (registry, control, updates) =
        nanocode_subagents::channel(nanocode_subagents::DEFAULT_MAX_SUBAGENTS);
    registry.keep_facts(
        ROOT,
        facts::Host {
            logs: Arc::clone(&facts) as Arc<dyn nanocode_durability_core::FactLogs>,
            calls: nanocode::gates::gate_children(&facts).calls,
            probe: Some(Arc::new(Tips(Arc::clone(memory)))),
        },
    );
    let (host, handle, runtime) = match family {
        Family::Claude => {
            let (host, handle) = claude_host(&facts, answers, &registry, model).await?;
            (host, handle, None)
        }
        Family::Codex => {
            let model = match model {
                LIVE_MODEL_MOVED => nanocode::codex::Model::Sol,
                _ => nanocode::codex::Model::Luna,
            };
            let (host, handle) = codex_host(&facts, answers, &registry, model).await?;
            (host, handle, None)
        }
        Family::Gemini => {
            let host = gemini::host(&facts, answers, &registry).await?;
            (host.agent, host.handle, Some(host.runtime))
        }
    };
    let root = nanocode_agent_core::AgentHandle::new(
        ROOT,
        handle.harness_model(),
        Arc::new(Via(handle)),
    )
    .with_child_journal(Some(session.child_journal()));
    Ok(Live {
        facts,
        root,
        registry,
        control,
        updates,
        _host: host,
        _runtime: runtime,
        _session: session,
    })
}

fn spawn_input(agent: &Agent) -> serde_json::Value {
    json!({"role": format!("role {}", agent.id), "task": format!("{LIVE_TASK}{}{LIVE_TASK_END}", agent.id), "output_schema": {}})
}

async fn reported(memory: &MemoryGates, plan: &Plan) -> Result<(), String> {
    for _ in 0..LIVE_POLLS {
        let mut closed = true;
        for &at in &plan.roots {
            let durable = durable(memory, &plan.agents[at].state).await?;
            closed &= durable.prompts > 0 && durable.open == 0;
        }
        if closed {
            return Ok(());
        }
        nanocode_platform::sleep(LIVE_POLL).await;
    }
    Err("the live children never closed their first turns".to_owned())
}

async fn drive_live(
    live: &Live,
    memory: &MemoryGates,
    plan: &Plan,
    tree: Option<&Tree>,
    family: Family,
) -> Result<AgentIds, String> {
    let facts = &*live.facts;
    let done = done_of(&live.facts, ROOT).await?;
    let mut ids: AgentIds = tree
        .map(|tree| {
            tree.children
                .iter()
                .filter(|child| child.of.parent == ROOT)
                .map(|child| (child.of.call.clone(), child.of.agent_id))
                .collect()
        })
        .unwrap_or_default();
    if !done.inputs.contains(ROOT_TURN) {
        let prompt = Input {
            turn: ROOT_TURN.to_owned(),
            kind: nanocode_durability_core::InputKind::Prompt,
            value: raw(&json!("orchestrate"))?,
            metadata: raw(&json!({}))?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        };
        put_live(facts, ROOT, stored(prompt)).await?;
    }
    match plan.arm {
        Arm::Call => spawn_called(live, plan, tree, family, &done, &mut ids).await?,
        Arm::Batch | Arm::Observed => spawn_batch(live, plan, &mut ids).await?,
        Arm::Single => spawn_single(live, plan, &mut ids).await?,
    }
    if tree.is_none() && (!plan.sends.is_empty() || plan.fork.is_some()) {
        reported(memory, plan).await?;
    }
    if let Some(fork) = &plan.fork {
        fork_live(live, memory, plan, fork, tree).await?;
    }
    let to = |send: &Send| {
        ids.get(&plan.agents[send.to].call)
            .copied()
            .ok_or_else(|| format!("{} targets a child with no agent id", send.call))
    };
    let mut wave_zero_ids: BTreeMap<nanocode_subagents::AgentId, nanocode_subagents::MessageId> =
        BTreeMap::new();
    if let Some(tree) = tree {
        for send in plan.sends.iter().filter(|send| !send.after) {
            if let Ok(target_id) = to(send)
                && let Some(id) = tree
                    .sends
                    .iter()
                    .find(|sent| sent.parent == ROOT && sent.call == send.call)
                    .and_then(|sent| sent.id)
            {
                wave_zero_ids.entry(target_id).or_insert(id);
            }
        }
    }
    for after in [false, true] {
        let wave: Vec<&Send> = plan
            .sends
            .iter()
            .filter(|send| send.after == after)
            .collect();
        if wave.is_empty() {
            continue;
        }
        if after {
            delivered_live(memory, plan).await?;
        }
        let mut sends: Vec<Called<'_>> = Vec::with_capacity(wave.len());
        for send in &wave {
            let target_id = to(send)?;
            let reply_to = after
                .then(|| wave_zero_ids.get(&target_id).copied())
                .flatten();
            let input = match reply_to {
                Some(in_reply_to) => json!({
                    "agent_id": target_id,
                    "message": format!("message {}", send.call),
                    "in_reply_to": in_reply_to
                }),
                None => json!({"agent_id": target_id, "message": format!("message {}", send.call)}),
            };
            sends.push((send.call.clone(), SEND, input));
        }
        if wave.iter().any(|send| !done.uses.contains(&send.call)) {
            put_uses(facts, family, &sends).await?;
        }
        for send in wave {
            if done.results.contains(&send.call) {
                continue;
            }
            let target_id = to(send)?;
            let reply_to = after
                .then(|| wave_zero_ids.get(&target_id).copied())
                .flatten();
            let recovered = tree.and_then(|tree| facts::recovered(tree, ROOT, SEND, &send.call));
            let redelivered = tree.is_some_and(|tree| {
                tree.undelivered()
                    .any(|sent| sent.parent == ROOT && sent.call == send.call)
            });
            let mut receipt = json!({"state": "sent"});
            if !matches!(recovered, Some(Recovered::Delivered)) && !redelivered {
                let sent_receipt = live
                    .registry
                    .send_message(
                        ROOT,
                        Some(&send.call),
                        target_id,
                        nanocode_subagents::MessagePriority::Deferred,
                        nanocode_subagents::MessagePurpose::Coordinate,
                        reply_to,
                        format!("message {}", send.call),
                    )
                    .await
                    .map_err(|error| format!("send {}: {error}", send.call))?;
                if !after {
                    wave_zero_ids
                        .entry(target_id)
                        .or_insert(sent_receipt.message_id);
                }
                receipt = serde_json::to_value(&sent_receipt)
                    .map_err(|error| format!("send {} receipt: {error}", send.call))?;
            }
            put_live(
                facts,
                ROOT,
                Fact::EffectResult(EffectResult {
                    call_id: send.call.clone(),
                    output: Value::Inline(wired_output(&receipt)?),
                    duration_ns: None,
                    status: None,
                    structured_result: None,
                    tool: None,
                }),
            )
            .await?;
        }
    }
    if !done.finished.contains(ROOT_TURN) {
        let text = family.said("orchestrated");
        put_live(
            facts,
            ROOT,
            Fact::ModelOut(ModelOut {
                turn: ROOT_TURN.to_owned(),
                response: Value::Inline(raw(&text)?),
                content: None,
                duration_ns: None,
                attempt: None,
                replayed: false,
                time_to_first_event_ns: None,
                time_to_first_output_ns: None,
            }),
        )
        .await?;
        let last = facts.log(ROOT).last();
        put_live(
            facts,
            ROOT,
            Fact::Marker(Marker::Status {
                turn: ROOT_TURN.to_owned(),
                status: TurnStatus::Finished {
                    last,
                    outcome: Outcome::Completed,
                    result: raw(&json!("done"))?,
                    cost_usd: None,
                },
            }),
        )
        .await?;
    }
    Ok(ids)
}

async fn spawn_called(
    live: &Live,
    plan: &Plan,
    tree: Option<&Tree>,
    family: Family,
    done: &Done,
    ids: &mut AgentIds,
) -> Result<(), String> {
    let facts = &*live.facts;
    if plan
        .roots
        .iter()
        .any(|&at| !done.uses.contains(&plan.agents[at].call))
    {
        let spawns: Vec<Called<'_>> = plan
            .roots
            .iter()
            .map(|&at| {
                let agent = &plan.agents[at];
                (agent.call.clone(), SPAWN, spawn_input(agent))
            })
            .collect();
        put_uses(facts, family, &spawns).await?;
    }
    for &at in &plan.roots {
        let agent = &plan.agents[at];
        if done.results.contains(&agent.call) {
            continue;
        }
        let recovered = tree.and_then(|tree| facts::recovered(tree, ROOT, SPAWN, &agent.call));
        let id = match recovered {
            Some(Recovered::Started(id)) => id,
            Some(Recovered::Delivered) => {
                return Err(format!("a spawn of {} recovered as a delivery", agent.call));
            }
            Some(Recovered::NotDispatched) | None => {
                nanocode_subagents::start_agent_called(
                    &live.root,
                    &live.registry,
                    ROOT,
                    live_task(agent),
                    &agent.call,
                )
                .await
                .map_err(|error| format!("spawn {}: {error}", agent.call))?
                .agent_id
            }
        };
        ids.insert(agent.call.clone(), id);
        put_live(
            facts,
            ROOT,
            Fact::EffectResult(EffectResult {
                call_id: agent.call.clone(),
                output: Value::Inline(wired_output(
                    &json!({"agent_id": id, "role": format!("role {}", agent.id), "status": {"state": "running"}}),
                )?),
                duration_ns: None,
                status: None,
                structured_result: None,
                tool: None,
            }),
        )
        .await?;
    }
    Ok(())
}

fn live_task(agent: &Agent) -> nanocode_subagents::AgentTask {
    nanocode_subagents::AgentTask {
        role: format!("role {}", agent.id),
        task: format!("{LIVE_TASK}{}{LIVE_TASK_END}", agent.id),
        output_schema: json!({}),
    }
}

async fn spawn_batch(live: &Live, plan: &Plan, ids: &mut AgentIds) -> Result<(), String> {
    let missing = plan
        .roots
        .iter()
        .filter(|&&at| !ids.contains_key(&plan.agents[at].call))
        .count();
    if missing == 0 {
        return Ok(());
    }
    if missing != plan.roots.len() {
        return Err(format!(
            "a batch reopened {} of its {} children",
            plan.roots.len() - missing,
            plan.roots.len()
        ));
    }
    let tasks = plan
        .roots
        .iter()
        .map(|&at| live_task(&plan.agents[at]))
        .collect();
    let reports = if plan.arm == Arm::Observed {
        let seen = Arc::new(nanocode_sync::Atom::<Vec<String>>::default());
        let kept = Arc::clone(&seen);
        let reports = nanocode_subagents::start_agents_observed(
            &live.root,
            &live.registry,
            ROOT,
            tasks,
            move |session| kept.update(|seen| seen.push(session.to_owned())),
        )
        .await
        .map_err(|error| format!("start_agents_observed: {error}"))?;
        let derived: Vec<String> = plan
            .roots
            .iter()
            .map(|&at| plan.agents[at].state.clone())
            .collect();
        if *seen.get() != derived {
            return Err(format!(
                "start_agents_observed opened {:?}, not the derived sessions {derived:?}",
                seen.get()
            ));
        }
        reports
    } else {
        nanocode_subagents::start_agents(&live.root, &live.registry, ROOT, tasks)
            .await
            .map_err(|error| format!("start_agents: {error}"))?
    };
    for (&at, report) in plan.roots.iter().zip(reports) {
        ids.insert(plan.agents[at].call.clone(), report.agent_id);
    }
    Ok(())
}

async fn spawn_single(live: &Live, plan: &Plan, ids: &mut AgentIds) -> Result<(), String> {
    for &at in &plan.roots {
        let agent = &plan.agents[at];
        if ids.contains_key(&agent.call) {
            continue;
        }
        let report =
            nanocode_subagents::start_agent(&live.root, &live.registry, ROOT, live_task(agent))
                .await
                .map_err(|error| format!("start_agent {}: {error}", agent.call))?;
        ids.insert(agent.call.clone(), report.agent_id);
    }
    Ok(())
}

async fn fork_live(
    live: &Live,
    memory: &MemoryGates,
    plan: &Plan,
    fork: &Agent,
    tree: Option<&Tree>,
) -> Result<(), String> {
    if tree.is_some_and(|tree| tree.children.iter().any(|child| child.state == fork.state)) {
        return Ok(());
    }
    reported(memory, plan).await?;
    let mut handle = None;
    for _ in 0..LIVE_POLLS {
        handle = live.registry.agent_handle(&fork.parent);
        if handle.is_some() {
            break;
        }
        nanocode_platform::sleep(LIVE_POLL).await;
    }
    let handle = handle.ok_or("the forked child never registered its handle")?;
    nanocode_subagents::start_fork_agent(&handle, &live.registry, &fork.parent, live_task(fork))
        .await
        .map_err(|error| format!("fork {}: {error}", fork.parent))?;
    Ok(())
}

async fn put_uses(facts: &GateFacts, family: Family, calls: &[Called<'_>]) -> Result<(), String> {
    let seq = put_live(
        facts,
        ROOT,
        Fact::ModelOut(ModelOut {
            turn: ROOT_TURN.to_owned(),
            response: Value::Inline(raw(&family.called(calls))?),
            content: None,
            duration_ns: None,
            attempt: None,
            replayed: false,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
        }),
    )
    .await?;
    for (block, (id, tool, _)) in calls.iter().enumerate() {
        put_live(
            facts,
            ROOT,
            Fact::Intent(Intent {
                turn: Some(ROOT_TURN.to_owned()),
                call_id: id.clone(),
                tool: (*tool).to_owned(),
                target: IntentTarget::ToolUse(BlockRef {
                    model_out: seq,
                    block: u32::try_from(block).map_err(|error| error.to_string())?,
                }),
                cell: false,
            }),
        )
        .await?;
    }
    Ok(())
}

async fn delivered_live(memory: &MemoryGates, plan: &Plan) -> Result<(), String> {
    for _ in 0..LIVE_POLLS {
        let mut delivered = true;
        for send in plan.sends.iter().filter(|send| !send.after) {
            let text = format!("message {}", send.call);
            delivered &= durable(memory, &plan.agents[send.to].state)
                .await?
                .messages
                .iter()
                .any(|message| String::from_utf8_lossy(message).contains(&text));
        }
        if delivered {
            return Ok(());
        }
        nanocode_platform::sleep(LIVE_POLL).await;
    }
    Err("the live children never took the first sends before the later ones".to_owned())
}

async fn settle_live(live: &Live, memory: &MemoryGates, plan: &Plan) -> Result<(), String> {
    if settled_live(live, memory, plan).await? {
        return Ok(());
    }
    let mut seen = Vec::new();
    for &at in &plan.roots {
        let durable = durable(memory, &plan.agents[at].state).await?;
        seen.push((durable.prompts, durable.open, durable.messages.len(), durable.empty));
    }
    Err(format!(
        "the live children's turns never all closed in their gate logs: {seen:?} for {} sends",
        plan.sends.len()
    ))
}

async fn settled_live(live: &Live, memory: &MemoryGates, plan: &Plan) -> Result<bool, String> {
    for _ in 0..LIVE_POLLS {
        let mut open = 0;
        let mut delivered = true;
        for &at in &plan.roots {
            let durable = durable(memory, &plan.agents[at].state).await?;
            open += durable.open + u64::from(durable.prompts == 0);
            delivered &= plan.sends.iter().filter(|send| send.to == at).all(|send| {
                let text = format!("message {}", send.call);
                durable
                    .messages
                    .iter()
                    .any(|message| String::from_utf8_lossy(message).contains(&text))
            });
        }
        let listed = live
            .registry
            .directory(ROOT, true, false)
            .await
            .map_err(|error| format!("list the live children: {error}"))?;
        let idle = listed.iter().all(|entry| !entry.status.is_active());
        let forked = match &plan.fork {
            None => true,
            Some(fork) => {
                let durable = durable(memory, &fork.state).await?;
                (durable.prompts > 0 && durable.open == 0)
                    || listed.iter().any(|entry| {
                        entry.agent_id == nanocode_subagents::AgentId::new(fork.id)
                            && matches!(
                                entry.status,
                                nanocode_subagents::AgentStatus::Failed { .. }
                            )
                    })
            }
        };
        if open == 0 && delivered && idle && forked {
            return Ok(true);
        }
        nanocode_platform::sleep(LIVE_POLL).await;
    }
    Ok(false)
}

#[derive(Default)]
struct Spoken {
    outputs: u64,
    closes: u64,
    failed: Vec<String>,
    submitted: Option<serde_json::Value>,
}

async fn spoken(
    memory: &MemoryGates,
    state: &str,
    family: Family,
    listed: bool,
) -> Result<Spoken, String> {
    let session = Session::new(state);
    let mut spoken = Spoken::default();
    if memory
        .tip(&session)
        .await
        .map_err(|error| format!("read {state}: {error}"))?
        .is_none()
    {
        return Ok(spoken);
    }
    let extract = family.extract(listed);
    let mut gated = Gated::default();
    memory
        .live(&session, &mut gated)
        .await
        .map_err(|error| format!("read {state}: {error}"))?;
    for record in &gated.gates {
        let decoded = nanocode_gatelog::decode(session.key(), record)
            .map_err(|error| format!("decode a gate of {state}: {error:?}"))?;
        for entry in decoded.entries {
            match entry {
                Entry::Output { blocks, .. } => {
                    spoken.outputs += 1;
                    for at in 0..blocks.len() {
                        let arguments =
                            match (nanocode_gates::used(&*extract, &blocks, at), &blocks[at]) {
                                (Some(used), Block::ToolUse { input, .. })
                                    if used.tool == facts::SUBMIT =>
                                {
                                    extract.arguments(input)?
                                }
                                (Some(used), Block::Native(native))
                                    if used.tool == facts::SUBMIT =>
                                {
                                    extract.unlisted_arguments(native)?
                                }
                                _ => continue,
                            };
                        let input: serde_json::Value = serde_json::from_slice(&arguments)
                            .map_err(|error| format!("{state} submitted {error}"))?;
                        spoken.submitted = Some(input["output"].clone());
                    }
                }
                Entry::Close(outcome) => {
                    spoken.closes += 1;
                    if outcome != nanocode_gatelog::Outcome::Completed {
                        spoken.failed.push(format!("{outcome:?}"));
                    }
                }
                _ => {}
            }
        }
    }
    Ok(spoken)
}

struct Ran {
    gates: Arc<CrashGates>,
    ids: AgentIds,
    usage: nanocode_agent_core::AgentUsage,
}

async fn live_run(
    plan: &Plan,
    memory: &Arc<MemoryGates>,
    crash: Crash,
    answers: &Arc<Answers>,
    family: Family,
) -> Result<Ran, String> {
    let (facts, crashing) = live_facts(memory, crash, family, plan);
    let live = open_live(memory, facts, answers, family, LIVE_MODEL).await?;
    let ids = drive_live(&live, memory, plan, None, family).await?;
    settle_live(&live, memory, plan).await?;
    let (_, &first) = ids.first_key_value().ok_or("a live plan needs a child")?;
    let usage = live
        .control
        .agents(ROOT)
        .await
        .map_err(|error| format!("list the settled children: {error}"))?
        .into_iter()
        .find(|entry| entry.agent_id == first)
        .ok_or("the live directory lacks the first child")?
        .usage;
    live.control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close the live children: {error}"))?;
    Ok(Ran {
        gates: crashing,
        ids,
        usage,
    })
}

async fn live_moved(
    plan: &Plan,
    memory: &Arc<MemoryGates>,
    answers: &Arc<Answers>,
    family: Family,
    reference: &Ran,
) -> Result<bool, String> {
    let ids = &reference.ids;
    let (facts, counted) = live_facts(memory, Crash::Never, family, plan);
    let live = open_live(memory, facts, answers, family, LIVE_MODEL).await?;
    let before = counted.appends.load(Ordering::Acquire);
    let _tools = nanocode_subagents::install_tools(
        nanocode::Tools::default(),
        live.root.clone(),
        Arc::clone(&live.registry),
    )
    .map_err(|error| format!("register the moved root session: {error}"))?;
    let mut sessions: BTreeMap<_, _> = ids.values().map(|&id| (id, ROOT.to_owned())).collect();
    let stale = live
        .control
        .reopen_moved_facts(ROOT, &sessions)
        .await
        .map_err(|error| format!("reopen the stale child numbers: {error}"))?;
    if !stale.is_empty() {
        return Ok(false);
    }
    let (call, &id) = ids.first_key_value().ok_or("a live plan needs a child")?;
    sessions.insert(id, facts::child_state(ROOT, call));
    let held = live
        .control
        .reopen_moved_facts(ROOT, &sessions)
        .await
        .map_err(|error| format!("reopen the selected session: {error}"))?;
    let listed = live
        .control
        .agents(ROOT)
        .await
        .map_err(|error| format!("list the selected session: {error}"))?;
    if let Some(entry) = listed.first()
        && entry.agent_id == id
        && entry.usage != reference.usage
    {
        return Err(format!(
            "child {id} usage changed after reopen: {:?} before, {:?} after",
            reference.usage, entry.usage
        ));
    }
    Ok(held == [id]
        && matches!(listed.as_slice(), [entry] if entry.agent_id == id && !entry.status.is_active())
        && counted.appends.load(Ordering::Acquire) == before)
}

struct Listed {
    expected: BTreeSet<nanocode_subagents::AgentId>,
    listed: BTreeSet<nanocode_subagents::AgentId>,
    running: Vec<nanocode_subagents::AgentId>,
    appended: u64,
}

async fn live_listed(
    plan: &Plan,
    memory: &Arc<MemoryGates>,
    answers: &Arc<Answers>,
    family: Family,
    model: &str,
) -> Result<Listed, String> {
    let (facts, counted) = live_facts(memory, Crash::Never, family, plan);
    let live = open_live(memory, facts, answers, family, model).await?;
    let before = counted.appends.load(Ordering::Acquire);
    let tree = nanocode_subagents::list_facts(&live.root, &live.registry, ROOT)
        .await
        .map_err(|error| format!("list the crashed task tree: {error}"))?;
    let entries = live
        .registry
        .directory(ROOT, true, false)
        .await
        .map_err(|error| format!("list the crashed children: {error}"))?;
    for _ in 0..LIVE_SETTLE {
        nanocode_platform::sleep(LIVE_POLL).await;
    }
    Ok(Listed {
        expected: tree
            .children
            .iter()
            .filter(|child| child.acknowledged || child.started)
            .map(|child| child.of.agent_id)
            .collect(),
        listed: entries.iter().map(|entry| entry.agent_id).collect(),
        running: entries
            .iter()
            .filter(|entry| matches!(entry.status, nanocode_subagents::AgentStatus::Running))
            .map(|entry| entry.agent_id)
            .collect(),
        appended: counted.appends.load(Ordering::Acquire) - before,
    })
}

fn judge_listed(run: &mut Run, listed: &Listed) {
    run.checked(Invariant::D1);
    if listed.listed != listed.expected {
        run.fail(
            Invariant::D1,
            format!(
                "subagents live: a listing reopen after the crash lists agents {:?}, yet the gate logs hold {:?}",
                listed.listed, listed.expected
            ),
        );
    }
    run.checked(Invariant::D3);
    if listed.appended > 0 || !listed.running.is_empty() {
        run.fail(
            Invariant::D3,
            format!(
                "subagents live: a listing reopen ran agents {:?} and appended {} gate log facts",
                listed.running, listed.appended
            ),
        );
    }
}

struct Reopened {
    reopened: Tree,
    tree: Tree,
    fork_failed: bool,
    ids: AgentIds,
    rerun: Vec<String>,
    settled: Vec<(String, serde_json::Value)>,
    converged: bool,
}

async fn live_reopened(
    plan: &Plan,
    memory: &Arc<MemoryGates>,
    answers: &Arc<Answers>,
    family: Family,
    model: &str,
) -> Result<Reopened, String> {
    let (facts, _) = live_facts(memory, Crash::Never, family, plan);
    let mut live = open_live(memory, facts, answers, family, model).await?;
    let reopened = nanocode_subagents::reopen_facts(&live.root, &live.registry, ROOT)
        .await
        .map_err(|error| format!("reopen the live task tree: {error}"))?;
    let listed = live
        .registry
        .directory(ROOT, true, false)
        .await
        .map_err(|error| format!("list the reopened children: {error}"))?;
    let settled = reopened
        .children
        .iter()
        .filter(|child| child.started && child.open.is_none())
        .filter_map(|child| {
            let entry = listed
                .iter()
                .find(|entry| entry.agent_id == child.of.agent_id)?;
            match &entry.status {
                nanocode_subagents::AgentStatus::Completed { output } => {
                    Some((child.state.clone(), output.clone()))
                }
                nanocode_subagents::AgentStatus::Failed { .. } => {
                    Some((child.state.clone(), serde_json::Value::Null))
                }
                _ => None,
            }
        })
        .collect();
    let ids = drive_live(&live, memory, plan, Some(&reopened), family).await?;
    let converged = settled_live(&live, memory, plan).await?;
    let fork_failed = plan.fork.as_ref().is_some_and(|fork| {
        reopened
            .children
            .iter()
            .any(|child| child.state == fork.state && !child.started)
    }) && live
        .registry
        .directory(ROOT, true, false)
        .await
        .map_err(|error| format!("list the reopened children: {error}"))?
        .iter()
        .any(|entry| {
            plan.fork
                .as_ref()
                .is_some_and(|fork| entry.agent_id == nanocode_subagents::AgentId::new(fork.id))
                && matches!(entry.status, nanocode_subagents::AgentStatus::Failed { .. })
        });
    let tree = facts::rebuild(
        &*live.facts,
        &*nanocode::gates::gate_children(&live.facts).calls,
        None,
        ROOT,
        false,
    )
    .await
    .map_err(|error| format!("rebuild the live task tree: {error}"))?;
    let mut ran = BTreeSet::new();
    while let Ok(update) = live.updates.try_recv() {
        if let nanocode_subagents::AgentUpdate::Status {
            id,
            status: nanocode_subagents::AgentStatus::Running,
        } = update.update
        {
            ran.insert(id);
        }
    }
    live.control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close the live children: {error}"))?;
    let rerun: Vec<String> = reopened
        .children
        .iter()
        .filter(|child| child.started && child.open.is_none() && ran.contains(&child.of.agent_id))
        .filter(|child| {
            plan.sends.iter().all(|send| {
                plan.agents[send.to].state != child.state
                    || reopened
                        .delivered
                        .contains(&(child.state.clone(), ROOT.to_owned(), send.call.clone()))
            })
        })
        .map(|child| child.of.call.clone())
        .collect();
    Ok(Reopened {
        reopened,
        tree,
        fork_failed,
        ids,
        rerun,
        settled,
        converged,
    })
}

fn judge_live(run: &mut Run, plan: &Plan, tree: &Tree, ids: &AgentIds, logs: &[Durable]) {
    for (at, &index) in plan.roots.iter().enumerate() {
        let agent = &plan.agents[index];
        let call = &agent.call;
        let id = ids.get(call);
        run.checked(Invariant::D1);
        let rebuilt = tree.children.iter().find(|child| child.of.call == *call);
        if rebuilt.is_none_or(|child| {
            !child.started
                || !child.acknowledged
                || child.state != agent.state
                || child.of.parent != ROOT
                || Some(&child.of.agent_id) != id
        }) {
            run.fail(
                Invariant::D1,
                format!("subagents live: the registry spawned agent {id:?} for {call} at {}, yet the gate logs rebuild {rebuilt:?}", agent.state),
            );
        }
        run.checked(Invariant::D3);
        if logs[at].prompts > 1 || logs[at].empty > 0 {
            run.fail(
                Invariant::D3,
                format!(
                    "subagents live: child {call} started {} times and ran {} turns with no new input",
                    logs[at].prompts, logs[at].empty
                ),
            );
        }
        let messages = plan
            .sends
            .iter()
            .filter(|send| send.to == index)
            .filter(|send| {
                tree.delivered
                    .contains(&(agent.state.clone(), ROOT.to_owned(), send.call.clone()))
            })
            .count();
        let expected = plan.sends.iter().filter(|send| send.to == index).count();
        let distinct: BTreeSet<&Vec<u8>> = logs[at].messages.iter().collect();
        run.checked(Invariant::D2);
        if logs[at].prompts != 1
            || messages != expected
            || distinct.len() != logs[at].messages.len()
            || logs[at].open > 0
        {
            run.fail(
                Invariant::D2,
                format!(
                    "subagents live: child {call} logged {} prompts, {messages} of {expected} sends in {} message inputs ({} distinct) and {} unclosed inputs",
                    logs[at].prompts,
                    logs[at].messages.len(),
                    distinct.len(),
                    logs[at].open
                ),
            );
        }
    }
    run.checked(Invariant::D3);
    if tree.undelivered().next().is_some() {
        run.fail(
            Invariant::D3,
            format!(
                "subagents live: sends the registry delivered rebuild as undelivered: {:?}",
                tree.undelivered()
                    .map(|sent| &sent.call)
                    .collect::<Vec<_>>()
            ),
        );
    }
}

fn judge_fork(run: &mut Run, plan: &Plan, reopened: &Reopened, log: &Durable) {
    let Some(fork) = &plan.fork else {
        return;
    };
    run.cover("subagents_live_fork");
    let held: Vec<&nanocode_subagents::facts::Child> = reopened
        .tree
        .children
        .iter()
        .filter(|child| child.state == fork.state)
        .collect();
    run.checked(Invariant::D1);
    if held.len() != 1
        || held.iter().any(|child| {
            !child.acknowledged
                || child.of.parent != fork.parent
                || child.origin != (facts::Origin::Spawned { fork: true })
        })
    {
        run.fail(
            Invariant::D1,
            format!(
                "subagents live: the fork of {} rebuilds as {held:?}",
                fork.parent
            ),
        );
        return;
    }
    let unrecorded = reopened
        .reopened
        .children
        .iter()
        .any(|child| child.state == fork.state && !child.started);
    if unrecorded {
        run.cover("subagents_live_fork_unrecorded");
        run.checked(Invariant::D3);
        if log.prompts > 0 || !reopened.fork_failed {
            run.fail(
                Invariant::D3,
                format!(
                    "subagents live: the fork of {} reopened before its first turn was recorded, yet it ran {} prompts and failed: {}",
                    fork.parent, log.prompts, reopened.fork_failed
                ),
            );
        }
        return;
    }
    if reopened
        .reopened
        .children
        .iter()
        .any(|child| child.state == fork.state && child.started)
    {
        run.cover("subagents_live_fork_restored");
    }
    run.checked(Invariant::D1);
    if !held.iter().all(|child| child.started) {
        run.fail(
            Invariant::D1,
            format!("subagents live: the fork of {} never started", fork.parent),
        );
    }
    run.checked(Invariant::D3);
    if log.prompts != 1 || log.open > 0 || log.empty > 0 {
        run.fail(
            Invariant::D3,
            format!(
                "subagents live: the fork of {} logged {} prompts, {} unclosed inputs and {} empty turns",
                fork.parent, log.prompts, log.open, log.empty
            ),
        );
    }
}

fn judge_spoken(
    run: &mut Run,
    plan: &Plan,
    spoken: &[Spoken],
    crashed: &[Spoken],
    settled: &[(String, serde_json::Value)],
) {
    for (at, &index) in plan.roots.iter().enumerate() {
        let agent = &plan.agents[index];
        run.checked(Invariant::D1);
        if spoken[at].outputs < spoken[at].closes {
            run.fail(
                Invariant::D1,
                format!(
                    "subagents live: child {} closed {} turns in its gate log with only {} model outputs",
                    agent.call, spoken[at].closes, spoken[at].outputs
                ),
            );
        }
    }
    for (state, output) in settled {
        let Some(at) = plan
            .roots
            .iter()
            .position(|&index| plan.agents[index].state == *state)
        else {
            continue;
        };
        run.cover("subagents_live_settled_output");
        run.checked(Invariant::D1);
        if crashed[at].submitted.as_ref() != Some(output) {
            run.fail(
                Invariant::D1,
                format!(
                    "subagents live: child {} reopened as completed with {output}, yet its gate log's last submitted result is {:?}",
                    plan.agents[plan.roots[at]].call, crashed[at].submitted
                ),
            );
        }
    }
}

fn delivers(plan: &Plan, item: &serde_json::Value) -> Option<Vec<String>> {
    let content = match item.get("parts") {
        Some(parts) => parts,
        None => &item["content"],
    };
    let answers = content.as_array().is_some_and(|blocks| {
        blocks
            .iter()
            .any(|block| block["type"] == "tool_result" || block.get("functionResponse").is_some())
    });
    if item["role"] != "user" || answers {
        return None;
    }
    let text = text_of(content);
    Some(
        plan.sends
            .iter()
            .map(|send| format!("message {}", send.call))
            .chain(std::iter::once(LIVE_TASK.to_owned()))
            .filter(|said| text.contains(said.as_str()))
            .collect(),
    )
}
fn shared(left: &Body, right: &Body) -> usize {
    left.items
        .iter()
        .zip(&right.items)
        .take_while(|(left, right)| left == right)
        .count()
}

fn renumbered(
    plan: &Plan,
    held: &[BTreeSet<u64>],
    live: &serde_json::Value,
    resumed: &serde_json::Value,
) -> bool {
    let delivery = delivers(plan, live).is_some();
    let (live, resumed) = (live.to_string(), resumed.to_string());
    delivery
        && unnumbered(&live) == unnumbered(&resumed)
        && MINTED.iter().zip(held).all(|((mark, _), held)| {
            let (live, resumed): (Vec<u64>, Vec<u64>) = (
                numbers_after(&live, mark).collect(),
                numbers_after(&resumed, mark).collect(),
            );
            live.len() == resumed.len()
                && live.iter().zip(&resumed).all(|(live, resumed)| {
                    live == resumed
                        || (held.last().is_none_or(|last| resumed > last) && !held.contains(live))
                })
        })
}

fn judge_bodies(
    run: &mut Run,
    plan: &Plan,
    seen: &[&[Body]],
    resumed: &[Body],
    family: Family,
    held: &[BTreeSet<u64>],
) {
    for body in resumed {
        let exact = seen.iter().find_map(|bodies| {
            bodies
                .iter()
                .find(|other| other.child == body.child && other.messages == body.messages)
        });
        run.checked(Invariant::D5);
        let Some(before) = exact else {
            let closest = seen
                .iter()
                .flat_map(|bodies| bodies.iter())
                .filter(|other| other.child == body.child)
                .max_by_key(|other| shared(other, body));
            let regrouped = closest.is_some_and(|other| {
                let at = shared(other, body);
                match (other.items.get(at), body.items.get(at)) {
                    (Some(left), Some(right)) => {
                        let (left, right) = (delivers(plan, left), delivers(plan, right));
                        left.is_some() && right.is_some() && left != right
                    }
                    _ => false,
                }
            });
            if regrouped {
                run.cover("subagents_live_resumed_regrouped");
                continue;
            }
            if closest.is_some_and(|other| {
                let at = shared(other, body);
                matches!(
                    (other.items.get(at), body.items.get(at)),
                    (Some(live), Some(minted)) if renumbered(plan, held, live, minted)
                )
            }) {
                run.cover("subagents_live_resumed_renumbered");
                continue;
            }
            let at = closest.map_or(0, |other| shared(other, body));
            run.fail(
                Invariant::D5,
                format!(
                    "subagents live: child {}'s resumed request ({} items) leaves every live one at item {at}, where it is not a regrouped delivery: {:?} against {:?}",
                    body.child,
                    body.items.len(),
                    body.items.get(at).map(|item| item.to_string().chars().take(LIVE_SHOWN).collect::<String>()),
                    closest
                        .and_then(|other| other.items.get(at))
                        .map(|item| item.to_string().chars().take(LIVE_SHOWN).collect::<String>())
                ),
            );
            continue;
        };
        match family {
            Family::Claude => {
                run.cover("subagents_live_request_identical");
                if body.count > 1 {
                    run.cover("subagents_live_resumed_history_identical");
                }
            }
            Family::Codex => {
                run.cover("subagents_live_codex_request_identical");
                if body
                    .items
                    .iter()
                    .any(|item| item["role"] == "assistant" || item["type"] == "function_call")
                {
                    run.cover("subagents_live_codex_resumed_history_identical");
                }
            }
            Family::Gemini => {
                run.cover("subagents_live_gemini_request_identical");
                if body.items.iter().any(|item| item["role"] == "model") {
                    run.cover("subagents_live_gemini_resumed_history_identical");
                }
            }
        }
        let durable: BTreeSet<(usize, &str)> = seen[0]
            .iter()
            .filter(|other| other.child == body.child)
            .flat_map(|other| other.minted.iter().map(|(at, id)| (*at, id.as_str())))
            .collect();
        let text = body
            .minted
            .iter()
            .filter(|(at, id)| {
                durable.contains(&(*at, id.as_str()))
                    || durable.iter().all(|(_, held)| *held != id.as_str())
            })
            .filter_map(|(at, id)| {
                let (_, live) = before.minted.iter().find(|(seen, _)| seen == at)?;
                Some((id, live))
            })
            .fold(body.text.clone(), |text, (id, live)| {
                text.replace(id.as_str(), live)
            });
        if before.text != text {
            let at = before
                .text
                .bytes()
                .zip(text.bytes())
                .take_while(|(left, right)| left == right)
                .count();
            run.fail(
                Invariant::D5,
                format!(
                    "subagents live: child {}'s resumed request differs from its live one at byte {at}: {:?} vs {:?}",
                    body.child,
                    before.text.get(at..).map(|rest| rest.chars().take(80).collect::<String>()),
                    text.get(at..).map(|rest| rest.chars().take(80).collect::<String>())
                ),
            );
        }
    }
}

async fn live_logs(
    memory: &MemoryGates,
    plan: &Plan,

    family: Family,
) -> Result<(Vec<Durable>, Vec<Spoken>), String> {
    let mut logs = Vec::new();
    let mut said = Vec::new();
    for &at in &plan.roots {
        logs.push(durable(memory, &plan.agents[at].state).await?);
        said.push(spoken(memory, &plan.agents[at].state, family, plan.listed).await?);
    }
    Ok((logs, said))
}

fn ledgered(run: &mut Run, plan: &Plan) -> Plan {
    const ARMS: [Arm; 5] = [Arm::Call, Arm::Call, Arm::Batch, Arm::Observed, Arm::Single];
    let mut plan = plan.clone();
    plan.arm = ARMS[run.rng.pick(ARMS.len())];
    match plan.arm {
        Arm::Call => {}
        Arm::Batch => run.cover("subagents_live_batch"),
        Arm::Observed => run.cover("subagents_live_batch_observed"),
        Arm::Single => run.cover("subagents_live_single"),
    }
    for (index, &at) in plan.roots.iter().enumerate() {
        let call = match plan.arm {
            Arm::Call => continue,
            Arm::Batch | Arm::Observed => facts::spawn_call(0, index as u64),
            Arm::Single => facts::spawn_call(index as u64, 0),
        };
        plan.agents[at].state = facts::child_state(ROOT, &call);
        plan.agents[at].call = call;
    }
    if run.rng.below(2) == 0 {
        let first = plan.roots[0];
        let parent = plan.agents[first].state.clone();
        let call = facts::spawn_call(0, 0);
        plan.sends.retain(|send| send.to != first);
        plan.fork = Some(Agent {
            state: facts::child_state(&parent, &call),
            parent,
            call,
            id: plan.roots.len() as u64 + 1,
            sync: false,
            late: false,
            spawns: Vec::new(),
        });
    }
    let targets: Vec<usize> = plan
        .roots
        .iter()
        .copied()
        .filter(|&at| plan.fork.is_none() || at != plan.roots[0])
        .collect();
    if !targets.is_empty() && plan.sends.len() < 2 && run.rng.below(2) == 0 {
        run.cover("subagents_live_sends_added");
        while plan.sends.len() < 2 {
            let at = plan.sends.len();
            plan.sends.push(Send {
                call: format!("send-added-{at}"),
                to: targets[run.rng.pick(targets.len())],
                sync: run.rng.chance(SYNC_PPM),
                after: at > 0 && run.rng.chance(AFTER_PPM),
            });
        }
    }
    plan
}

fn live_scenario(run: &mut Run, plan: &Plan, family: Family) -> Result<(), String> {
    let plan = &ledgered(run, plan);
    let clock = Clock::new();
    let seed = run.seed;
    match family {
        Family::Claude => {}
        Family::Codex => run.cover("subagents_live_codex"),
        Family::Gemini => run.cover("subagents_live_gemini"),
    }
    if plan.sends.iter().any(|send| send.after) {
        run.cover("subagents_live_later_sends");
    }
    let reference = Arc::new(MemoryGates::new());
    let untouched = Answers::new(seed);
    let reference_run = finished(
        "the live registry run",
        crate::host::entered(seed, &clock, || {
            epoch(
                seed,
                &clock,
                live_run(plan, &reference, Crash::Never, &untouched, family),
            )
        }),
    )?;
    let selected = finished(
        "reopening only the named child session",
        crate::host::entered(seed, &clock, || {
            epoch(
                seed,
                &clock,
                live_moved(plan, &reference, &untouched, family, &reference_run),
            )
        }),
    )?;
    run.checked(Invariant::D3);
    if !selected {
        run.fail(
            Invariant::D3,
            "subagents live: a handoff changed a settled child or reopened the wrong session".into(),
        );
    }
    let counted = &reference_run.gates;
    let total = counted.appends.load(Ordering::Acquire);
    let children = counted.children.get();
    let lasts: Vec<u64> = counted.lasts.get().values().copied().collect();
    let deliveries = counted.deliveries.get();
    let spawns = counted.spawns.get();
    run.count("subagents_spawn_record_gates", spawns.len() as u64);
    run.count(
        "subagents_spawn_record_bytes",
        counted.spawn_bytes.load(Ordering::Acquire),
    );
    let sent = counted.sent.get();
    let crash = if sent.len() > 1 && run.rng.below(2) == 0 {
        LiveCrash::BetweenSends
    } else {
        LiveCrash::ALL[run.rng.pick(LiveCrash::ALL.len())]
    };
    let (at, after) = match crash {
        LiveCrash::BetweenSends => {
            run.cover("subagents_live_crash_between_sends");
            (sent[run.rng.pick(sent.len() - 1)], true)
        }
        LiveCrash::Spawned if !spawns.is_empty() => {
            run.cover("subagents_live_crash_after_spawn_record");
            (spawns[run.rng.pick(spawns.len())], true)
        }
        LiveCrash::Spawning if !spawns.is_empty() => {
            run.cover("subagents_live_crash_before_spawn_record");
            (spawns[run.rng.pick(spawns.len())], false)
        }
        LiveCrash::Reply if !plan.sends.is_empty() => {
            run.cover("subagents_live_crash_after_reply");
            (counted.root_last.load(Ordering::Acquire), true)
        }
        LiveCrash::BetweenDeliveries if deliveries.len() > 1 => {
            run.cover("subagents_live_crash_between_deliveries");
            (deliveries[run.rng.pick(deliveries.len() - 1)], true)
        }
        LiveCrash::BeforeChild if !children.is_empty() => {
            run.cover("subagents_live_crash_before_child_gate");
            (children[run.rng.pick(children.len())], false)
        }
        LiveCrash::AfterChild if !children.is_empty() => {
            (children[run.rng.pick(children.len())], true)
        }
        LiveCrash::ChildClosed if !lasts.is_empty() => {
            run.cover("subagents_live_crash_after_child_closed");
            (lasts[run.rng.pick(lasts.len())], true)
        }
        LiveCrash::Reply | LiveCrash::ChildrenClosed if !children.is_empty() => {
            run.cover("subagents_live_crash_after_children_closed");
            (children[children.len() - 1], true)
        }
        _ => (run.rng.below(total), run.rng.below(2) == 0),
    };
    let memory = Arc::new(MemoryGates::new());
    let crash = if after {
        Crash::After(at)
    } else {
        Crash::Before(at)
    };
    let before = Answers::new(seed);
    let crashed = crate::host::entered(seed, &clock, || {
        epoch(
            seed,
            &clock,
            live_run(plan, &memory, crash, &before, family),
        )
    });
    if let (Ended::Finished, Some(Ok(ran))) = &crashed
        && !ran.gates.dead.load(Ordering::Acquire)
    {
        return Err(format!(
            "the live run never crashed at gate append {at} of {total}"
        ));
    }
    run.cover("subagents_live_crashed");
    let (_, crashed_logs) = finished(
        "reading the crashed live logs",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, live_logs(&memory, plan, family))
        }),
    )?;
    let held = finished(
        "reading the crashed live message ids",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, held_ids(&memory, plan))
        }),
    )?;
    let moved = run.rng.below(4) != 0
        && family != Family::Gemini
        && crashed_logs.iter().all(|spoken| spoken.outputs > 0);
    if moved {
        run.cover("subagents_live_reopened_other_model");
    }
    let model = if moved { LIVE_MODEL_MOVED } else { LIVE_MODEL };
    let listing = Answers::new(seed);
    let listed = finished(
        "the listing reopen of the crashed live tree",
        crate::host::entered(seed, &clock, || {
            epoch(
                seed,
                &clock,
                live_listed(plan, &memory, &listing, family, model),
            )
        }),
    )?;
    if !listed.expected.is_empty() {
        run.cover("subagents_live_listed");
    }
    judge_listed(run, &listed);
    let resumed = Answers::new(seed);
    let reopened = finished(
        &format!(
            "the reopened live run (crash {} gate append {at} of {total})",
            if after { "after" } else { "before" }
        ),
        crate::host::entered(seed, &clock, || {
            epoch(
                seed,
                &clock,
                live_reopened(plan, &memory, &resumed, family, model),
            )
        }),
    )?;
    if reopened.reopened.children.iter().any(|child| child.started) {
        run.cover("subagents_live_reopened_started");
    }
    if reopened.reopened.undelivered().next().is_some() {
        run.cover("subagents_live_redelivered");
    }
    let (logs, said) = finished(
        "reading the live logs",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, live_logs(&memory, plan, family))
        }),
    )?;
    run.cover("subagents_live");
    judge_live(run, plan, &reopened.tree, &reopened.ids, &logs);
    judge_spoken(run, plan, &said, &crashed_logs, &reopened.settled);
    if let Some(fork) = &plan.fork {
        let log = finished(
            "reading the fork's log",
            crate::host::entered(seed, &clock, || {
                epoch(seed, &clock, durable(&memory, &fork.state))
            }),
        )?;
        judge_fork(run, plan, &reopened, &log);
    }
    judge_bodies(
        run,
        plan,
        &[&before.bodies.get(), &untouched.bodies.get()],
        &resumed.bodies.get(),
        family,
        &held,
    );
    run.checked(Invariant::D2);
    if !reopened.converged {
        run.fail(
            Invariant::D2,
            "subagents live: after reopening, the children never closed every turn with every send delivered".to_owned(),
        );
    }
    run.checked(Invariant::D3);
    if !reopened.rerun.is_empty() {
        run.fail(
            Invariant::D3,
            format!(
                "subagents live: children {:?} had closed every turn before the crash and ran again after reopening",
                reopened.rerun
            ),
        );
    }
    Ok(())
}

fn compacted_facts(memory: &Arc<MemoryGates>, family: Family, listed: bool) -> Arc<GateFacts> {
    Arc::new(GateFacts::new(GateConfig {
        store: Arc::clone(memory) as Arc<dyn GateStore>,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: family.extract(listed),
        tools: Arc::new(LiveEffects),
        workspace: None,
    }))
}

fn compacted_payload(family: Family) -> (serde_json::Value, serde_json::Value) {
    match family {
        Family::Codex => (
            json!({"compacting": {"prefix": []}}),
            json!({
                "output": [{
                    "type": "function_call",
                    "id": "fc_stale",
                    "call_id": "call_stale",
                    "name": SEND,
                    "arguments": "{\"agent_id\":1,\"message\":\"stale\"}"
                }]
            }),
        ),
        Family::Gemini => (
            json!({"compacting": {"requests": []}}),
            json!({"text": "compacted summary", "counters": null}),
        ),
        Family::Claude => (
            json!({"compacting": {"retained": 0}}),
            json!({
                "role": "assistant",
                "content": [{
                    "type": "tool_use",
                    "id": "call_stale",
                    "name": SEND,
                    "input": {"agent_id": 1, "message": "stale"}
                }]
            }),
        ),
    }
}

async fn write_compacted(writer: &GateFacts, family: Family) -> Result<(), String> {
    let (decision, summary) = compacted_payload(family);
    let warmup = "turn-warmup".to_owned();
    put_live(
        writer,
        ROOT,
        Fact::Input(Input {
            turn: warmup.clone(),
            kind: InputKind::Prompt,
            value: Value::Inline(raw(&json!({"instruction": "warmup"}))?),
            metadata: Value::Inline(raw(&json!({}))?),
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await?;
    put_live(
        writer,
        ROOT,
        Fact::Decision(Decision::Backend(raw(&json!({"template": true}))?)),
    )
    .await?;
    let warmed = put_live(
        writer,
        ROOT,
        Fact::ModelOut(ModelOut {
            turn: warmup.clone(),
            response: Value::Inline(raw(&family.said("ready"))?),
            content: None,
            duration_ns: None,
            attempt: None,
            replayed: false,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
        }),
    )
    .await?;
    put_live(
        writer,
        ROOT,
        Fact::Marker(Marker::Status {
            turn: warmup,
            status: TurnStatus::Finished {
                outcome: Outcome::Completed,
                last: warmed,
                result: raw(&json!({}))?,
                cost_usd: None,
            },
        }),
    )
    .await?;
    let turn = ROOT_TURN.to_owned();
    put_live(
        writer,
        ROOT,
        Fact::Input(Input {
            turn: turn.clone(),
            kind: InputKind::Prompt,
            value: Value::Inline(raw(&json!({"instruction": "compact"}))?),
            metadata: Value::Inline(raw(&json!({}))?),
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await?;
    put_live(
        writer,
        ROOT,
        Fact::Decision(Decision::Backend(raw(&decision)?)),
    )
    .await?;
    put_live(
        writer,
        ROOT,
        Fact::ModelOut(ModelOut {
            turn: turn.clone(),
            response: Value::Inline(raw(&summary)?),
            content: None,
            duration_ns: None,
            attempt: None,
            replayed: false,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
        }),
    )
    .await?;
    let live = [(
        "call_live".to_owned(),
        SEND,
        json!({"agent_id": 1, "message": "after compaction"}),
    )];
    let last = put_live(
        writer,
        ROOT,
        Fact::ModelOut(ModelOut {
            turn: turn.clone(),
            response: Value::Inline(raw(&family.called(&live))?),
            content: None,
            duration_ns: None,
            attempt: None,
            replayed: false,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
        }),
    )
    .await?;
    put_live(
        writer,
        ROOT,
        Fact::Marker(Marker::Status {
            turn,
            status: TurnStatus::Finished {
                outcome: Outcome::Completed,
                last,
                result: raw(&json!({}))?,
                cost_usd: None,
            },
        }),
    )
    .await
    .map(drop)
}

async fn run_compacted(family: Family, listed: bool) -> Result<(), String> {
    let memory = Arc::new(MemoryGates::new());
    let writer = compacted_facts(&memory, family, listed);
    write_compacted(&writer, family).await?;
    drop(writer);
    let reopened = compacted_facts(&memory, family, listed);
    let tree = facts::rebuild(
        &*reopened,
        &*nanocode::gates::gate_children(&reopened).calls,
        None,
        ROOT,
        false,
    )
    .await
    .map_err(|error| format!("rebuild compacted {family:?} tree: {error}"))?;
    let calls: Vec<&str> = tree.sends.iter().map(|send| send.call.as_str()).collect();
    if calls != ["call_live"] {
        return Err(format!(
            "compacted {family:?} tree recorded {calls:?}, expected [\"call_live\"]"
        ));
    }
    Ok(())
}

fn compacted_scenario(run: &mut Run, plan: &Plan) -> Result<(), String> {
    let clock = Clock::new();
    for family in [Family::Codex, Family::Gemini, Family::Claude] {
        finished(
            &format!("reopening compacted {family:?} facts-only tree"),
            crate::host::entered(run.seed, &clock, || {
                epoch(run.seed, &clock, run_compacted(family, plan.listed))
            }),
        )?;
    }
    run.cover("subagents_compacted_reopened");
    Ok(())
}

async fn wait_child_settled(
    memory: &MemoryGates,
    state: &str,
    expected_messages: usize,
) -> Result<Durable, String> {
    for _ in 0..LIVE_POLLS {
        let log = durable(memory, state).await?;
        if log.prompts > 0 && log.open == 0 && log.messages.len() >= expected_messages {
            return Ok(log);
        }
        nanocode_platform::sleep(LIVE_POLL).await;
    }
    Err(format!(
        "child {state} never settled with {expected_messages} messages"
    ))
}

async fn finish_root_turn(facts: &GateFacts, family: Family) -> Result<(), String> {
    let last = put_live(
        facts,
        ROOT,
        Fact::ModelOut(ModelOut {
            turn: ROOT_TURN.to_owned(),
            response: Value::Inline(raw(&family.said("done"))?),
            content: None,
            duration_ns: None,
            attempt: None,
            replayed: false,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
        }),
    )
    .await?;
    put_live(
        facts,
        ROOT,
        Fact::Marker(Marker::Status {
            turn: ROOT_TURN.to_owned(),
            status: TurnStatus::Finished {
                outcome: Outcome::Completed,
                last,
                result: raw(&json!({}))?,
                cost_usd: None,
            },
        }),
    )
    .await
    .map(drop)
}

async fn spawn_reopen_child(
    memory: &Arc<MemoryGates>,
    facts: &Arc<GateFacts>,
    live: &Live,
    family: Family,
    spawn_call: &str,
) -> Result<(nanocode_subagents::AgentId, String), String> {
    let prompt = Input {
        turn: ROOT_TURN.to_owned(),
        kind: InputKind::Prompt,
        value: raw(&json!("orchestrate"))?,
        metadata: raw(&json!({}))?,
        hand: None,
        first: None,
        session_id: None,
        item_id: None,
    };
    put_live(facts, ROOT, stored(prompt)).await?;
    let child_state = facts::child_state(ROOT, spawn_call);
    let task = nanocode_subagents::AgentTask {
        role: "role 1".to_owned(),
        task: format!("{LIVE_TASK}1{LIVE_TASK_END}"),
        output_schema: json!({}),
    };
    put_uses(
        facts,
        family,
        &[(
            spawn_call.to_owned(),
            SPAWN,
            json!({"role": task.role, "task": task.task, "output_schema": {}}),
        )],
    )
    .await?;
    let id =
        nanocode_subagents::start_agent_called(&live.root, &live.registry, ROOT, task, spawn_call)
            .await
            .map_err(|error| format!("spawn {spawn_call}: {error}"))?
            .agent_id;
    put_live(
        facts,
        ROOT,
        Fact::EffectResult(EffectResult {
            call_id: spawn_call.to_owned(),
            output: Value::Inline(wired_output(
                &json!({"agent_id": id, "role": "role 1", "status": {"state": "running"}}),
            )?),
            duration_ns: None,
            status: None,
            structured_result: None,
            tool: None,
        }),
    )
    .await?;
    wait_child_settled(memory, &child_state, 0).await?;
    Ok((id, child_state))
}

async fn run_refused_send_reopen(seed: u64, family: Family, listed: bool) -> Result<(), String> {
    let memory = Arc::new(MemoryGates::new());
    let facts = compacted_facts(&memory, family, listed);
    let answers = Answers::new(seed);
    let live = open_live(&memory, Arc::clone(&facts), &answers, family, LIVE_MODEL).await?;
    let (id, child_state) =
        spawn_reopen_child(&memory, &facts, &live, family, "spawn-refused-1").await?;
    let send_call = "send-refused-1";
    put_uses(
        &facts,
        family,
        &[(
            send_call.to_owned(),
            SEND,
            json!({"agent_id": id, "message": "refused should never replay"}),
        )],
    )
    .await?;
    put_live(
        &facts,
        ROOT,
        Fact::EffectResult(EffectResult {
            call_id: send_call.to_owned(),
            output: Value::Inline(raw(&json!({
                "output": "agent 1 is closed and cannot receive messages",
                "success": false
            }))?),
            duration_ns: None,
            status: None,
            structured_result: None,
            tool: None,
        }),
    )
    .await?;
    finish_root_turn(&facts, family).await?;
    live.control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close refused-send tree: {error}"))?;
    drop(live);
    drop(facts);

    let reopened_facts = compacted_facts(&memory, family, listed);
    let tree = facts::rebuild(
        &*reopened_facts,
        &*nanocode::gates::gate_children(&reopened_facts).calls,
        None,
        ROOT,
        false,
    )
    .await
    .map_err(|error| format!("rebuild refused-send {family:?} tree: {error}"))?;
    if tree.undelivered().any(|sent| sent.call == send_call) {
        return Err(format!(
            "refused send {send_call} without message_id rebuilt as undelivered ({family:?})"
        ));
    }
    let resumed = Answers::new(seed);
    let live2 = open_live(&memory, reopened_facts, &resumed, family, LIVE_MODEL).await?;
    nanocode_subagents::reopen_facts(&live2.root, &live2.registry, ROOT)
        .await
        .map_err(|error| format!("reopen refused-send {family:?} tree: {error}"))?;
    nanocode_platform::sleep(Duration::from_millis(50)).await;
    let log = durable(&memory, &child_state).await?;
    live2
        .control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close reopened refused-send tree: {error}"))?;
    if !log.messages.is_empty() {
        return Err(format!(
            "refused send {send_call} was replayed to child ({} messages, {family:?})",
            log.messages.len()
        ));
    }
    Ok(())
}

async fn run_in_reply_to_reopen(seed: u64, family: Family, listed: bool) -> Result<(), String> {
    let memory = Arc::new(MemoryGates::new());
    let facts = compacted_facts(&memory, family, listed);
    let answers = Answers::new(seed);
    let live = open_live(&memory, Arc::clone(&facts), &answers, family, LIVE_MODEL).await?;
    let (id, child_state) =
        spawn_reopen_child(&memory, &facts, &live, family, "spawn-reply-1").await?;

    let first_call = "send-thread-1";
    put_uses(
        &facts,
        family,
        &[(
            first_call.to_owned(),
            SEND,
            json!({"agent_id": id, "message": "opening thread message"}),
        )],
    )
    .await?;
    let receipt1 = live
        .registry
        .send_message(
            ROOT,
            Some(first_call),
            id,
            nanocode_subagents::MessagePriority::Deferred,
            nanocode_subagents::MessagePurpose::Coordinate,
            None,
            "opening thread message".to_owned(),
        )
        .await
        .map_err(|error| format!("send {first_call}: {error}"))?;
    put_live(
        &facts,
        ROOT,
        Fact::EffectResult(EffectResult {
            call_id: first_call.to_owned(),
            output: Value::Inline(wired_output(
                &serde_json::to_value(&receipt1)
                    .map_err(|error| format!("encode {first_call} receipt: {error}"))?,
            )?),
            duration_ns: None,
            status: None,
            structured_result: None,
            tool: None,
        }),
    )
    .await?;
    wait_child_settled(&memory, &child_state, 1).await?;

    let followup_call = "send-thread-2";
    let first_num: u64 = receipt1
        .message_id
        .to_string()
        .parse()
        .map_err(|error| format!("parse message id: {error}"))?;
    let followup_id = nanocode_subagents::MessageId::new(first_num + 1);
    put_uses(
        &facts,
        family,
        &[(
            followup_call.to_owned(),
            SEND,
            json!({
                "agent_id": id,
                "message": "follow up in thread",
                "in_reply_to": receipt1.message_id
            }),
        )],
    )
    .await?;
    put_live(
        &facts,
        ROOT,
        Fact::EffectResult(EffectResult {
            call_id: followup_call.to_owned(),
            output: Value::Inline(wired_output(&json!({
                "message_id": followup_id,
                "thread_id": receipt1.thread_id,
                "from": "root",
                "to_agent_id": id,
                "disposition": "queued"
            }))?),
            duration_ns: None,
            status: None,
            structured_result: None,
            tool: None,
        }),
    )
    .await?;
    finish_root_turn(&facts, family).await?;
    live.control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close reply tree: {error}"))?;
    drop(live);
    drop(facts);

    let reopened_facts = compacted_facts(&memory, family, listed);
    let resumed = Answers::new(seed);
    let live2 = open_live(&memory, reopened_facts, &resumed, family, LIVE_MODEL).await?;
    nanocode_subagents::reopen_facts(&live2.root, &live2.registry, ROOT)
        .await
        .map_err(|error| format!("reopen undelivered in_reply_to ({family:?}): {error}"))?;
    wait_child_settled(&memory, &child_state, 2).await?;
    let receipt3 = live2
        .registry
        .send_message(
            ROOT,
            Some("send-thread-3"),
            id,
            nanocode_subagents::MessagePriority::Deferred,
            nanocode_subagents::MessagePurpose::Coordinate,
            Some(receipt1.message_id),
            "post reopen follow up".to_owned(),
        )
        .await
        .map_err(|error| format!("post-reopen in_reply_to send failed ({family:?}): {error}"))?;
    if receipt3.thread_id != receipt1.thread_id {
        return Err(format!(
            "post-reopen follow up got thread {} instead of {} ({family:?})",
            receipt3.thread_id, receipt1.thread_id
        ));
    }
    wait_child_settled(&memory, &child_state, 3).await?;
    live2
        .control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close reopened reply tree: {error}"))?;
    Ok(())
}

async fn run_compacted_in_reply_to_reopen(
    seed: u64,
    family: Family,
    listed: bool,
) -> Result<(), String> {
    let memory = Arc::new(MemoryGates::new());
    let facts = compacted_facts(&memory, family, listed);
    let answers = Answers::new(seed);
    let live = open_live(&memory, Arc::clone(&facts), &answers, family, LIVE_MODEL).await?;
    let (id, child_state) =
        spawn_reopen_child(&memory, &facts, &live, family, "spawn-compacted-reply-1").await?;

    let receipt1 = live
        .registry
        .send_message(
            ROOT,
            Some("send-compacted-1"),
            id,
            nanocode_subagents::MessagePriority::Deferred,
            nanocode_subagents::MessagePurpose::Coordinate,
            None,
            "compacted opening message".to_owned(),
        )
        .await
        .map_err(|error| format!("send compacted root message ({family:?}): {error}"))?;
    wait_child_settled(&memory, &child_state, 1).await?;

    let delivered_call = "send-compacted-2";
    let receipt2 = live
        .registry
        .send_message(
            ROOT,
            Some(delivered_call),
            id,
            nanocode_subagents::MessagePriority::Deferred,
            nanocode_subagents::MessagePurpose::Coordinate,
            Some(receipt1.message_id),
            "delivered follow up after compacted root message".to_owned(),
        )
        .await
        .map_err(|error| format!("send {delivered_call} ({family:?}): {error}"))?;
    wait_child_settled(&memory, &child_state, 2).await?;

    let delivered_num: u64 = receipt2
        .message_id
        .to_string()
        .parse()
        .map_err(|error| format!("parse delivered message id: {error}"))?;
    let undelivered_id = nanocode_subagents::MessageId::new(delivered_num + 1);
    let undelivered_call = "send-compacted-3";

    put_uses(
        &facts,
        family,
        &[
            (
                delivered_call.to_owned(),
                SEND,
                json!({
                    "agent_id": id,
                    "message": "delivered follow up after compacted root message",
                    "in_reply_to": receipt1.message_id
                }),
            ),
            (
                undelivered_call.to_owned(),
                SEND,
                json!({
                    "agent_id": id,
                    "message": "undelivered follow up on delivered message",
                    "in_reply_to": receipt2.message_id
                }),
            ),
        ],
    )
    .await?;
    put_live(
        &facts,
        ROOT,
        Fact::EffectResult(EffectResult {
            call_id: delivered_call.to_owned(),
            output: Value::Inline(wired_output(
                &serde_json::to_value(&receipt2)
                    .map_err(|error| format!("encode {delivered_call} receipt: {error}"))?,
            )?),
            duration_ns: None,
            status: None,
            structured_result: None,
            tool: None,
        }),
    )
    .await?;
    put_live(
        &facts,
        ROOT,
        Fact::EffectResult(EffectResult {
            call_id: undelivered_call.to_owned(),
            output: Value::Inline(wired_output(&json!({
                "message_id": undelivered_id,
                "thread_id": receipt1.thread_id,
                "from": "root",
                "to_agent_id": id,
                "disposition": "queued"
            }))?),
            duration_ns: None,
            status: None,
            structured_result: None,
            tool: None,
        }),
    )
    .await?;

    finish_root_turn(&facts, family).await?;
    live.control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close compacted reply tree: {error}"))?;
    drop(live);
    drop(facts);

    let reopened_facts = compacted_facts(&memory, family, listed);
    let resumed = Answers::new(seed);
    let live2 = open_live(&memory, reopened_facts, &resumed, family, LIVE_MODEL).await?;
    nanocode_subagents::reopen_facts(&live2.root, &live2.registry, ROOT)
        .await
        .map_err(|error| {
            format!("reopen compacted-ancestor in_reply_to ({family:?}): {error}")
        })?;
    wait_child_settled(&memory, &child_state, 3).await?;
    let receipt4 = live2
        .registry
        .send_message(
            ROOT,
            Some("send-compacted-4"),
            id,
            nanocode_subagents::MessagePriority::Deferred,
            nanocode_subagents::MessagePurpose::Coordinate,
            Some(receipt2.message_id),
            "post compacted reopen follow up".to_owned(),
        )
        .await
        .map_err(|error| {
            format!("post compacted reopen in_reply_to send failed ({family:?}): {error}")
        })?;
    if receipt4.thread_id != receipt1.thread_id {
        return Err(format!(
            "compacted reopen follow up got thread {} instead of {} ({family:?})",
            receipt4.thread_id, receipt1.thread_id
        ));
    }
    wait_child_settled(&memory, &child_state, 4).await?;
    live2
        .control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close reopened compacted reply tree: {error}"))?;
    Ok(())
}

fn reopen_send_bugs_scenario(run: &mut Run, plan: &Plan) -> Result<(), String> {
    let clock = Clock::new();
    for family in [Family::Codex, Family::Gemini, Family::Claude] {
        finished(
            &format!("reopening refused send {family:?} facts-only tree"),
            crate::host::entered(run.seed, &clock, || {
                epoch(
                    run.seed,
                    &clock,
                    run_refused_send_reopen(run.seed, family, plan.listed),
                )
            }),
        )?;
        finished(
            &format!("reopening undelivered in_reply_to {family:?} facts-only tree"),
            crate::host::entered(run.seed, &clock, || {
                epoch(
                    run.seed,
                    &clock,
                    run_in_reply_to_reopen(run.seed, family, plan.listed),
                )
            }),
        )?;
        finished(
            &format!("reopening compacted-ancestor in_reply_to {family:?} facts-only tree"),
            crate::host::entered(run.seed, &clock, || {
                epoch(
                    run.seed,
                    &clock,
                    run_compacted_in_reply_to_reopen(run.seed, family, plan.listed),
                )
            }),
        )?;
    }
    run.cover("subagents_refused_send_reopen");
    run.cover("subagents_in_reply_to_reopen");
    run.cover("subagents_compacted_in_reply_to_reopen");
    Ok(())
}
