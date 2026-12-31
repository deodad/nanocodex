use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use nanocode_agent_core::usage::{AgentUsage, UsdAmount, usd_number};
use nanocode_durability_core::{
    AgentMessageInput, Append, Decision, Digest, Fact, FactLog, FactLogs, Input, InputKind, Marker,
    Outcome, Replay, StoreError, StoreFuture, StoredFact, TurnStatus, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::AgentId;
use crate::sim::{Mutation, mutated};

pub const SPAWN: &str = crate::tools::SPAWN_AGENT_TOOL;

pub const SEND: &str = crate::tools::SEND_AGENT_MESSAGE_TOOL;

pub const SUBMIT: &str = crate::tools::SUBMIT_RESULT_TOOL;

pub const SPAWNS: &str = "nanocode-spawns";

pub const REMOTE_CALLS: &str = "nanocode-remote-calls";

pub struct Use {
    pub id: String,
    pub tool: String,
    pub input: Vec<u8>,
}

pub trait Calls: Send + Sync {
    fn uses(&self, response: &RawValue) -> Result<Vec<Use>, String>;

    fn bytes(&self, output: &RawValue) -> Result<Vec<u8>, String>;

    fn compaction(&self, _decision: &RawValue) -> bool {
        false
    }

    fn uses_for(&self, _state: &str, response: &RawValue) -> Result<Vec<Use>, String> {
        self.uses(response)
    }

    fn bytes_for(&self, _state: &str, output: &RawValue) -> Result<Vec<u8>, String> {
        self.bytes(output)
    }

    fn compaction_for(&self, _state: &str, decision: &RawValue) -> bool {
        self.compaction(decision)
    }
}

pub trait Probe: Send + Sync {
    fn holds<'a>(&'a self, state: &'a str) -> StoreFuture<'a, Result<bool, StoreError>>;
}

pub struct Host {
    pub logs: Arc<dyn FactLogs>,
    pub calls: Arc<dyn Calls>,
    pub probe: Option<Arc<dyn Probe>>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ChildOf {
    pub agent_id: AgentId,
    pub parent: String,
    pub call: String,
}

#[derive(Deserialize, Serialize)]
struct Sends {
    sends: Vec<(String, String)>,
    ids: Vec<u64>,
}

#[derive(Deserialize)]
struct Report {
    agent_id: AgentId,
}

#[derive(Deserialize)]
struct Receipt {
    accepted: bool,
    #[serde(default)]
    decoded_json_text: bool,
}

#[derive(Deserialize)]
struct Posted {
    message_id: crate::MessageId,
    #[serde(default)]
    thread_id: Option<crate::ThreadId>,
}

#[derive(Deserialize)]
struct Submitted {
    output: serde_json::Value,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Origin {
    Call,
    Spawned { fork: bool },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Spawn {
    pub(crate) call: String,
    pub(crate) agent_id: AgentId,
    pub(crate) role: String,
    pub(crate) task: String,
    pub(crate) output_schema: serde_json::Value,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) fork: bool,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "usd_number")]
    pub(crate) budget_usd: Option<UsdAmount>,
    pub(crate) options: crate::durable::Unstarted,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) nested: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Child {
    pub state: String,
    pub of: ChildOf,
    pub origin: Origin,
    pub input: Vec<u8>,
    pub acknowledged: bool,
    pub started: bool,
    pub turns: u64,
    pub finished: u64,
    pub open: Option<(String, Vec<u8>)>,
    pub cut: bool,
    pub assign: bool,
    pub output: serde_json::Value,
    pub nested: Option<String>,
    pub submitted: Option<u64>,
    pub settled: Option<(u64, serde_json::Value)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Sent {
    pub parent: String,
    pub call: String,
    pub input: Vec<u8>,
    pub acknowledged: bool,
    pub id: Option<crate::MessageId>,
    pub thread_id: Option<crate::ThreadId>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Tree {
    pub children: Vec<Child>,
    pub sends: Vec<Sent>,
    pub delivered: BTreeSet<(String, String, String)>,
    pub messages: u64,
    pub dispatched: BTreeMap<String, BTreeSet<u64>>,
    pub remote: BTreeSet<String>,
}

impl Tree {
    fn holds(&self, from: &str, call: &str) -> bool {
        self.delivered
            .iter()
            .any(|(_, sender, id)| sender == from && id == call)
    }

    pub fn is_delivered(&self, from: &str, call: &str) -> bool {
        self.holds(from, call)
    }

    pub fn undelivered(&self) -> impl Iterator<Item = &Sent> {
        self.sends
            .iter()
            .filter(|sent| sent.acknowledged && !self.holds(&sent.parent, &sent.call))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Recovered {
    Started(AgentId),
    Delivered,
    NotDispatched,
}

const UUID_VERSION_BYTE: usize = 6;
const UUID_VERSION_MASK: u8 = 0x0f;
const UUID_VERSION_7: u8 = 0x70;
const UUID_VARIANT_BYTE: usize = 8;
const UUID_VARIANT_MASK: u8 = 0x3f;
const UUID_VARIANT_RFC: u8 = 0x80;
const CHILD_NAMESPACE: nanocode_platform::Uuid = nanocode_platform::Uuid::from_u128(0);

#[must_use]
pub fn child_state(parent: &str, call: &str) -> String {
    let key = nanocode_turnlog::child_scope_key(parent, call);
    let named = nanocode_platform::Uuid::new_v5(&CHILD_NAMESPACE, key.as_bytes());
    let mut bytes = *named.as_bytes();
    bytes[UUID_VERSION_BYTE] = (bytes[UUID_VERSION_BYTE] & UUID_VERSION_MASK) | UUID_VERSION_7;
    bytes[UUID_VARIANT_BYTE] = (bytes[UUID_VARIANT_BYTE] & UUID_VARIANT_MASK) | UUID_VARIANT_RFC;
    nanocode_platform::Uuid::from_bytes(bytes).to_string()
}

#[must_use]
pub fn spawns_state(parent: &str) -> String {
    child_state(parent, SPAWNS)
}

#[must_use]
pub fn remote_calls_state(child: &str) -> String {
    child_state(child, REMOTE_CALLS)
}

#[derive(Deserialize, Serialize)]
struct RemoteCall {
    id: String,
    tool: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input: Option<Box<RawValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    revision: Option<u64>,
}

pub(crate) async fn record_remote_call(
    logs: &dyn FactLogs,
    child: &str,
    id: &str,
    tool: &str,
    input: Option<Box<RawValue>>,
    output: Option<String>,
    revision: Option<u64>,
) -> Result<(), StoreError> {
    let phase = if output.is_some() { "result" } else { "call" };
    let turn = format!("{REMOTE_CALLS}:{id}:{phase}");
    let value = raw(&RemoteCall {
        id: id.to_owned(),
        tool: tool.to_owned(),
        input,
        output,
        revision,
    })?;
    append_once(logs, child, &turn, value).await
}

#[derive(Deserialize, Serialize)]
struct SettledRecord {
    revision: u64,
    status: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "AgentUsage::is_empty")]
    usage: AgentUsage,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    local: bool,
}

pub(crate) async fn record_settled(
    logs: &dyn FactLogs,
    child: &str,
    revision: u64,
    status: Option<&crate::AgentStatus>,
    usage: AgentUsage,
    local: bool,
) -> Result<(), StoreError> {
    let turn = if status.is_some() {
        format!(
            "{REMOTE_CALLS}:settled:{revision}:{}",
            usage.completed_turns
        )
    } else {
        format!("{REMOTE_CALLS}:settled:usage:{}", usage.completed_turns)
    };
    let status = status
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| invalid("does not encode", error))?;
    let value = raw(&SettledRecord {
        revision,
        status,
        usage,
        local,
    })?;
    append_once(logs, child, &turn, value).await
}

pub(crate) async fn record_dispatched(
    logs: &dyn FactLogs,
    child: &str,
    request_id: &str,
) -> Result<(), StoreError> {
    let turn = format!("{REMOTE_CALLS}:dispatched:{request_id}");
    append_once(logs, child, &turn, raw(&request_id)?).await
}

pub(crate) async fn record_dropped(
    logs: &dyn FactLogs,
    child: &str,
    id: u64,
) -> Result<(), StoreError> {
    if child.is_empty() {
        return Ok(());
    }
    let turn = format!("{REMOTE_CALLS}:dropped:{id}");
    append_once(logs, child, &turn, raw(&id)?).await
}

async fn append_once(
    logs: &dyn FactLogs,
    child: &str,
    turn: &str,
    value: Box<RawValue>,
) -> Result<(), StoreError> {
    let closed = raw(&())?;
    let log = logs.scoped(&remote_calls_state(child), false);
    for attempt in 0..2 {
        let (replay, head) = log.replay_head("", 0).await?;
        if recorded(&replay, turn) {
            return Ok(());
        }
        match log
            .append(head, recording(turn, value.clone(), closed.clone())?)
            .await
        {
            Ok(_) => return Ok(()),
            Err(StoreError::NotCommitted(_)) if attempt == 0 => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[must_use]
pub fn spawn_call(op: u64, index: u64) -> String {
    format!("{SPAWNS}:{op}:{index}")
}

fn spawn_turn(op: u64) -> String {
    format!("{SPAWNS}:{op}")
}

fn spawn_op(turn: &str) -> Option<u64> {
    turn.strip_prefix(SPAWNS)?.strip_prefix(':')?.parse().ok()
}

pub(crate) struct Ledger {
    log: Arc<dyn FactLog>,
    op: u64,
}

impl Ledger {
    pub(crate) async fn open(logs: &dyn FactLogs, parent: &str) -> Result<(Self, u64), StoreError> {
        let log = logs.scoped(&spawns_state(parent), false);
        let (replay, _) = log.replay_head("", 0).await?;
        let next = replay
            .facts
            .iter()
            .filter_map(|(_, fact)| match fact {
                Fact::Input(input) => spawn_op(&input.turn),
                _ => None,
            })
            .max()
            .map_or(0, |op| op + 1);
        Ok((Self { log, op: next }, next))
    }

    pub(crate) fn at(self, op: u64) -> Self {
        Self { log: self.log, op }
    }

    #[must_use]
    pub(crate) fn call(&self, index: u64) -> String {
        spawn_call(self.op, index)
    }

    #[must_use]
    pub(crate) fn state(&self, parent: &str, index: u64) -> String {
        child_state(parent, &self.call(index))
    }

    pub(crate) async fn record(&self, spawns: &[Spawn]) -> Result<(), StoreError> {
        assert!(
            !spawns.is_empty(),
            "a spawn record names at least one child"
        );
        assert!(
            spawns
                .iter()
                .enumerate()
                .all(|(index, spawn)| spawn.call == self.call(index as u64)),
            "a spawn record names its children by their place in it"
        );
        let turn = spawn_turn(self.op);
        let value = raw(&spawns)?;
        let closed = raw(&())?;
        let (replay, head) = self.log.replay_head("", 0).await?;
        if recorded(&replay, &turn) {
            return Ok(());
        }
        match self
            .log
            .append(head, recording(&turn, value.clone(), closed.clone())?)
            .await
        {
            Ok(_) => Ok(()),
            Err(StoreError::NotCommitted(_)) => {
                let (replay, head) = self.log.replay_head("", 0).await?;
                if recorded(&replay, &turn) {
                    return Ok(());
                }
                self.log
                    .append(head, recording(&turn, value, closed)?)
                    .await
                    .map(drop)
            }
            Err(error) => Err(error),
        }
    }
}

fn recorded(replay: &Replay, turn: &str) -> bool {
    replay
        .facts
        .iter()
        .any(|(_, fact)| matches!(fact, Fact::Input(input) if input.turn == turn))
}

fn recording(
    turn: &str,
    value: Box<RawValue>,
    closed: Box<RawValue>,
) -> Result<Append, StoreError> {
    let input = stored(prompted(turn, value)?);
    let turn = turn.to_owned();
    Ok(Box::new(move |unseen, sink| {
        if recorded(&unseen, &turn) {
            return Ok(sink.next().saturating_sub(1));
        }
        let last = sink.append(input)?;
        sink.append(Fact::Marker(Marker::Status {
            turn,
            status: TurnStatus::Finished {
                last,
                outcome: Outcome::Completed,
                result: closed,
                cost_usd: None,
            },
        }))
    }))
}

fn invalid(what: &str, error: impl std::fmt::Display) -> StoreError {
    StoreError::NotCommitted(format!("a facts-only task tree {what}: {error}"))
}

fn raw<T: Serialize>(value: &T) -> Result<Box<RawValue>, StoreError> {
    serde_json::value::to_raw_value(value).map_err(|error| invalid("does not encode", error))
}

pub fn started(
    of: &ChildOf,
    turn: &str,
    prompt: Box<RawValue>,
) -> Result<Input<Box<RawValue>>, StoreError> {
    Ok(Input {
        turn: turn.to_owned(),
        kind: InputKind::Prompt,
        value: prompt,
        metadata: raw(of)?,
        hand: None,
        first: None,
        session_id: None,
        item_id: None,
    })
}

pub fn delivered(
    sends: &[(String, String)],
    ids: &[crate::MessageId],
    turn: &str,
    prompt: Box<RawValue>,
) -> Result<Input<Box<RawValue>>, StoreError> {
    let Some((from, call)) = sends.first() else {
        return Err(invalid("delivers a message", "with no send"));
    };
    let message_id = (!mutated(Mutation::FactsMessageUnkeyed)).then(|| call.clone());
    Ok(Input {
        turn: turn.to_owned(),
        kind: InputKind::AgentMessage(Box::new(AgentMessageInput {
            from: from.clone(),
            message_id,
        })),
        value: prompt,
        metadata: raw(&Sends {
            sends: sends.to_vec(),
            ids: ids.iter().map(|id| id.value()).collect(),
        })?,
        hand: None,
        first: None,
        session_id: None,
        item_id: None,
    })
}

pub fn prompted(turn: &str, prompt: Box<RawValue>) -> Result<Input<Box<RawValue>>, StoreError> {
    Ok(Input {
        turn: turn.to_owned(),
        kind: InputKind::Prompt,
        value: prompt,
        metadata: raw(&())?,
        hand: None,
        first: None,
        session_id: None,
        item_id: None,
    })
}

pub fn finished(turn: &str, last: u64, outcome: Outcome) -> Result<StoredFact, StoreError> {
    Ok(Fact::Marker(Marker::Status {
        turn: turn.to_owned(),
        status: TurnStatus::Finished {
            last,
            outcome,
            result: raw(&())?,
            cost_usd: None,
        },
    }))
}

#[must_use]
pub fn stored(input: Input<Box<RawValue>>) -> StoredFact {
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

pub async fn append(log: &dyn FactLog, after: u64, fact: StoredFact) -> Result<u64, StoreError> {
    let retried = fact.clone();
    match log
        .append(after, Box::new(move |_unseen, sink| sink.append(fact)))
        .await
    {
        Ok(seq) => Ok(seq),
        Err(StoreError::NotCommitted(_)) => {
            let (_, head) = log.replay_head("", 0).await?;
            log.append(head, Box::new(move |_unseen, sink| sink.append(retried)))
                .await
        }
        Err(error) => Err(error),
    }
}

struct Values<'a> {
    replay: &'a Replay,
    blobs: Vec<Digest>,
}

impl<'a> Values<'a> {
    fn get(&self, value: &'a Value) -> Result<&'a RawValue, StoreError> {
        match value {
            Value::Inline(json) => Ok(json),
            Value::Blob(blob) => self
                .blobs
                .get(blob.index() as usize)
                .and_then(|digest| self.replay.blobs.get(digest))
                .map(|json| &**json)
                .ok_or_else(|| invalid("names a blob it does not hold", blob.index())),
        }
    }
}

#[derive(Default)]
struct Session {
    spawns: Vec<(String, Vec<u8>)>,
    reports: BTreeMap<String, AgentId>,
    sends: Vec<(String, Vec<u8>)>,
    sent: BTreeMap<String, (Option<crate::MessageId>, Option<crate::ThreadId>)>,
    child: Option<ChildOf>,
    turns: BTreeSet<String>,
    dispatched: BTreeSet<String>,
    finished: u64,
    inputs: Vec<(String, Vec<u8>)>,
    closed: BTreeSet<String>,
    submits: Vec<(String, Vec<u8>)>,
    output: serde_json::Value,
    submitted: Option<u64>,
    settled: Option<(u64, serde_json::Value)>,
    usage: AgentUsage,
    compacting: bool,
}

fn read(
    replay: &Replay,
    calls: &dyn Calls,
    state: &str,
    delivered: &mut BTreeSet<(String, String, String)>,
    messages: &mut u64,
) -> Result<Session, StoreError> {
    let mut values = Values {
        replay,
        blobs: Vec::new(),
    };
    let mut session = Session::default();
    for (_, fact) in &replay.facts {
        read_fact(
            fact,
            &mut values,
            calls,
            state,
            &mut session,
            delivered,
            messages,
        )?;
    }
    Ok(session)
}

impl Session {
    fn answers(&self, call: &str) -> bool {
        self.sends.iter().any(|(id, _)| id == call)
            || self.spawns.iter().any(|(id, _)| id == call)
            || self.submits.iter().any(|(id, _)| id == call)
    }

    fn called(&mut self, id: String, tool: &str, input: Vec<u8>) {
        match tool {
            SPAWN => self.spawns.push((id, input)),
            SEND => self.sends.push((id, input)),
            SUBMIT => self.submits.push((id, input)),
            _ => {}
        }
    }

    fn answered(
        &mut self,
        call: &str,
        bytes: &[u8],
        revision: u64,
        messages: &mut u64,
    ) -> Result<(), StoreError> {
        if self.sends.iter().any(|(id, _)| id == call) {
            if let Ok(posted) = serde_json::from_slice::<Posted>(bytes) {
                *messages = (*messages).max(posted.message_id.value());
                self.sent.insert(
                    call.to_owned(),
                    (Some(posted.message_id), posted.thread_id),
                );
            } else if mutated(Mutation::FactsRefusedSendReplayed) {
                self.sent.insert(call.to_owned(), (None, None));
            }
        } else if self.spawns.iter().any(|(id, _)| id == call) {
            if let Ok(report) = serde_json::from_slice::<Report>(bytes) {
                self.reports.insert(call.to_owned(), report.agent_id);
            }
        } else if let Ok(receipt) = serde_json::from_slice::<Receipt>(bytes)
            && receipt.accepted
            && !mutated(Mutation::FactsSettledUnsubmitted)
            && let Some((_, input)) = self.submits.iter().find(|(id, _)| id == call)
        {
            let submitted = serde_json::from_slice::<Submitted>(input)
                .map_err(|error| invalid("holds a submit_result it cannot read", error))?;
            self.output = match (receipt.decoded_json_text, submitted.output) {
                (true, serde_json::Value::String(text)) => serde_json::from_str(&text)
                    .map_err(|error| invalid("holds a decoded result it cannot read", error))?,
                (_, output) => output,
            };
            self.submitted = Some(revision);
        }
        Ok(())
    }
}

fn read_fact<'a>(
    fact: &'a StoredFact,
    values: &mut Values<'a>,
    calls: &dyn Calls,
    state: &str,
    session: &mut Session,
    delivered: &mut BTreeSet<(String, String, String)>,
    messages: &mut u64,
) -> Result<(), StoreError> {
    match fact {
        Fact::Marker(Marker::Blob { digest, .. }) => values.blobs.push(*digest),
        Fact::Input(input) => {
            if !matches!(input.kind, InputKind::Harness)
                && session.inputs.iter().all(|(turn, _)| *turn != input.turn)
            {
                session.inputs.push((
                    input.turn.clone(),
                    values.get(&input.value)?.get().as_bytes().to_vec(),
                ));
            }
            session.turns.insert(input.turn.clone());
            match &input.kind {
                InputKind::Prompt if session.child.is_none() => {
                    session.child =
                        serde_json::from_str::<ChildOf>(values.get(&input.metadata)?.get()).ok();
                }
                InputKind::AgentMessage(message) => {
                    if let AgentMessageInput {
                        from,
                        message_id: Some(id),
                    } = &**message
                    {
                        let sends =
                            serde_json::from_str::<Sends>(values.get(&input.metadata)?.get())
                                .map_or_else(
                                    |_| vec![(from.clone(), id.clone())],
                                    |sends| {
                                        *messages =
                                            sends.ids.iter().copied().fold(*messages, u64::max);
                                        sends.sends
                                    },
                                );
                        for (from, call) in sends {
                            delivered.insert((state.to_owned(), from, call));
                        }
                    }
                }
                _ => {}
            }
        }
        Fact::Decision(Decision::Backend(body)) => {
            if calls.compaction_for(state, body)
                && !mutated(Mutation::FactsCompactionReadAsModelOut)
            {
                session.compacting = true;
            }
        }
        Fact::ModelOut(out) => {
            if std::mem::take(&mut session.compacting) {
                return Ok(());
            }
            let uses = calls
                .uses_for(state, values.get(&out.response)?)
                .map_err(|error| invalid("holds a model output it cannot read", error))?;
            for call in uses {
                session.called(call.id, &call.tool, call.input);
            }
        }
        Fact::EffectResult(result) if session.answers(&result.call_id) => {
            let bytes = calls
                .bytes_for(state, values.get(&result.output)?)
                .map_err(|error| invalid("holds a delegation result it cannot read", error))?;
            let revision = session.finished + 1;
            session.answered(&result.call_id, &bytes, revision, messages)?;
        }
        Fact::Marker(Marker::Status {
            turn,
            status: TurnStatus::Finished { .. },
        }) => {
            session.compacting = false;
            session.finished += 1;
            session.closed.insert(turn.clone());
        }
        _ => {}
    }
    Ok(())
}

async fn session_of(
    logs: &dyn FactLogs,
    calls: &dyn Calls,
    probe: Option<&dyn Probe>,
    state: &str,
    tree: &mut Tree,
) -> Result<Session, StoreError> {
    let probe = probe.filter(|_| !mutated(Mutation::FactsProbeSkipped));
    let own = match probe {
        Some(probe) => probe.holds(state).await?,
        None => true,
    };
    let mut session = if own {
        let replay = logs.scoped(state, false).replay().await?;
        read(&replay, calls, state, &mut tree.delivered, &mut tree.messages)?
    } else {
        Session::default()
    };
    let remote = remote_calls_state(state);
    let held = match probe {
        Some(probe) => probe.holds(&remote).await?,
        None => true,
    };
    if !held || mutated(Mutation::FactsRemoteCallsUnread) {
        return Ok(session);
    }
    let replay = logs.scoped(&remote, false).replay().await?;
    let recorded = read(&replay, calls, &remote, &mut tree.delivered, &mut tree.messages)?;
    merge_remote(state, &mut session, &recorded, tree)?;
    Ok(session)
}

fn merge_remote(
    state: &str,
    session: &mut Session,
    recorded: &Session,
    tree: &mut Tree,
) -> Result<(), StoreError> {
    let mut answers = Vec::new();
    let mut has_remote_facts = false;
    let settled_prefix = format!("{REMOTE_CALLS}:settled:");
    let dispatched_prefix = format!("{REMOTE_CALLS}:dispatched:");
    let dropped_prefix = format!("{REMOTE_CALLS}:dropped:");
    for (turn, value) in &recorded.inputs {
        if !recorded.closed.contains(turn) {
            continue;
        }
        has_remote_facts |= !turn.starts_with(&settled_prefix);
        if let Some(id) = turn
            .strip_prefix(&dropped_prefix)
            .and_then(|id| id.parse::<u64>().ok())
        {
            tree.dispatched.entry(state.to_owned()).or_default().insert(id);
            continue;
        }
        if let Some(request_id) = turn.strip_prefix(&dispatched_prefix) {
            if !request_id.starts_with("subagent-steer:") {
                session.turns.insert(request_id.to_owned());
                session.dispatched.insert(request_id.to_owned());
            }
            let ids = crate::harness::delivers(request_id, state);
            tree.dispatched
                .entry(state.to_owned())
                .or_default()
                .extend(ids.iter().map(|id| id.value()));
            continue;
        }
        if turn.starts_with(&settled_prefix) {
            let settled: SettledRecord = serde_json::from_slice(value)
                .map_err(|error| invalid("holds a settled status it cannot read", error))?;
            if !mutated(Mutation::FactsUsageDropped)
                && settled.usage.completed_turns >= session.usage.completed_turns
            {
                session.usage = settled.usage;
            }
            let Some(status) = settled.status else {
                continue;
            };
            has_remote_facts |= !settled.local;
            if session
                .settled
                .as_ref()
                .is_none_or(|(revision, _)| *revision <= settled.revision)
            {
                session.settled = Some((settled.revision, status));
            }
            continue;
        }
        let call: RemoteCall = serde_json::from_slice(value)
            .map_err(|error| invalid("holds a remote call it cannot read", error))?;
        match (call.input, call.output) {
            (Some(input), None) if !session.answers(&call.id) => {
                session.called(call.id, &call.tool, input.get().as_bytes().to_vec());
            }
            (_, Some(output)) => answers.push((call.id, output, call.revision)),
            _ => {}
        }
    }
    if has_remote_facts {
        tree.remote.insert(state.to_owned());
    }
    for (id, output, revision) in answers {
        let revision = revision.unwrap_or(session.finished.max(1));
        session.answered(&id, output.as_bytes(), revision, &mut tree.messages)?;
    }
    Ok(())
}

pub async fn rebuild(
    logs: &dyn FactLogs,
    calls: &dyn Calls,
    probe: Option<&dyn Probe>,
    root: &str,
    cuts: bool,
) -> Result<Tree, StoreError> {
    let (tree, _) = rebuild_for(logs, calls, probe, root, cuts, None).await?;
    Ok(tree)
}

pub(crate) async fn rebuild_for(
    logs: &dyn FactLogs,
    calls: &dyn Calls,
    probe: Option<&dyn Probe>,
    root: &str,
    cuts: bool,
    moved: Option<&BTreeMap<AgentId, String>>,
) -> Result<(Tree, BTreeMap<String, AgentUsage>), StoreError> {
    let mut tree = Tree::default();
    let mut usage = BTreeMap::new();
    let mut parents = vec![root.to_owned()];
    while let Some(parent) = parents.pop() {
        let session = session_of(logs, calls, probe, &parent, &mut tree).await?;
        for (call, input) in session.sends.into_iter().filter(|_| moved.is_none()) {
            let (id, thread_id) = session.sent.get(&call).copied().unwrap_or((None, None));
            tree.sends.push(Sent {
                parent: parent.clone(),
                acknowledged: session.sent.contains_key(&call),
                id,
                thread_id,
                call,
                input,
            });
        }
        let mut spawns: Vec<(String, Vec<u8>, Option<AgentId>, Origin, Option<String>)> = session
            .spawns
            .into_iter()
            .map(|(call, input)| {
                let reported = session.reports.get(&call).copied();
                (call, input, reported, Origin::Call, None)
            })
            .collect();
        spawns.extend(spawned(logs, calls, probe, &parent, &mut tree).await?);
        for (call, input, reported, origin, nested) in spawns {
            if mutated(Mutation::FactsTreeFromResults) && reported.is_none() {
                continue;
            }
            let state = child_state(&parent, &call);
            if let (Some(moved), Some(id)) = (moved, reported)
                && !moved.get(&id).is_some_and(|session| {
                    session == &state || mutated(Mutation::FactsReopenByNumber)
                })
            {
                continue;
            }
            let held = match probe.filter(|_| !mutated(Mutation::FactsProbeSkipped)) {
                Some(probe) => probe.holds(&state).await?,
                None => true,
            };
            let task = crate::harness::Delivery::Task.request_id(&state);
            let mut child = Session::default();
            if held {
                child = session_of(logs, calls, probe, &state, &mut tree).await?;
            } else if cuts {
                let mut read = tree.clone();
                let session = session_of(logs, calls, probe, &state, &mut read).await?;
                if session.dispatched.contains(&task) {
                    tree = read;
                    child = session;
                }
            }
            let dispatched = cuts && child.dispatched.contains(&task);
            let started =
                child.child.is_some() || (dispatched && !mutated(Mutation::FactsCutRerun));
            let of = match (child.child, reported) {
                (Some(of), Some(id)) if of.agent_id != id || of.parent != parent => {
                    return Err(invalid(
                        "names a child that is not the one its parent spawned",
                        &state,
                    ));
                }
                (Some(of), _) => of,
                (None, Some(agent_id)) => ChildOf {
                    agent_id,
                    parent: parent.clone(),
                    call: call.clone(),
                },
                (None, None) => continue,
            };
            if let Some(moved) = moved
                && (!started || (reported.is_none() && moved.get(&of.agent_id) != Some(&state)))
            {
                continue;
            }
            parents.push(state.clone());
            let open = child
                .inputs
                .iter()
                .rev()
                .find(|(turn, _)| !child.closed.contains(turn))
                .cloned();
            let cut = dispatched
                && (child.settled.is_none()
                    || open
                        .as_ref()
                        .is_some_and(|(turn, _)| child.dispatched.contains(turn)));
            let assign = dispatched
                && child.submitted.is_none()
                && child.dispatched.iter().all(|turn| !child.closed.contains(turn));
            if !child.usage.is_empty() {
                usage.insert(state.clone(), child.usage);
            }
            tree.children.push(Child {
                state,
                of,
                origin,
                input,
                acknowledged: reported.is_some(),
                started,
                turns: child.turns.len() as u64,
                finished: child.finished,
                open,
                cut,
                assign,
                output: child.output,
                submitted: child.submitted,
                settled: child.settled,
                nested,
            });
        }
    }
    taken(&mut tree);
    Ok((tree, usage))
}

fn taken(tree: &mut Tree) {
    let mut taken = Vec::new();
    for sent in &tree.sends {
        let Some(id) = sent.id else { continue };
        let Some(agent) = serde_json::from_slice::<serde_json::Value>(&sent.input)
            .ok()
            .and_then(|input| input["agent_id"].as_u64())
        else {
            continue;
        };
        let Some(child) = tree.children.iter().find(|child| child.of.agent_id.get() == agent) else {
            continue;
        };
        if tree
            .dispatched
            .get(&child.state)
            .is_some_and(|ids| ids.contains(&id.value()))
        {
            taken.push((child.state.clone(), sent.parent.clone(), sent.call.clone()));
        }
    }
    tree.delivered.extend(taken);
}

async fn spawned(
    logs: &dyn FactLogs,
    calls: &dyn Calls,
    probe: Option<&dyn Probe>,
    parent: &str,
    tree: &mut Tree,
) -> Result<Vec<(String, Vec<u8>, Option<AgentId>, Origin, Option<String>)>, StoreError> {
    let state = spawns_state(parent);
    let held = match probe.filter(|_| !mutated(Mutation::FactsProbeSkipped)) {
        Some(probe) => probe.holds(&state).await?,
        None => true,
    };
    if !held || mutated(Mutation::FactsSpawnsUnread) {
        return Ok(Vec::new());
    }
    let replay = logs.scoped(&state, false).replay().await?;
    let session = read(
        &replay,
        calls,
        &state,
        &mut tree.delivered,
        &mut tree.messages,
    )?;
    let mut spawned = Vec::new();
    for (turn, value) in &session.inputs {
        if !session.closed.contains(turn) {
            continue;
        }
        let recorded: Vec<Spawn> = serde_json::from_slice(value)
            .map_err(|error| invalid("holds a spawn record it cannot read", error))?;
        for spawn in recorded {
            let input = serde_json::to_vec(&spawn)
                .map_err(|error| invalid("does not encode a spawn record", error))?;
            spawned.push((
                spawn.call,
                input,
                Some(spawn.agent_id),
                Origin::Spawned { fork: spawn.fork },
                spawn.nested,
            ));
        }
    }
    Ok(spawned)
}

#[must_use]
pub fn recovered(tree: &Tree, parent: &str, tool: &str, call: &str) -> Option<Recovered> {
    match tool {
        SPAWN => Some(
            tree.children
                .iter()
                .find(|child| child.started && child.of.parent == parent && child.of.call == call)
                .filter(|_| !mutated(Mutation::FactsSpawnUnprobed))
                .map_or(Recovered::NotDispatched, |child| {
                    Recovered::Started(child.of.agent_id)
                }),
        ),
        SEND => Some(if tree.holds(parent, call) {
            Recovered::Delivered
        } else {
            Recovered::NotDispatched
        }),
        _ => None,
    }
}
