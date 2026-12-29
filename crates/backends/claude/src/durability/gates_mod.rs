use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};

use nanocode_agent_core::{
    Agent, AgentEvents, BackendRequest, Result as AgentResult, SteerReceiptStatus,
    backend::{BackendFuture, ChildJournalStore},
};
use serde_json::{Value, value::RawValue};

use crate::{
    Claude, ClaudeBuilder,
    durability_rt::{
        CheckpointFormat, DurableAgentExt, DurableBackendRegistration, DurableSession, Error,
        SharedStore, agent_error, agent_store_error,
        facts::{
            COMPLETION_REQUEST_PREFIX, Fact, Input, InputKind, MOVED, PENDING_AFTER, fold_facts,
        },
    },
    execution::{
        Admission as ClaudeAdmission, BeginRequest, ClaudeExecutionPolicy, ClaudeSteer,
        EncodedState, JournalWrite, PolicyFuture, Settlement, Step,
    },
};

mod extract;
mod facts;
pub(crate) mod fold;
mod prefix;
mod referenced;
mod resume;
mod spliced;
pub(crate) mod v7;

pub use extract::ClaudeExtract;
pub use facts::ClaudeFacts;
#[cfg(not(target_family = "wasm"))]
pub use fold::{check_spliced_wire_body_literal, check_spliced_wire_system_notes};
pub use fold::{ClaudeCourse, ClaudeDecision, ClaudeFold};
pub(crate) use fold::{ColdBlock, Rendering, Restored, RestoredMessage, Standing};
pub(crate) use fold::{tool_output, tool_output_raw};
pub use prefix::forget_templates;
pub(crate) use prefix::{Prefix, prefix};
pub(crate) use referenced::{Referenced, content_ref};
pub use resume::{Resumed, pending_wire, recovered, recovered_session, resumed, resumed_wire};
pub use spliced::{spliced, spliced_resumable, spliced_session};

pub struct ClaudeCheckpointFormat;

impl CheckpointFormat for ClaudeCheckpointFormat {}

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
        let state_id = state.state_id().to_owned();
        let logs = state.facts().ok_or_else(|| {
            agent_error(Error::InvalidState(
                "a facts-only durable session keeps a fact log".to_owned(),
            ))
        })?;
        let log = logs.scoped(&state_id, true);
        let bounded = state
            .memory_budget()
            .is_some_and(|budget| budget.is_bounded());
        let limit = log
            .resend_turns()
            .map(|turns| {
                let turns = match crate::sim::mutated(crate::sim::Mutation::ReceiptsBelowWindow) {
                    true => turns.saturating_sub(1),
                    false => turns,
                };
                usize::try_from(turns).map_err(|_| {
                    agent_error(Error::InvalidState(format!(
                        "a resend window of {turns} turns does not fit in memory"
                    )))
                })
            })
            .transpose()?;
        let folded = fold_facts::<ClaudeFold>(&*log)
            .await
            .map_err(agent_store_error)?;
        let restored = folded.state().restored();
        let standing = folded.state().standing();
        let empty = folded.seq() == 0;
        let kept = (!empty).then_some(folded);
        let facts = ClaudeFacts::opened_folded(log, true, bounded, kept, empty)?;
        let journal = nanocode_agent_core::backend::ChildJournal::new(Arc::new(NoopChildJournal));
        let policy = Arc::new(ClaudeExecution {
            state_id,
            store: state.shared_store(),
            scratch: Mutex::new(ScratchInner::new(limit)),
            facts,
            resumes: nanocode_sync::Slot::new(restored.open.clone()),
            pending: nanocode_sync::Slot::new(Some(restored.steers.clone())),
            kept: nanocode_sync::AtomMap::default(),
        });
        let execution = Arc::clone(&policy);
        let (builder, synced, synced_stamp) = self
            .child_journal(journal)
            .folded_execution_policy(policy, restored)?;
        execution.facts.seed_synced(synced_stamp, synced);
        Ok(builder.folded_standing(standing))
    }
}

struct NoopChildJournal;

impl ChildJournalStore for NoopChildJournal {
    fn pending_turn(
        &self,
        _session_id: String,
    ) -> BackendFuture<std::io::Result<Option<(String, Value)>>> {
        Box::pin(async { Ok(None) })
    }

    fn cancelled_turns(
        &self,
        _session_id: String,
        _operation_ids: Vec<String>,
    ) -> BackendFuture<std::io::Result<Vec<String>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn load(&self) -> BackendFuture<std::io::Result<Option<String>>> {
        Box::pin(async { Ok(None) })
    }

    fn save(
        &self,
        _payload: String,
        _records: Vec<(Arc<str>, Arc<str>)>,
    ) -> BackendFuture<std::io::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn save_deferred(
        &self,
    ) -> BackendFuture<std::io::Result<Option<nanocode_agent_core::backend::DeferredJournal>>> {
        Box::pin(async { Ok(None) })
    }

    fn load_record(&self, _key: String) -> BackendFuture<std::io::Result<String>> {
        Box::pin(async {
            Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "child journal record unavailable",
            ))
        })
    }

    fn load_records(&self, _keys: Vec<String>) -> BackendFuture<std::io::Result<Vec<String>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn record_child(
        &self,
        _checkpoint: nanocode_agent_core::SessionCheckpoint,
    ) -> BackendFuture<std::io::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn flush(&self) -> BackendFuture<std::io::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn records_children(&self) -> bool {
        false
    }

    fn verifies_records(&self) -> bool {
        false
    }

    fn keeps_only_facts(&self) -> bool {
        true
    }
}

#[derive(Clone)]
enum KeptStep {
    Begun(Arc<str>),
    Completed(Arc<RawValue>),
    Notice(Arc<Value>),
}

enum OpStatus {
    Pending,
    Completed { output: Value },
    Failed { error: String },
    Cancelled,
}

impl OpStatus {
    const fn is_terminal(&self) -> bool {
        !matches!(self, Self::Pending)
    }
}

struct ScratchSteer {
    message_id: Option<String>,
    accepted_after_model_call_index: u32,
    model_call_index: Option<u32>,
    input_json: String,
    withdrawn: bool,
}

struct SteerReceipt {
    identity: String,
    withdrawn: bool,
    read: bool,
}

struct ScratchOp {
    input: Value,
    status: OpStatus,
    claimed: bool,
    running: bool,
    steers: Vec<ScratchSteer>,
    steer_receipts: HashMap<String, SteerReceipt>,
}

struct ScratchInner {
    ops: HashMap<String, ScratchOp>,
    order: VecDeque<String>,
    limit: Option<usize>,
    pruned: bool,
}

impl ScratchInner {
    fn new(limit: Option<usize>) -> Self {
        Self {
            ops: HashMap::new(),
            order: VecDeque::new(),
            limit,
            pruned: false,
        }
    }

    fn first_pending_unclaimed(&self) -> Option<&str> {
        self.order.iter().find_map(|id| {
            let op = self.ops.get(id)?;
            (!op.status.is_terminal() && !op.claimed).then_some(id.as_str())
        })
    }

    fn first_pending(&self) -> Option<&str> {
        self.order.iter().find_map(|id| {
            let op = self.ops.get(id)?;
            (!op.status.is_terminal()).then_some(id.as_str())
        })
    }

    fn prune(&mut self) {
        let Some(limit) = self.limit else {
            return;
        };
        let mut terminal = self
            .order
            .iter()
            .filter(|id| self.ops.get(*id).is_some_and(|op| op.status.is_terminal()))
            .count();
        if terminal <= limit {
            return;
        }
        let mut kept = VecDeque::with_capacity(self.order.len());
        while let Some(id) = self.order.pop_front() {
            if terminal > limit
                && self
                    .ops
                    .get(&id)
                    .is_some_and(|op| op.status.is_terminal())
            {
                self.ops.remove(&id);
                terminal -= 1;
                self.pruned = true;
            } else {
                kept.push_back(id);
            }
        }
        self.order = kept;
    }

    fn require_running(&self, id: &str) -> Result<&ScratchOp, Error> {
        let op = self.ops.get(id).ok_or_else(|| {
            Error::InvalidState(format!("operation `{id}` was not accepted"))
        })?;
        if !op.claimed {
            return Err(Error::OperationNotClaimed {
                operation_id: id.to_owned(),
            });
        }
        if op.status.is_terminal() {
            return Err(Error::OperationTerminal {
                operation_id: id.to_owned(),
            });
        }
        if !op.running {
            return Err(Error::AttemptNotStarted {
                operation_id: id.to_owned(),
            });
        }
        Ok(op)
    }

    fn require_running_mut(&mut self, id: &str) -> Result<&mut ScratchOp, Error> {
        let op = self.ops.get_mut(id).ok_or_else(|| {
            Error::InvalidState(format!("operation `{id}` was not accepted"))
        })?;
        if !op.claimed {
            return Err(Error::OperationNotClaimed {
                operation_id: id.to_owned(),
            });
        }
        if op.status.is_terminal() {
            return Err(Error::OperationTerminal {
                operation_id: id.to_owned(),
            });
        }
        if !op.running {
            return Err(Error::AttemptNotStarted {
                operation_id: id.to_owned(),
            });
        }
        Ok(op)
    }

    fn admit(
        &mut self,
        id: String,
        input: Value,
        automatic: bool,
    ) -> Result<(String, ClaudeAdmission), Error> {
        if automatic
            && let Some(pending_id) = self.first_pending_unclaimed().map(str::to_owned)
        {
            let stored_input = self.ops.get(&pending_id).map(|op| &op.input);
            if stored_input != Some(&input) {
                return Err(Error::OperationBlocked {
                    operation_id: id,
                    pending_id,
                });
            }
            if let Some(op) = self.ops.get_mut(&pending_id) {
                op.claimed = true;
            }
            return Ok((pending_id, ClaudeAdmission::Resume));
        }
        if let Some(op) = self.ops.get_mut(&id) {
            if op.input != input {
                return Err(Error::OperationConflict { operation_id: id });
            }
            if op.claimed {
                return Err(Error::OperationActive { operation_id: id });
            }
            return match &op.status {
                OpStatus::Pending => {
                    op.claimed = true;
                    Ok((id, ClaudeAdmission::Resume))
                }
                OpStatus::Completed { output } => Ok((
                    id,
                    ClaudeAdmission::Completed {
                        checkpoint: Value::Null,
                        output: output.clone(),
                    },
                )),
                OpStatus::Failed { error } => Ok((
                    id,
                    ClaudeAdmission::Failed {
                        checkpoint: Value::Null,
                        error: error.clone(),
                    },
                )),
                OpStatus::Cancelled => Ok((id, ClaudeAdmission::Cancelled)),
            };
        }
        if let Some(pending_id) = self.first_pending_unclaimed().map(str::to_owned) {
            return Err(Error::OperationBlocked {
                operation_id: id,
                pending_id,
            });
        }
        self.order.push_back(id.clone());
        self.ops.insert(
            id.clone(),
            ScratchOp {
                input,
                status: OpStatus::Pending,
                claimed: true,
                running: false,
                steers: Vec::new(),
                steer_receipts: HashMap::new(),
            },
        );
        Ok((id, ClaudeAdmission::Execute))
    }

    fn accept_steer(
        &mut self,
        id: &str,
        message_id: Option<String>,
        after: u32,
        identity: String,
        input_json: String,
    ) -> Result<Option<u32>, Error> {
        let op = self.require_running_mut(id)?;
        if let Some(mid) = &message_id
            && let Some(receipt) = op.steer_receipts.get(mid)
        {
            if receipt.identity != identity {
                return Err(Error::SteerConflict {
                    message_id: mid.clone(),
                });
            }
            if receipt.withdrawn {
                return Err(Error::SteerWithdrawn {
                    message_id: mid.clone(),
                });
            }
            return Ok(None);
        }
        let index = u32::try_from(op.steers.len())
            .ok()
            .and_then(|len| len.checked_add(1))
            .ok_or_else(|| Error::SteerRangeExhausted {
                operation_id: id.to_owned(),
            })?;
        if let Some(mid) = &message_id {
            op.steer_receipts.insert(
                mid.clone(),
                SteerReceipt {
                    identity,
                    withdrawn: false,
                    read: false,
                },
            );
        }
        op.steers.push(ScratchSteer {
            message_id,
            accepted_after_model_call_index: after,
            model_call_index: None,
            input_json,
            withdrawn: false,
        });
        Ok(Some(index))
    }

    fn steer_receipt(&self, message_id: &str, identity: &str) -> SteerReceiptStatus {
        let mut saw_withdrawn = false;
        for op in self.ops.values() {
            let Some(receipt) = op.steer_receipts.get(message_id) else {
                continue;
            };
            if receipt.identity != identity {
                return SteerReceiptStatus::Different;
            }
            if receipt.withdrawn {
                saw_withdrawn = true;
                continue;
            }
            return SteerReceiptStatus::Accepted;
        }
        if saw_withdrawn {
            SteerReceiptStatus::Withdrawn
        } else if self.pruned {
            SteerReceiptStatus::Unknown
        } else {
            SteerReceiptStatus::Absent
        }
    }

    fn carried(&self, id: &str, message_id: &str, identity: &str) -> Result<bool, Error> {
        let mut known = false;
        for (op_id, op) in &self.ops {
            let Some(receipt) = op.steer_receipts.get(message_id) else {
                continue;
            };
            if receipt.identity != identity {
                return Err(Error::SteerConflict {
                    message_id: message_id.to_owned(),
                });
            }
            if op_id == id {
                if receipt.withdrawn {
                    return Err(Error::SteerWithdrawn {
                        message_id: message_id.to_owned(),
                    });
                }
                return Ok(false);
            }
            if receipt.read {
                return Ok(false);
            }
            known = true;
        }
        if !known && self.pruned {
            return Err(Error::SteerUnknown {
                message_id: message_id.to_owned(),
            });
        }
        Ok(true)
    }
}

struct ClaudeExecution {
    state_id: String,
    store: SharedStore,
    scratch: Mutex<ScratchInner>,
    facts: ClaudeFacts,
    resumes: nanocode_sync::Slot<(String, u32)>,
    pending: nanocode_sync::Slot<Vec<(String, fold::PendingSteer)>>,
    kept: nanocode_sync::AtomMap<(String, String), KeptStep>,
}

enum HeldSteer {
    Placed(String),
    Unplaced(String),
    Seen,
}

fn same_json(left: &str, right: &str) -> bool {
    left == right
        || serde_json::from_str::<Value>(left)
            .ok()
            .zip(serde_json::from_str::<Value>(right).ok())
            .is_some_and(|(left, right)| left == right)
}

fn canonical_json(json: &str) -> AgentResult<String> {
    let value: Value = serde_json::from_str(json)
        .map_err(|error| nanocode_agent_core::NanocodeError::InvalidRequest(error.to_string()))?;
    serde_json::to_string(&value)
        .map_err(|error| nanocode_agent_core::NanocodeError::InvalidRequest(error.to_string()))
}

fn raw_input(json: &str) -> AgentResult<Box<RawValue>> {
    serde_json::from_str(json)
        .map_err(|error| nanocode_agent_core::NanocodeError::InvalidRequest(error.to_string()))
}

async fn held_steer(facts: &ClaudeFacts, message_id: &str) -> AgentResult<Option<HeldSteer>> {
    if crate::sim::mutated(crate::sim::Mutation::FactsSteerFoldIgnored) {
        return Ok(None);
    }
    let message_id_owned = message_id.to_owned();
    let message_id = message_id.to_owned();
    let folded = facts
        .read(move |fold| {
            fold.steer(&message_id).map(|receipt| match receipt {
                fold::SteerReceipt::Placed(input) => HeldSteer::Placed(input.to_owned()),
                fold::SteerReceipt::Unplaced(input) => HeldSteer::Unplaced(input.to_owned()),
            })
        })
        .await?;
    if folded.is_some() {
        return Ok(folded);
    }
    let seen = facts
        .holds(InputKind::Steer {
            message_id: Some(message_id_owned),
        })
        .await?;
    Ok(seen.then_some(HeldSteer::Seen))
}

async fn write_steer_fact(
    facts: &ClaudeFacts,
    turn: String,
    message_id: String,
    value: Box<RawValue>,
    after: u32,
) -> AgentResult<()> {
    if message_id.starts_with(COMPLETION_REQUEST_PREFIX)
        || held_steer(facts, &message_id).await?.is_some()
    {
        return Ok(());
    }
    let metadata = RawValue::from_string(
        serde_json::json!({ PENDING_AFTER: after, MOVED: true }).to_string(),
    )
    .map_err(|error| agent_error(Error::InvalidPayload(error)))?;
    facts
        .commit(Fact::Input(Input {
            turn,
            kind: InputKind::Steer {
                message_id: Some(message_id),
            },
            value,
            metadata,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }))
        .await?;
    Ok(())
}

impl ClaudeExecutionPolicy for ClaudeExecution {
    fn state_id(&self) -> &str {
        &self.state_id
    }

    fn admit(
        &self,
        id: String,
        input: Value,
        automatic: bool,
    ) -> PolicyFuture<'_, (String, ClaudeAdmission)> {
        Box::pin(async move {
            self.scratch
                .lock()
                .expect("scratch lock")
                .admit(id, input, automatic)
                .map_err(agent_error)
        })
    }

    fn begin_attempt(&self, id: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let mut inner = self.scratch.lock().expect("scratch lock");
            if let Some(pending_id) = inner.first_pending()
                && pending_id != id
            {
                return Err(agent_error(Error::OperationBlocked {
                    operation_id: id,
                    pending_id: pending_id.to_owned(),
                }));
            }
            let op = inner.ops.get_mut(&id).ok_or_else(|| {
                agent_error(Error::InvalidState(format!(
                    "operation `{id}` was not accepted"
                )))
            })?;
            if !op.claimed {
                return Err(agent_error(Error::OperationNotClaimed { operation_id: id }));
            }
            if op.status.is_terminal() {
                return Err(agent_error(Error::OperationTerminal { operation_id: id }));
            }
            if op.running {
                return Err(agent_error(Error::AttemptActive { operation_id: id }));
            }
            op.running = true;
            Ok(())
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
        Box::pin(async move {
            match self
                .steer_receipt(message_id.clone(), identity_json, input_json)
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
        })
    }

    fn unfinished_operation(&self, id: String) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            Ok(self
                .scratch
                .lock()
                .expect("scratch lock")
                .ops
                .get(&id)
                .is_some_and(|op| !op.status.is_terminal()))
        })
    }

    fn steer_receipt(
        &self,
        message_id: String,
        _identity_json: String,
        input_json: String,
    ) -> PolicyFuture<'_, SteerReceiptStatus> {
        Box::pin(async move {
            let identity = canonical_json(&input_json)?;
            let status = self
                .scratch
                .lock()
                .expect("scratch lock")
                .steer_receipt(&message_id, &identity);
            if !matches!(status, SteerReceiptStatus::Absent | SteerReceiptStatus::Unknown) {
                return Ok(status);
            }
            Ok(match held_steer(&self.facts, &message_id).await? {
                Some(HeldSteer::Placed(held) | HeldSteer::Unplaced(held))
                    if same_json(&held, &input_json) =>
                {
                    SteerReceiptStatus::Accepted
                }
                Some(HeldSteer::Seen) => SteerReceiptStatus::Accepted,
                Some(_) => SteerReceiptStatus::Different,
                None => SteerReceiptStatus::Absent,
            })
        })
    }

    fn accept_steer(
        &self,
        id: String,
        message_id: Option<String>,
        after: u32,
        _identity_json: String,
        input_json: String,
    ) -> PolicyFuture<'_, Option<u32>> {
        Box::pin(async move {
            let input = raw_input(&input_json)?;
            let identity = canonical_json(&input_json)?;
            let accepted = self
                .scratch
                .lock()
                .expect("scratch lock")
                .accept_steer(&id, message_id.clone(), after, identity, input_json)
                .map_err(agent_error)?;
            if let Some(message_id) = message_id
                && self.facts.reconciles()
                && accepted.is_some()
            {
                write_steer_fact(&self.facts, id, message_id, input, after).await?;
            }
            Ok(accepted)
        })
    }

    fn carry_steers(
        &self,
        id: String,
        steers: Vec<(String, String, String)>,
    ) -> PolicyFuture<'_, Vec<Option<(u32, u32)>>> {
        Box::pin(async move {
            let mut prepared = Vec::with_capacity(steers.len());
            for (message_id, _identity_json, input_json) in steers {
                let identity = canonical_json(&input_json)?;
                let input = raw_input(&input_json)?;
                let folded = held_steer(&self.facts, &message_id).await?;
                prepared.push((message_id, identity, input_json, input, folded));
            }
            let (results, to_write) = {
                let mut inner = self.scratch.lock().expect("scratch lock");
                let mut results = Vec::with_capacity(prepared.len());
                let mut to_write = Vec::new();
                inner.require_running(&id).map_err(agent_error)?;
                for (message_id, identity, input_json, input, folded) in prepared {
                    match folded {
                        Some(HeldSteer::Placed(held) | HeldSteer::Unplaced(held))
                            if !same_json(&held, &input_json) =>
                        {
                            return Err(agent_error(Error::SteerConflict { message_id }));
                        }
                        Some(HeldSteer::Placed(_) | HeldSteer::Seen)
                            if !crate::sim::mutated(
                                crate::sim::Mutation::FactsPlacedSteerCarried,
                            ) =>
                        {
                            results.push(None);
                            continue;
                        }
                        Some(HeldSteer::Placed(_) | HeldSteer::Unplaced(_) | HeldSteer::Seen)
                        | None => {}
                    }
                    if !inner.carried(&id, &message_id, &identity).map_err(agent_error)? {
                        results.push(None);
                        continue;
                    }
                    let accepted = inner
                        .accept_steer(&id, Some(message_id.clone()), 0, identity, input_json)
                        .map_err(agent_error)?;
                    if let Some(index) = accepted {
                        to_write.push((message_id, input, 0));
                        results.push(Some((index, 0)));
                    } else {
                        results.push(None);
                    }
                }
                (results, to_write)
            };
            if self.facts.reconciles() {
                for (message_id, input, after) in to_write {
                    write_steer_fact(&self.facts, id.clone(), message_id, input, after).await?;
                }
            }
            Ok(results)
        })
    }

    fn retained_steers(&self, id: String) -> PolicyFuture<'_, Vec<ClaudeSteer>> {
        Box::pin(async move {
            let pending = self.pending.take().unwrap_or_default();
            let mut inner = self.scratch.lock().expect("scratch lock");
            for (message_id, steer) in pending {
                if steer.turn != id {
                    continue;
                }
                let identity = canonical_json(&steer.input)?;
                let _ = inner
                    .accept_steer(&id, Some(message_id), steer.after, identity, steer.input)
                    .map_err(agent_error)?;
            }
            let op = inner.require_running(&id).map_err(agent_error)?;
            Ok(op
                .steers
                .iter()
                .enumerate()
                .filter(|(_, steer)| !steer.withdrawn)
                .map(|(offset, steer)| ClaudeSteer {
                    message_id: steer.message_id.clone(),
                    index: offset as u32 + 1,
                    accepted_after_model_call_index: steer.accepted_after_model_call_index,
                    model_call_index: steer.model_call_index,
                    input_json: steer.input_json.clone(),
                })
                .collect())
        })
    }

    fn withdraw_steer(&self, id: String, index: u32) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let mut inner = self.scratch.lock().expect("scratch lock");
            let op = inner.require_running_mut(&id).map_err(agent_error)?;
            if let Some(offset) = index.checked_sub(1).map(|i| i as usize)
                && let Some(steer) = op.steers.get_mut(offset)
            {
                steer.withdrawn = true;
                if let Some(mid) = &steer.message_id
                    && let Some(receipt) = op.steer_receipts.get_mut(mid)
                {
                    receipt.withdrawn = true;
                }
            }
            Ok(())
        })
    }

    fn bind_steer(&self, id: String, index: u32, boundary: u32) -> PolicyFuture<'_, ()> {
        self.bind_steers(id, index..=index, boundary)
    }

    fn bind_steers(
        &self,
        id: String,
        steers: std::ops::RangeInclusive<u32>,
        boundary: u32,
    ) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let newly_bound = {
                let mut inner = self.scratch.lock().expect("scratch lock");
                let mut newly_bound = Vec::new();
                let op = inner.require_running_mut(&id).map_err(agent_error)?;
                for index in steers {
                    let Some(offset) = index.checked_sub(1).map(|i| i as usize) else {
                        continue;
                    };
                    let Some(steer) = op.steers.get_mut(offset) else {
                        continue;
                    };
                    if steer.withdrawn || steer.model_call_index.is_some() {
                        continue;
                    }
                    steer.model_call_index = Some(boundary);
                    if let Some(mid) = &steer.message_id {
                        if let Some(receipt) = op.steer_receipts.get_mut(mid) {
                            receipt.read = true;
                        }
                        if self.facts.reconciles() {
                            let raw = raw_input(&steer.input_json)?;
                            newly_bound.push((
                                mid.clone(),
                                raw,
                                steer.accepted_after_model_call_index,
                            ));
                        }
                    }
                }
                newly_bound
            };
            for (message_id, input, after) in newly_bound {
                write_steer_fact(&self.facts, id.clone(), message_id, input, after).await?;
            }
            Ok(())
        })
    }

    fn continuation(&self, _id: String) -> PolicyFuture<'_, Option<Value>> {
        Box::pin(async { Ok(None) })
    }

    fn advance(&self, _id: String, _state: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn advance_encoded(&self, _id: String, _state: Box<RawValue>) -> PolicyFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn begin_step(
        &self,
        id: String,
        step_id: String,
        kind: String,
        input: Value,
    ) -> PolicyFuture<'_, Step> {
        Box::pin(async move { self.begin_kept(&id, step_id, &kind, Some(input)) })
    }

    fn begin_step_encoded(
        &self,
        id: String,
        step_id: String,
        kind: String,
        input: Box<RawValue>,
    ) -> PolicyFuture<'_, Step> {
        Box::pin(async move {
            let input = (kind == "developer_notice")
                .then(|| serde_json::from_str(input.get()))
                .transpose()
                .map_err(|error| agent_error(Error::InvalidPayload(error)))?;
            self.begin_kept(&id, step_id, &kind, input)
        })
    }

    fn commit_writes<'a>(
        &'a self,
        id: String,
        writes: Vec<JournalWrite>,
        begin: Option<BeginRequest<'a>>,
    ) -> PolicyFuture<'a, Option<Step>> {
        Box::pin(async move {
            for write in writes {
                self.keep_write(&id, write)?;
            }
            let Some(begin) = begin else {
                return Ok(None);
            };
            let input = (begin.kind == "developer_notice")
                .then(|| serde_json::from_str(begin.input.get()))
                .transpose()
                .map_err(|error| agent_error(Error::InvalidPayload(error)))?;
            self.begin_kept(&id, begin.step_id, &begin.kind, input)
                .map(Some)
        })
    }

    fn defer_writes(&self, id: String, writes: Vec<JournalWrite>) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            for write in writes {
                self.keep_write(&id, write)?;
            }
            Ok(())
        })
    }

    fn complete_step(&self, id: String, step_id: String, output: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let output = serde_json::value::to_raw_value(&output)
                .map_err(|error| agent_error(Error::InvalidPayload(error)))?;
            self.complete_kept(&id, step_id, Arc::from(output));
            Ok(())
        })
    }

    fn complete(&self, id: String, _checkpoint: Value, output: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.forget_kept(&id);
            let mut inner = self.scratch.lock().expect("scratch lock");
            let op = inner.require_running_mut(&id).map_err(agent_error)?;
            for steer in &op.steers {
                if !steer.withdrawn
                    && steer.model_call_index.is_some()
                    && let Some(mid) = &steer.message_id
                    && let Some(receipt) = op.steer_receipts.get_mut(mid)
                {
                    receipt.read = true;
                }
            }
            op.status = OpStatus::Completed { output };
            op.claimed = false;
            op.running = false;
            inner.prune();
            Ok(())
        })
    }

    fn fail(&self, id: String, _checkpoint: Value, error: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.forget_kept(&id);
            let mut inner = self.scratch.lock().expect("scratch lock");
            let op = inner.require_running_mut(&id).map_err(agent_error)?;
            op.status = OpStatus::Failed { error };
            op.claimed = false;
            op.running = false;
            inner.prune();
            Ok(())
        })
    }

    fn fail_attempt(&self, id: String, _checkpoint: Value, _error: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let mut inner = self.scratch.lock().expect("scratch lock");
            let op = inner.require_running_mut(&id).map_err(agent_error)?;
            op.claimed = false;
            op.running = false;
            Ok(())
        })
    }

    fn cancel(&self, id: String, _checkpoint: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.forget_kept(&id);
            let mut inner = self.scratch.lock().expect("scratch lock");
            let op = inner.require_running_mut(&id).map_err(agent_error)?;
            op.status = OpStatus::Cancelled;
            op.claimed = false;
            op.running = false;
            inner.prune();
            Ok(())
        })
    }

    fn settle_encoded(
        &self,
        id: String,
        _checkpoint: EncodedState,
        settlement: Settlement,
    ) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            match settlement {
                Settlement::Complete(output) => {
                    let output: Value = serde_json::from_str(output.get())
                        .map_err(crate::agent::provider_error)?;
                    self.complete(id, Value::Null, output).await
                }
                Settlement::Fail(error) => self.fail(id, Value::Null, error).await,
                Settlement::FailAttempt(error) => self.fail_attempt(id, Value::Null, error).await,
                Settlement::Cancel => self.cancel(id, Value::Null).await,
            }
        })
    }

    fn pages_messages(&self) -> bool {
        false
    }

    fn journals_continuation(&self) -> bool {
        false
    }

    fn passed(&self, id: &str, round: u32) {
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

    fn cancel_unstarted(&self, id: String) -> PolicyFuture<'_, bool> {
        Box::pin(async move {
            if self.kept_any(&id) {
                return Ok(false);
            }
            let mut inner = self.scratch.lock().expect("scratch lock");
            let Some(op) = inner.ops.get_mut(&id) else {
                return Ok(false);
            };
            if !op.claimed || op.status.is_terminal() {
                return Ok(false);
            }
            op.status = OpStatus::Cancelled;
            op.claimed = false;
            op.running = false;
            inner.prune();
            Ok(true)
        })
    }

    fn release(&self, id: String) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let mut inner = self.scratch.lock().expect("scratch lock");
            if let Some(op) = inner.ops.get_mut(&id) {
                op.claimed = false;
                op.running = false;
            }
            Ok(())
        })
    }

    fn shutdown(&self) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.facts.close().await?;
            Ok(())
        })
    }

    fn checkpoint(&self, _state: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn snapshot_due(&self, gates: u64, bytes: u64) -> PolicyFuture<'_, bool> {
        Box::pin(async move { self.facts.snapshot_due(gates, bytes).await })
    }

    fn snapshot(&self) -> PolicyFuture<'_, bool> {
        Box::pin(async move { self.facts.snapshot().await })
    }

    fn developer_notices(&self, id: String) -> PolicyFuture<'_, Vec<(String, String)>> {
        Box::pin(async move { self.kept_notices(&id) })
    }

    fn facts(&self) -> Option<&ClaudeFacts> {
        Some(&self.facts)
    }

    fn facts_store(&self) -> Option<SharedStore> {
        Some(self.store.clone())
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
            Some(KeptStep::Begun(begun)) => Err(agent_error(Error::InvalidState(format!(
                "step `{}` began as {begun} and again as {kind}",
                key.1
            )))),
            Some(KeptStep::Completed(output)) => serde_json::from_str(output.get())
                .map(Step::Replay)
                .map_err(|error| agent_error(Error::InvalidPayload(error))),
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
            JournalWrite::Advance(_) => Err(agent_error(Error::InvalidState(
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
                    .map_err(|error| agent_error(Error::InvalidPayload(error)))
            })
            .collect()
    }
}
