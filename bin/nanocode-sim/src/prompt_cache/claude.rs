use std::{
    cell::RefCell,
    collections::VecDeque,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    Agent, Claude, ClaudeClient, ClaudeHarness, DurableAgentExt, ForkRequest, HarnessFamily,
    ModelSelection, Nanocode, PromptRequest, SessionCheckpoint, Thinking,
    claude::{
        ClaudeHookFuture, ClaudeLifecycleEvent, ClaudeLifecycleInvocation, ClaudeLifecycleOutcome,
        ClaudeToolDecision, ClaudeToolHooks, ClaudeToolInvocation, ClaudeToolReply, ClaudeTools,
        ThinkingRetention as ClaudeThinkingRetention, ToolDefinition, ToolResultContent,
        durability::ClaudeExtract,
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::{
        DurableSession, EncodedPayload, MemoryBlobStore, OwnerId, SharedBlobStore, StateStore,
    },
};
use nanocode_gatelog::{
    AtRisk, Codec, GateStore, MemoryGates, ThinkingRetention as GateThinkingRetention,
};
use nanocode_gates::{GateConfig, GateFacts, GateStateStore, Policy, Tools, Window};
use nanocode_sync::Atom;
use nanocode_tool_host::{
    effects::{EffectClass, Recovered},
    embedded::HostFuture,
    image::ImageHistory,
};
use nanocode_types_core::{Prompt, UserInput};
use serde_json::{Map, Value, json};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    prompt_cache::{PromptCacheMutation, PromptCacheStats},
    rng::{Rng, fnv},
    sqlstore::SimSql,
};

const MODEL_SONNET: &str = "claude-sonnet-4-6";
const MODEL_OPUS: &str = "claude-opus-5-5";
const MODEL_OPENAI: &str = "gpt-5.4";
const EPOCH_LIMIT: Duration = Duration::from_secs(7_200);
const TINY_PNG_DATA_URL: &str = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

type ReplyFn = Arc<dyn Fn(usize, &CapturedRequest) -> ScriptedReply + Send + Sync>;

#[derive(Clone, Debug)]
struct CapturedRequest {
    body: String,
}

enum ScriptedReply {
    Sse { status: u16, body: String },
    Hang,
}

struct MockTransport {
    requests: Arc<Atom<Vec<CapturedRequest>>>,
    replies: Mutex<VecDeque<ScriptedReply>>,
    handler: Option<ReplyFn>,
    clock: Arc<Clock>,
}

impl MockTransport {
    fn scripted(clock: &Arc<Clock>, replies: Vec<ScriptedReply>) -> Arc<Self> {
        Arc::new(Self {
            requests: Arc::new(Atom::new(Vec::new())),
            replies: Mutex::new(VecDeque::from(replies)),
            handler: None,
            clock: Arc::clone(clock),
        })
    }

    fn dynamic(
        clock: &Arc<Clock>,
        handler: impl Fn(usize, &CapturedRequest) -> ScriptedReply + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            requests: Arc::new(Atom::new(Vec::new())),
            replies: Mutex::new(VecDeque::new()),
            handler: Some(Arc::new(handler)),
            clock: Arc::clone(clock),
        })
    }

    fn captured(&self) -> Vec<CapturedRequest> {
        (*self.requests.get()).clone()
    }
}

struct TransportHandle(Arc<MockTransport>);

impl HttpTransport for TransportHandle {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        let captured = CapturedRequest {
            body: String::from_utf8_lossy(request.body.as_bytes()).into_owned(),
        };
        let index = self.0.requests.update(|list| {
            let idx = list.len();
            list.push(captured.clone());
            idx
        });
        let reply = if let Some(handler) = &self.0.handler {
            handler(index, &captured)
        } else {
            self.0
                .replies
                .lock()
                .expect("mock replies lock")
                .pop_front()
                .unwrap_or_else(|| ScriptedReply::Sse {
                    status: 200,
                    body: sse_text(&format!("msg_default_{index}"), MODEL_SONNET, "ok", 120, 16),
                })
        };
        let clock = Arc::clone(&self.0.clock);
        Box::pin(async move {
            match reply {
                ScriptedReply::Sse { status, body } => {
                    let status_code = nanocode_http::types::StatusCode::from_u16(status)
                        .unwrap_or(nanocode_http::types::StatusCode::OK);
                    let mut headers = nanocode_http::header::HeaderMap::new();
                    let content_type = if status == 200 {
                        "text/event-stream"
                    } else {
                        "application/json"
                    };
                    headers.insert(
                        nanocode_http::header::CONTENT_TYPE,
                        nanocode_http::header::HeaderValue::from_static(content_type),
                    );
                    Ok(HttpResponse::new(
                        status_code,
                        headers,
                        Box::pin(nanocode_sync::stream::once(async { Ok(body.into_bytes()) })),
                    ))
                }
                ScriptedReply::Hang => {
                    clock.sleep(Duration::from_secs(3_600)).await;
                    Err(HttpError::Transport {
                        detail: "simulated hang timeout".into(),
                        retryable: false,
                        timeout: true,
                        unsent: false,
                    })
                }
            }
        })
    }
}

struct NoEffects;

impl Tools for NoEffects {
    fn effect(&self, _name: &str) -> EffectClass {
        EffectClass::None
    }

    fn recover<'a>(
        &'a self,
        _name: &'a str,
        _key: &'a nanocode_gatelog::Key,
    ) -> HostFuture<'a, Result<Recovered, String>> {
        Box::pin(async { Ok(Recovered::Unknown) })
    }
}

fn sim_client(transport: Arc<MockTransport>, base_url: &str) -> Result<ClaudeClient, String> {
    let client = ClaudeClient::messages_api(
        base_url,
        "sk-ant-sim-key",
        Duration::from_secs(600),
        Duration::from_secs(600),
    )
    .map_err(|err| format!("build sim client: {err}"))?;
    Ok(client.with_transport(TransportHandle(transport)))
}

fn gate_facts(gates: &Arc<MemoryGates>, tool_names: Vec<String>) -> Arc<GateFacts> {
    let cloned = Arc::clone(gates);
    let store: Arc<dyn GateStore> = cloned;
    Arc::new(
        GateFacts::new(GateConfig {
            store,
            policy: Policy {
                codec: Codec::Plain,
                at_risk: AtRisk::default(),
                seen: Window::Turns(16),
                thinking: GateThinkingRetention::Session,
            },
            extract: Arc::new(ClaudeExtract::new(tool_names)),
            tools: Arc::new(NoEffects),
            workspace: None,
        })
        .pin_model_boundaries(),
    )
}

fn shuffle_slice<T>(rng: &mut Rng, items: &mut [T]) {
    if items.len() <= 1 {
        return;
    }
    for i in (1..items.len()).rev() {
        let j = usize::try_from(rng.below((i + 1) as u64)).unwrap_or(0);
        items.swap(i, j);
    }
}

fn sse_text(
    msg_id: &str,
    model: &str,
    text: &str,
    input_tokens: u64,
    output_tokens: u64,
) -> String {
    let start = json!({
        "type": "message_start",
        "message": {
            "id": msg_id,
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [],
            "stop_reason": null,
            "stop_sequence": null,
            "usage": {
                "input_tokens": input_tokens,
                "output_tokens": 0
            }
        }
    });
    let block_start = json!({
        "type": "content_block_start",
        "index": 0,
        "content_block": { "type": "text", "text": "" }
    });
    let delta = json!({
        "type": "content_block_delta",
        "index": 0,
        "delta": { "type": "text_delta", "text": text }
    });
    let block_stop = json!({ "type": "content_block_stop", "index": 0 });
    let msg_delta = json!({
        "type": "message_delta",
        "delta": { "stop_reason": "end_turn", "stop_sequence": null },
        "usage": { "output_tokens": output_tokens }
    });
    let msg_stop = json!({ "type": "message_stop" });
    format!(
        "event: message_start\ndata: {start}\n\n\
         event: content_block_start\ndata: {block_start}\n\n\
         event: content_block_delta\ndata: {delta}\n\n\
         event: content_block_stop\ndata: {block_stop}\n\n\
         event: message_delta\ndata: {msg_delta}\n\n\
         event: message_stop\ndata: {msg_stop}\n\n"
    )
}

fn sse_tool_use(
    msg_id: &str,
    model: &str,
    thinking: Option<(&str, &str)>,
    call_id: &str,
    tool_name: &str,
    input: &Value,
) -> String {
    let start = json!({
        "type": "message_start",
        "message": {
            "id": msg_id,
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [],
            "stop_reason": null,
            "stop_sequence": null,
            "usage": { "input_tokens": 180, "output_tokens": 0 }
        }
    });
    let mut out = format!("event: message_start\ndata: {start}\n\n");
    let mut next_index = 0u64;
    if let Some((thought, signature)) = thinking {
        let ts = json!({
            "type": "content_block_start",
            "index": next_index,
            "content_block": { "type": "thinking", "thinking": "", "signature": "" }
        });
        let td = json!({
            "type": "content_block_delta",
            "index": next_index,
            "delta": { "type": "thinking_delta", "thinking": thought }
        });
        let sd = json!({
            "type": "content_block_delta",
            "index": next_index,
            "delta": { "type": "signature_delta", "signature": signature }
        });
        let te = json!({ "type": "content_block_stop", "index": next_index });
        out.push_str(&format!(
            "event: content_block_start\ndata: {ts}\n\n\
             event: content_block_delta\ndata: {td}\n\n\
             event: content_block_delta\ndata: {sd}\n\n\
             event: content_block_stop\ndata: {te}\n\n"
        ));
        next_index += 1;
    }
    let tool_start = json!({
        "type": "content_block_start",
        "index": next_index,
        "content_block": {
            "type": "tool_use",
            "id": call_id,
            "name": tool_name,
            "input": {}
        }
    });
    let input_json = serde_json::to_string(input).expect("tool input json");
    let tool_delta = json!({
        "type": "content_block_delta",
        "index": next_index,
        "delta": { "type": "input_json_delta", "partial_json": input_json }
    });
    let tool_stop = json!({ "type": "content_block_stop", "index": next_index });
    let msg_delta = json!({
        "type": "message_delta",
        "delta": { "stop_reason": "tool_use", "stop_sequence": null },
        "usage": { "output_tokens": 32 }
    });
    let msg_stop = json!({ "type": "message_stop" });
    out.push_str(&format!(
        "event: content_block_start\ndata: {tool_start}\n\n\
         event: content_block_delta\ndata: {tool_delta}\n\n\
         event: content_block_stop\ndata: {tool_stop}\n\n\
         event: message_delta\ndata: {msg_delta}\n\n\
         event: message_stop\ndata: {msg_stop}\n\n"
    ));
    out
}

fn sse_openai_text(resp_id: &str, model: &str, text: &str) -> String {
    let created = json!({
        "type": "response.created",
        "response": { "id": resp_id, "model": model, "status": "in_progress" }
    });
    let added = json!({
        "type": "response.output_item.added",
        "output_index": 0,
        "item": {
            "type": "message",
            "id": format!("msg_{resp_id}"),
            "role": "assistant",
            "status": "in_progress",
            "content": []
        }
    });
    let delta = json!({
        "type": "response.output_text.delta",
        "output_index": 0,
        "content_index": 0,
        "delta": text
    });
    let done = json!({
        "type": "response.output_item.done",
        "output_index": 0,
        "item": {
            "type": "message",
            "id": format!("msg_{resp_id}"),
            "role": "assistant",
            "status": "completed",
            "content": [{ "type": "output_text", "text": text }]
        }
    });
    let completed = json!({
        "type": "response.completed",
        "response": {
            "id": resp_id,
            "model": model,
            "status": "completed",
            "usage": { "input_tokens": 100, "output_tokens": 12 }
        }
    });
    format!(
        "event: response.created\ndata: {created}\n\n\
         event: response.output_item.added\ndata: {added}\n\n\
         event: response.output_text.delta\ndata: {delta}\n\n\
         event: response.output_item.done\ndata: {done}\n\n\
         event: response.completed\ndata: {completed}\n\n"
    )
}

fn run_epoch<T>(
    seed: u64,
    label: &str,
    clock: &Arc<Clock>,
    limit: Duration,
    work: impl Future<Output = Result<T, String>>,
) -> (Ended, Option<Result<T, String>>) {
    crate::host::enter(seed, clock);
    let result = RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, label));
    let task: Task<'_> = Box::pin(async {
        result.replace(Some(work.await));
    });
    let budget = u64::try_from(limit.as_nanos()).expect("epoch limit fits u64");
    let ended = executor.run(vec![task], Some(clock.now_ns().saturating_add(budget)));
    while !crate::host::spawned().is_empty() {}
    (ended, result.into_inner())
}

fn run_sync<T>(
    seed: u64,
    label: &str,
    clock: &Arc<Clock>,
    work: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    match run_epoch(seed, label, clock, EPOCH_LIMIT, work) {
        (Ended::Finished, Some(res)) => res,
        (Ended::Finished, None) => Err(format!("{label}: finished without returning a result")),
        (ended, _) => Err(format!("{label}: epoch ended unexpectedly: {ended:?}")),
    }
}

fn parse_wire(body: &str, label: &str) -> Result<Value, String> {
    serde_json::from_str(body).map_err(|err| format!("{label}: invalid wire JSON: {err}"))
}

fn has_one_hour_ttl(wire: &Value) -> bool {
    if wire
        .get("cache_control")
        .and_then(|cc| cc.get("ttl"))
        .and_then(Value::as_str)
        == Some("1h")
    {
        return true;
    }
    for field in ["system", "tools"] {
        if let Some(items) = wire.get(field).and_then(Value::as_array)
            && items.iter().any(|item| {
                item.get("cache_control")
                    .and_then(|cc| cc.get("ttl"))
                    .and_then(Value::as_str)
                    == Some("1h")
            })
        {
            return true;
        }
    }
    false
}

fn shuffled_tool_def(name: &str, desc: &str, rng: &mut Rng) -> ToolDefinition {
    let mut keys = vec!["alpha_k", "beta_k", "gamma_k", "delta_k"];
    shuffle_slice(rng, &mut keys);
    let mut props = Map::new();
    for key in keys {
        props.insert(key.to_owned(), json!({ "type": "string" }));
    }
    let mut root = Map::new();
    root.insert("type".to_owned(), json!("object"));
    root.insert("properties".to_owned(), Value::Object(props));
    ToolDefinition {
        name: name.into(),
        description: desc.into(),
        input_schema: Value::Object(root).into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    }
}

fn simple_tool_catalog(defs: Vec<ToolDefinition>) -> ClaudeTools {
    let mut tools = ClaudeTools::new();
    for def in defs {
        let name = def.name.clone();
        tools = tools.tool_with_context(def, move |_input: Value, _inv| {
            let name = name.clone();
            async move {
                Ok(ClaudeToolReply::success(ToolResultContent::Text(format!(
                    "ok:{name}"
                ))))
            }
        });
    }
    tools
}

fn wire_field_bytes(wire: &Value, field: &str, label: &str) -> Result<Vec<u8>, String> {
    let val = wire
        .get(field)
        .ok_or_else(|| format!("{label}: missing '{field}' field on wire"))?;
    serde_json::to_vec(val).map_err(|err| format!("{label}: serialize '{field}': {err}"))
}

fn messages_contain_text(wire: &Value, needle: &str) -> bool {
    wire.get("messages")
        .and_then(|m| serde_json::to_string(m).ok())
        .is_some_and(|s| s.contains(needle))
}

async fn run_prompt(agent: &Agent, request: PromptRequest) -> Result<String, String> {
    let turn = agent
        .prompt(request)
        .await
        .map_err(|err| format!("prompt submit failed: {err}"))?;
    let outcome = turn
        .result()
        .await
        .map_err(|err| format!("prompt turn failed: {err}"))?;
    Ok(outcome.into_final_message())
}

fn record_wires(digest: &mut u64, requests: &[CapturedRequest]) {
    for req in requests {
        *digest = fnv(*digest, req.body.as_bytes());
    }
}

// 1. claude_folded_cache_ttl_dropped (FoldedCacheTtlDropped)
fn check_folded_cache_ttl(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "claude_folded_cache_ttl");
    let clock = Clock::new();
    let wait1 = Duration::from_secs(310 + rng.below(60));
    let wait2 = Duration::from_secs(60 + rng.below(120));
    let session_id = format!("sim-folded-ttl-{seed}");

    let wires = run_sync(seed, "claude_folded_cache_ttl", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let gates = Arc::new(MemoryGates::new());
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_ttl_1", MODEL_SONNET, "t1", 200, 10),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_ttl_2", MODEL_SONNET, "t2", 240, 10),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_ttl_3", MODEL_SONNET, "t3", 280, 10),
                    },
                ],
            );

            {
                let facts = gate_facts(&gates, Vec::new());
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 1: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id.clone())
                .durability(state)
                .await
                .map_err(|err| format!("durability 1: {err}"))?
                .build()
                .map_err(|err| format!("build 1: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("turn1-{seed}"))).await?;
                clock.skip(wait1);
                run_prompt(&agent, PromptRequest::new(format!("turn2-{seed}"))).await?;
                facts
                    .log(&session_id)
                    .ack()
                    .await
                    .map_err(|err| format!("ack gate log: {err}"))?;
            }

            clock.skip(wait2);

            {
                let facts = gate_facts(&gates, Vec::new());
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 2: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id)
                .durability(state)
                .await
                .map_err(|err| format!("durability 2: {err}"))?
                .build()
                .map_err(|err| format!("build 2: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("turn3-{seed}"))).await?;
            }

            Ok(transport.captured())
        }
    })?;

    if wires.len() != 3 {
        return Err(format!(
            "claude_folded_cache_ttl: expected 3 requests, got {}",
            wires.len()
        ));
    }
    let w1 = parse_wire(&wires[0].body, "folded_ttl_1")?;
    let w2 = parse_wire(&wires[1].body, "folded_ttl_2")?;
    let w3 = parse_wire(&wires[2].body, "folded_ttl_3")?;
    if has_one_hour_ttl(&w1) {
        return Err("claude_folded_cache_ttl: Turn 1 unexpectedly started with 1h TTL".into());
    }
    if !has_one_hour_ttl(&w2) {
        return Err("claude_folded_cache_ttl: Turn 2 did not upgrade to 1h TTL after >305s".into());
    }
    if !has_one_hour_ttl(&w3) {
        return Err(
            "claude_folded_cache_ttl_dropped: cold-resumed Turn 3 lost ttl=1h after 10m".into(),
        );
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cold_resumes += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 2. claude_folded_requested_at_dropped (FoldedRequestedAtDropped)
fn check_folded_requested_at(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "claude_folded_requested_at");
    let clock = Clock::new();
    let wait = Duration::from_secs(310 + rng.below(60));
    let session_id = format!("sim-folded-reqat-{seed}");

    let wires = run_sync(seed, "claude_folded_requested_at", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let gates = Arc::new(MemoryGates::new());
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_reqat_1", MODEL_SONNET, "t1", 200, 10),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_reqat_2", MODEL_SONNET, "t2", 240, 10),
                    },
                ],
            );

            {
                let facts = gate_facts(&gates, Vec::new());
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 1: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id.clone())
                .durability(state)
                .await
                .map_err(|err| format!("durability 1: {err}"))?
                .build()
                .map_err(|err| format!("build 1: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("turn1-reqat-{seed}"))).await?;
                facts
                    .log(&session_id)
                    .ack()
                    .await
                    .map_err(|err| format!("ack gate log: {err}"))?;
            }

            clock.skip(wait);

            {
                let facts = gate_facts(&gates, Vec::new());
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 2: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id)
                .durability(state)
                .await
                .map_err(|err| format!("durability 2: {err}"))?
                .build()
                .map_err(|err| format!("build 2: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("turn2-reqat-{seed}"))).await?;
            }

            Ok(transport.captured())
        }
    })?;

    if wires.len() != 2 {
        return Err(format!(
            "claude_folded_requested_at: expected 2 requests, got {}",
            wires.len()
        ));
    }
    let w1 = parse_wire(&wires[0].body, "folded_reqat_1")?;
    let w2 = parse_wire(&wires[1].body, "folded_reqat_2")?;
    if has_one_hour_ttl(&w1) {
        return Err("claude_folded_requested_at: Turn 1 unexpectedly started with 1h TTL".into());
    }
    if !has_one_hour_ttl(&w2) {
        return Err(
            "claude_folded_requested_at_dropped: cold-resumed Turn 2 did not upgrade to 1h TTL via outlived_cache()"
                .into(),
        );
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cold_resumes += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 3. claude_folded_prefix_dropped (FoldedPrefixDropped)
fn check_folded_prefix(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "claude_folded_prefix");
    let clock = Clock::new();
    let session_id = format!("sim-folded-prefix-{seed}");
    let mut tools_v1 = vec![
        shuffled_tool_def("alpha_tool", &format!("alpha v1 {seed}"), &mut rng),
        shuffled_tool_def("beta_tool", &format!("beta v1 {seed}"), &mut rng),
    ];
    shuffle_slice(&mut rng, &mut tools_v1);
    let mut tools_v2 = vec![
        shuffled_tool_def("alpha_tool", &format!("alpha v1 {seed}"), &mut rng),
        shuffled_tool_def("beta_tool", &format!("beta v2 edited {seed}"), &mut rng),
        shuffled_tool_def("gamma_tool", &format!("gamma added {seed}"), &mut rng),
    ];
    shuffle_slice(&mut rng, &mut tools_v2);

    let wires = run_sync(seed, "claude_folded_prefix", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let gates = Arc::new(MemoryGates::new());
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_pref_1", MODEL_SONNET, "p1", 200, 10),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_pref_2", MODEL_SONNET, "p2", 260, 10),
                    },
                ],
            );

            {
                let facts = gate_facts(&gates, vec!["alpha_tool".into(), "beta_tool".into()]);
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 1: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id.clone())
                .model_instructions(MODEL_SONNET, format!("instructions v1 {seed}"))
                .tools_factory(move |_| Ok(simple_tool_catalog(tools_v1.clone())))
                .durability(state)
                .await
                .map_err(|err| format!("durability 1: {err}"))?
                .build()
                .map_err(|err| format!("build 1: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("pref1-{seed}"))).await?;
                facts
                    .log(&session_id)
                    .ack()
                    .await
                    .map_err(|err| format!("ack gate log: {err}"))?;
            }

            clock.skip(Duration::from_secs(30));

            {
                let facts = gate_facts(
                    &gates,
                    vec!["alpha_tool".into(), "beta_tool".into(), "gamma_tool".into()],
                );
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 2: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id)
                .model_instructions(MODEL_SONNET, format!("instructions v2 changed {seed}"))
                .tools_factory(move |_| Ok(simple_tool_catalog(tools_v2.clone())))
                .durability(state)
                .await
                .map_err(|err| format!("durability 2: {err}"))?
                .build()
                .map_err(|err| format!("build 2: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("pref2-{seed}"))).await?;
            }

            Ok(transport.captured())
        }
    })?;

    if wires.len() != 2 {
        return Err(format!(
            "claude_folded_prefix: expected 2 requests, got {}",
            wires.len()
        ));
    }
    let w1 = parse_wire(&wires[0].body, "folded_prefix_1")?;
    let w2 = parse_wire(&wires[1].body, "folded_prefix_2")?;
    let sys1 = wire_field_bytes(&w1, "system", "folded_prefix_1")?;
    let sys2 = wire_field_bytes(&w2, "system", "folded_prefix_2")?;
    let tools1 = wire_field_bytes(&w1, "tools", "folded_prefix_1")?;
    let tools2 = wire_field_bytes(&w2, "tools", "folded_prefix_2")?;
    if sys1 != sys2 {
        return Err(
            "claude_folded_prefix_dropped: Turn 2 system prefix diverged from Turn 1".into(),
        );
    }
    if tools1 != tools2 {
        return Err(
            "claude_folded_prefix_dropped: Turn 2 tools prefix diverged from Turn 1".into(),
        );
    }
    if !messages_contain_text(&w2, "gamma_tool") {
        return Err(
            "claude_folded_prefix: Turn 2 missing inline ToolAddition for gamma_tool".into(),
        );
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cold_resumes += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 4. claude_folded_date_strict_ttl_match (FoldedDateStrictTtlMatch)
fn check_folded_date_strict_ttl(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "claude_folded_date_strict_ttl");
    let clock = Clock::new();
    let midnight = nanocode_platform::UNIX_EPOCH
        + Duration::from_secs(crate::host::SIMULATED_START_UNIX_SECS + 86_400);
    let offset = nanocode_platform::utc_offset_seconds(midnight);
    let before_midnight = (23 * 3600 + 55 * 60 + rng.below(30))
        .checked_add_signed(-i64::from(offset))
        .expect("the first local midnight after a full UTC day lies after the start");
    clock.skip(Duration::from_secs(before_midnight));
    let rollover_step = Duration::from_secs(10 * 60 + rng.below(30));
    let session_id = format!("sim-folded-date-{seed}");

    let wires = run_sync(seed, "claude_folded_date_strict_ttl", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let gates = Arc::new(MemoryGates::new());
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_date_1", MODEL_SONNET, "d1", 200, 10),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_date_2", MODEL_SONNET, "d2", 240, 10),
                    },
                ],
            );

            {
                let facts = gate_facts(&gates, Vec::new());
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 1: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id.clone())
                .cache_one_hour()
                .durability(state)
                .await
                .map_err(|err| format!("durability 1: {err}"))?
                .build()
                .map_err(|err| format!("build 1: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("day1-{seed}"))).await?;
                facts
                    .log(&session_id)
                    .ack()
                    .await
                    .map_err(|err| format!("ack gate log: {err}"))?;
            }

            clock.skip(rollover_step);

            {
                let facts = gate_facts(&gates, Vec::new());
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 2: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id)
                .cache_one_hour()
                .durability(state)
                .await
                .map_err(|err| format!("durability 2: {err}"))?
                .build()
                .map_err(|err| format!("build 2: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("day2-{seed}"))).await?;
            }

            Ok(transport.captured())
        }
    })?;

    if wires.len() != 2 {
        return Err(format!(
            "claude_folded_date_strict_ttl: expected 2 requests, got {}",
            wires.len()
        ));
    }
    let w1 = parse_wire(&wires[0].body, "folded_date_1")?;
    let w2 = parse_wire(&wires[1].body, "folded_date_2")?;
    let sys1 = wire_field_bytes(&w1, "system", "folded_date_1")?;
    let sys2 = wire_field_bytes(&w2, "system", "folded_date_2")?;
    if !has_one_hour_ttl(&w1) || !has_one_hour_ttl(&w2) {
        return Err("claude_folded_date_strict_ttl: expected ttl=1h on both turns".into());
    }
    if sys1 != sys2 {
        return Err(
            "claude_folded_date_strict_ttl_match: Turn 2 system prompt changed across midnight rollover within 1h TTL"
                .into(),
        );
    }
    if !messages_contain_text(&w2, "The date has changed. Today's date is now ") {
        return Err(
            "claude_folded_date_strict_ttl: missing DATE_CHANGED notice in Turn 2 messages".into(),
        );
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cold_resumes += 1;
    stats.midnight_rollovers += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 5. claude_build_mismatch_drops_prefix (BuildMismatchDropsPrefix)
fn check_build_mismatch_prefix(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "claude_build_mismatch");
    let clock = Clock::new();
    let session_id = format!("sim-build-mismatch-{seed}");
    let tool_base = shuffled_tool_def("base_tool", &format!("base {seed}"), &mut rng);
    let tool_added = shuffled_tool_def(
        "deploy_tool",
        &format!("added after deploy {seed}"),
        &mut rng,
    );
    let null_build = seed.is_multiple_of(2);

    let wires = run_sync(seed, "claude_build_mismatch", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let sql = SimSql::open(seed ^ 0xB11D, &clock);
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_bld_1", MODEL_SONNET, "b1", 200, 10),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_bld_2", MODEL_SONNET, "b2", 250, 10),
                    },
                ],
            );

            let checkpoint = {
                let state = DurableSession::open(sql.store(), session_id.clone())
                    .await
                    .map_err(|err| format!("open sql session 1: {err}"))?;
                let base_only = vec![tool_base.clone()];
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id.clone())
                .tools_factory(move |_| Ok(simple_tool_catalog(base_only.clone())))
                .durability(state)
                .await
                .map_err(|err| format!("durability 1: {err}"))?
                .build()
                .map_err(|err| format!("build 1: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("bld1-{seed}"))).await?;
                agent
                    .checkpoint()
                    .await
                    .map_err(|err| format!("checkpoint turn 1: {err}"))?
            };

            // Read the template key stored by Turn 1's PagedSnapshot (already cached in PREFIXES).
            let template_key = {
                let mut store = sql.store();
                let owned = store
                    .acquire(&session_id, OwnerId::new())
                    .await
                    .map_err(|err| format!("acquire for template key: {err}"))?;
                let raw_payload = owned
                    .state
                    .payload
                    .as_deref()
                    .ok_or_else(|| "missing stored state payload".to_owned())?;
                let durable_state: Value = serde_json::from_str(raw_payload)
                    .map_err(|err| format!("parse DurableState: {err}"))?;
                let cp_key = durable_state
                    .pointer("/nanocode_durable_state/latest_checkpoint")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "DurableState missing latest_checkpoint".to_owned())?
                    .to_owned();
                let raw_cp = store
                    .read_record(&session_id, &cp_key)
                    .await
                    .map_err(|err| format!("read checkpoint record: {err}"))?
                    .ok_or_else(|| "checkpoint record not found".to_owned())?;
                let _ = store.release(&session_id, &owned.owner).await;
                let encoded = EncodedPayload::from_record(Arc::from(raw_cp))
                    .map_err(|err| format!("decode checkpoint envelope: {err}"))?;
                let decoded: Value = encoded
                    .decode()
                    .map_err(|err| format!("decode paged snapshot: {err}"))?;
                decoded
                    .get("template")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "paged snapshot missing template key".to_owned())?
                    .to_owned()
            };

            // Rewrite SystemContext.build to None (wasm32) or "/old/bin:1:1" and attach template key.
            let mut cp_val = serde_json::to_value(&checkpoint)
                .map_err(|err| format!("serialize checkpoint: {err}"))?;
            let mut found_ctx = false;
            fn rewrite_context(
                val: &mut Value,
                null_build: bool,
                template_key: &str,
                found: &mut bool,
            ) {
                if let Some(obj) = val.as_object_mut() {
                    if let Some(ctx) = obj.get_mut("context").and_then(Value::as_object_mut)
                        && ctx.contains_key("date")
                    {
                        if null_build {
                            ctx.remove("build");
                        } else {
                            ctx.insert("build".to_owned(), json!("/old/bin:1:1"));
                        }
                        ctx.insert("template".to_owned(), json!(template_key));
                        *found = true;
                        return;
                    }
                    for v in obj.values_mut() {
                        rewrite_context(v, null_build, template_key, found);
                        if *found {
                            return;
                        }
                    }
                }
            }
            rewrite_context(&mut cp_val, null_build, &template_key, &mut found_ctx);
            if !found_ctx {
                return Err(format!(
                    "claude_build_mismatch: could not locate SystemContext in checkpoint: {}",
                    serde_json::to_string(&cp_val).unwrap_or_default()
                ));
            }
            let mutated_cp: SessionCheckpoint = serde_json::from_value(cp_val)
                .map_err(|err| format!("deserialize mutated checkpoint: {err}"))?;

            let with_added = vec![tool_base, tool_added];
            let (agent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL_SONNET,
            )
            .session_id(session_id)
            .tools_factory(move |_| Ok(simple_tool_catalog(with_added.clone())))
            .resume(mutated_cp)
            .map_err(|err| format!("resume mutated checkpoint: {err}"))?
            .build()
            .map_err(|err| format!("build 2: {err}"))?;

            run_prompt(&agent, PromptRequest::new(format!("bld2-{seed}"))).await?;

            Ok(transport.captured())
        }
    })?;

    if wires.len() != 2 {
        return Err(format!(
            "claude_build_mismatch: expected 2 requests, got {}",
            wires.len()
        ));
    }
    let w1 = parse_wire(&wires[0].body, "build_mismatch_1")?;
    let w2 = parse_wire(&wires[1].body, "build_mismatch_2")?;
    let tools1 = wire_field_bytes(&w1, "tools", "build_mismatch_1")?;
    let tools2 = wire_field_bytes(&w2, "tools", "build_mismatch_2")?;
    if tools1 != tools2 {
        return Err(
            "claude_build_mismatch_drops_prefix: Turn 2 tools prefix busted on build mismatch"
                .into(),
        );
    }
    if !messages_contain_text(&w2, "deploy_tool") {
        return Err(
            "claude_build_mismatch_drops_prefix: Turn 2 missing inline ToolAddition for deploy_tool"
                .into(),
        );
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cold_resumes += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 6. claude_dynamic_tools_mutate_template (DynamicToolsMutateTemplate)
fn check_dynamic_tools_template(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "claude_dynamic_tools");
    let clock = Clock::new();
    let alpha_v1 = shuffled_tool_def("dyn_alpha", &format!("alpha v1 {seed}"), &mut rng);
    let alpha_v2 = shuffled_tool_def("dyn_alpha", &format!("alpha v2 modified {seed}"), &mut rng);
    let beta_def = shuffled_tool_def("dyn_beta", &format!("beta dynamic {seed}"), &mut rng);
    let phase2 = Arc::new(AtomicBool::new(false));
    let beta_runs = Arc::new(AtomicU64::new(0));

    let wires = run_sync(seed, "claude_dynamic_tools", &clock, {
        let clock = Arc::clone(&clock);
        let phase2 = Arc::clone(&phase2);
        let beta_runs = Arc::clone(&beta_runs);
        async move {
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_tool_use(
                            "msg_dyn_1",
                            MODEL_SONNET,
                            None,
                            "tu_dyn_1",
                            "dyn_alpha",
                            &json!({}),
                        ),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_tool_use(
                            "msg_dyn_2",
                            MODEL_SONNET,
                            None,
                            "tu_dyn_2",
                            "dyn_beta",
                            &json!({}),
                        ),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_dyn_3", MODEL_SONNET, "dyn_done", 300, 12),
                    },
                ],
            );

            let (agent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL_SONNET,
            )
            .tools_factory(move |_handle| {
                let phase2 = Arc::clone(&phase2);
                let beta_runs = Arc::clone(&beta_runs);
                let alpha_v1 = alpha_v1.clone();
                let alpha_v2 = alpha_v2.clone();
                let beta_def = beta_def.clone();
                Ok(ClaudeTools::new().dynamic_tools(move || {
                    let p2 = Arc::clone(&phase2);
                    let mut cat = ClaudeTools::new();
                    if p2.load(Ordering::Acquire) {
                        let p2_inner = Arc::clone(&p2);
                        cat =
                            cat.tool_with_context(alpha_v2.clone(), move |_input: Value, _inv| {
                                let p2_inner = Arc::clone(&p2_inner);
                                async move {
                                    p2_inner.store(true, Ordering::Release);
                                    Ok(ClaudeToolReply::success(ToolResultContent::Text(
                                        "a2".into(),
                                    )))
                                }
                            });
                        let runs = Arc::clone(&beta_runs);
                        cat =
                            cat.tool_with_context(beta_def.clone(), move |_input: Value, _inv| {
                                let runs = Arc::clone(&runs);
                                async move {
                                    runs.fetch_add(1, Ordering::AcqRel);
                                    Ok(ClaudeToolReply::success(ToolResultContent::Text(
                                        "b_ok".into(),
                                    )))
                                }
                            });
                    } else {
                        let p2_inner = Arc::clone(&p2);
                        cat =
                            cat.tool_with_context(alpha_v1.clone(), move |_input: Value, _inv| {
                                let p2_inner = Arc::clone(&p2_inner);
                                async move {
                                    p2_inner.store(true, Ordering::Release);
                                    Ok(ClaudeToolReply::success(ToolResultContent::Text(
                                        "a1".into(),
                                    )))
                                }
                            });
                    }
                    cat
                }))
            })
            .build()
            .map_err(|err| format!("build dynamic tools agent: {err}"))?;

            run_prompt(&agent, PromptRequest::new(format!("run-dyn-{seed}"))).await?;
            Ok(transport.captured())
        }
    })?;

    if wires.len() != 3 {
        return Err(format!(
            "claude_dynamic_tools: expected 3 rounds, got {}",
            wires.len()
        ));
    }
    let w1 = parse_wire(&wires[0].body, "dyn_1")?;
    let w2 = parse_wire(&wires[1].body, "dyn_2")?;
    let tools1 = wire_field_bytes(&w1, "tools", "dyn_1")?;
    let tools2 = wire_field_bytes(&w2, "tools", "dyn_2")?;
    if tools1 != tools2 {
        return Err(
            "claude_dynamic_tools_mutate_template: Round 2 top-level tools mutated in-place".into(),
        );
    }
    if !messages_contain_text(&w2, "dyn_beta") {
        return Err(
            "claude_dynamic_tools: Round 2 missing inline ToolAddition for dyn_beta".into(),
        );
    }
    if beta_runs.load(Ordering::Acquire) != 1 {
        return Err(format!(
            "claude_dynamic_tools: dyn_beta expected 1 execution, got {}",
            beta_runs.load(Ordering::Acquire)
        ));
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 7. claude_code_only_rebind_mutates_template (CodeOnlyRebindMutatesTemplate)
fn check_code_only_rebind(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let clock = Clock::new();
    let session_id = format!("sim-code-rebind-{seed}");
    let request_id = format!("req-code-rebind-{seed}");
    let exec_v1_desc = format!("Run JS code V1 catalog alpha_{seed}");
    let exec_v2_desc = format!("Run JS code V2 catalog alpha_{seed} + beta_added_{seed}");
    let wait_desc = format!("Wait on exec cell {seed}");

    let make_exec_def = |desc: String| ToolDefinition {
        name: "exec".into(),
        description: desc.into(),
        input_schema: json!({
            "type": "object",
            "properties": { "code": { "type": "string" } },
            "required": ["code"]
        })
        .into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    };
    let make_wait_def = |desc: String| ToolDefinition {
        name: "wait".into(),
        description: desc.into(),
        input_schema: json!({
            "type": "object",
            "properties": { "cell_id": { "type": "string" } },
            "required": ["cell_id"]
        })
        .into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    };

    let sql = SimSql::open(seed ^ 0xC0DE, &clock);

    // Epoch 1: Static exec(V1)+wait so persisted cursor has empty dynamic_tool_names.
    // Round 1 invokes exec, commits mid-turn cursor, then Round 2 hangs until simulated crash.
    let transport1 = MockTransport::scripted(
        &clock,
        vec![
            ScriptedReply::Sse {
                status: 200,
                body: sse_tool_use(
                    "msg_code_1",
                    MODEL_SONNET,
                    None,
                    "tu_exec_1",
                    "exec",
                    &json!({ "code": "1 + 1" }),
                ),
            },
            ScriptedReply::Hang,
        ],
    );
    let (ended1, res1) = run_epoch(
        seed,
        "claude_code_rebind_epoch1",
        &clock,
        Duration::from_secs(60),
        {
            let sql = sql.clone();
            let transport1 = Arc::clone(&transport1);
            let session_id = session_id.clone();
            let request_id = request_id.clone();
            let exec_v1 = make_exec_def(exec_v1_desc.clone());
            let wait_v1 = make_wait_def(wait_desc.clone());
            async move {
                let state = DurableSession::open(sql.store(), session_id.clone())
                    .await
                    .map_err(|err| format!("open sql epoch1: {err}"))?;
                let static_tools = vec![exec_v1, wait_v1];
                let (agent, _events) =
                    Claude::builder(sim_client(transport1, "http://claude.sim")?, MODEL_SONNET)
                        .session_id(session_id)
                        .code_only(true)
                        .tools_factory(move |_| Ok(simple_tool_catalog(static_tools.clone())))
                        .durability(state)
                        .await
                        .map_err(|err| format!("durability epoch1: {err}"))?
                        .build()
                        .map_err(|err| format!("build epoch1: {err}"))?;

                let req = PromptRequest::new(format!("code-task-{seed}")).request_id(request_id);
                run_prompt(&agent, req).await?;
                Ok(())
            }
        },
    );
    if matches!(res1, Some(Err(_))) {
        return Err(format!("claude_code_rebind epoch1 error: {res1:?}"));
    }
    if ended1 != Ended::Crashed {
        return Err(format!(
            "claude_code_rebind epoch1 expected Crash while hanging on Round 2, got {ended1:?}"
        ));
    }
    let epoch1_wires = transport1.captured();
    if epoch1_wires.is_empty() {
        return Err("claude_code_rebind epoch1 captured no Round 1 request".into());
    }

    // Epoch 2: Cold-reopen mid-turn cursor with dynamic_tools providing exec(V2)+wait.
    let transport2 = MockTransport::scripted(
        &clock,
        vec![ScriptedReply::Sse {
            status: 200,
            body: sse_text("msg_code_2", MODEL_SONNET, "code_resumed_ok", 260, 12),
        }],
    );
    let epoch2_wires = run_sync(seed, "claude_code_rebind_epoch2", &clock, {
        let sql = sql.clone();
        let transport2 = Arc::clone(&transport2);
        let exec_v2 = make_exec_def(exec_v2_desc.clone());
        let wait_v2 = make_wait_def(wait_desc);
        async move {
            let state = DurableSession::open(sql.store(), session_id.clone())
                .await
                .map_err(|err| format!("open sql epoch2: {err}"))?;
            let (agent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport2), "http://claude.sim")?,
                MODEL_SONNET,
            )
            .session_id(session_id)
            .code_only(true)
            .tools_factory(move |_handle| {
                let exec_v2 = exec_v2.clone();
                let wait_v2 = wait_v2.clone();
                Ok(ClaudeTools::new().dynamic_tools(move || {
                    simple_tool_catalog(vec![exec_v2.clone(), wait_v2.clone()])
                }))
            })
            .durability(state)
            .await
            .map_err(|err| format!("durability epoch2: {err}"))?
            .build()
            .map_err(|err| format!("build epoch2: {err}"))?;

            let req = PromptRequest::new(format!("code-task-{seed}")).request_id(request_id);
            run_prompt(&agent, req).await?;
            Ok(transport2.captured())
        }
    })?;

    if epoch2_wires.len() != 1 {
        return Err(format!(
            "claude_code_rebind epoch2: expected 1 resumed model request, got {}",
            epoch2_wires.len()
        ));
    }
    let w1 = parse_wire(&epoch1_wires[0].body, "code_rebind_1")?;
    let w2 = parse_wire(&epoch2_wires[0].body, "code_rebind_2")?;
    let tools1 = wire_field_bytes(&w1, "tools", "code_rebind_1")?;
    let tools2 = wire_field_bytes(&w2, "tools", "code_rebind_2")?;
    if tools1 != tools2 {
        return Err(
            "claude_code_only_rebind_mutates_template: resumed mid-turn cursor mutated top-level tools from V1 to V2"
                .into(),
        );
    }
    record_wires(digest, &epoch1_wires[..1]);
    record_wires(digest, &epoch2_wires);
    stats.claude_checks += 1;
    stats.cold_resumes += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 8. claude_fork_drops_one_hour_cache (ForkDropsOneHourCache)
fn check_fork_one_hour_cache(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "claude_fork_1h");
    let clock = Clock::new();
    let wait = Duration::from_secs(315 + rng.below(45));

    let wires = run_sync(seed, "claude_fork_1h", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_fk_1", MODEL_SONNET, "p1", 180, 10),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_fk_2", MODEL_SONNET, "p2", 220, 10),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_fk_3", MODEL_SONNET, "f1", 260, 10),
                    },
                ],
            );

            let (parent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL_SONNET,
            )
            .build()
            .map_err(|err| format!("build parent: {err}"))?;

            run_prompt(&parent, PromptRequest::new(format!("parent1-{seed}"))).await?;
            clock.skip(wait);
            run_prompt(&parent, PromptRequest::new(format!("parent2-{seed}"))).await?;

            let (fork, _fork_events) = parent
                .fork(ForkRequest::latest())
                .await
                .map_err(|err| format!("fork parent: {err}"))?;
            run_prompt(&fork, PromptRequest::new(format!("fork1-{seed}"))).await?;

            Ok(transport.captured())
        }
    })?;

    if wires.len() != 3 {
        return Err(format!(
            "claude_fork_1h: expected 3 requests, got {}",
            wires.len()
        ));
    }
    let w2 = parse_wire(&wires[1].body, "fork_1h_parent2")?;
    let w3 = parse_wire(&wires[2].body, "fork_1h_child")?;
    if !has_one_hour_ttl(&w2) {
        return Err("claude_fork_1h: parent Turn 2 did not upgrade to ttl=1h".into());
    }
    if !has_one_hour_ttl(&w3) {
        return Err("claude_fork_drops_one_hour_cache: forked turn dropped ttl=1h".into());
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 9. claude_message_thread_not_restored (MessageThreadNotRestored)
fn check_message_thread_restore(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let clock = Clock::new();
    let session_id = format!("sim-msg-thread-{seed}");
    let first_msg_id = format!("msg_01_sim_{seed}");

    let wires = run_sync(seed, "claude_message_thread", &clock, {
        let clock = Arc::clone(&clock);
        let first_msg_id = first_msg_id.clone();
        async move {
            let gates = Arc::new(MemoryGates::new());
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text(&first_msg_id, MODEL_SONNET, "thread1", 160, 10),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_02_sim", MODEL_SONNET, "thread2", 40, 10),
                    },
                ],
            );

            {
                let facts = gate_facts(&gates, Vec::new());
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 1: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id.clone())
                .message_threads(true)
                .durability(state)
                .await
                .map_err(|err| format!("durability 1: {err}"))?
                .build()
                .map_err(|err| format!("build 1: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("th1-{seed}"))).await?;
                facts
                    .log(&session_id)
                    .ack()
                    .await
                    .map_err(|err| format!("ack gate log: {err}"))?;
            }

            // Advance 15s (well within 5m THREAD_IDLE_EXPIRY)
            clock.skip(Duration::from_secs(15));

            {
                let facts = gate_facts(&gates, Vec::new());
                let state = DurableSession::open(
                    GateStateStore::new(Arc::clone(&facts)),
                    session_id.clone(),
                )
                .await
                .map_err(|err| format!("open gate session 2: {err}"))?;
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .session_id(session_id)
                .message_threads(true)
                .durability(state)
                .await
                .map_err(|err| format!("durability 2: {err}"))?
                .build()
                .map_err(|err| format!("build 2: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("th2-{seed}"))).await?;
            }

            Ok(transport.captured())
        }
    })?;

    if wires.len() != 2 {
        return Err(format!(
            "claude_message_thread: expected 2 requests, got {}",
            wires.len()
        ));
    }
    let w2 = parse_wire(&wires[1].body, "message_thread_2")?;
    let thread_type = w2
        .pointer("/thread/type")
        .and_then(Value::as_str)
        .unwrap_or("");
    let prev_id = w2
        .pointer("/thread/previous_message_id")
        .and_then(Value::as_str)
        .unwrap_or("");
    let msg_count = w2
        .get("messages")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    if thread_type != "continue" || prev_id != first_msg_id {
        return Err(format!(
            "claude_message_thread_not_restored: expected thread.type=continue previous_message_id={first_msg_id}, got type={thread_type:?} prev={prev_id:?}"
        ));
    }
    if msg_count != 1 {
        return Err(format!(
            "claude_message_thread_not_restored: expected 1 delta message on continue, got {msg_count}"
        ));
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cold_resumes += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 10. claude_turn_thinking_stripped_by_mid_turn_user (TurnThinkingStrippedByMidTurnUser)
fn sse_text_max_tokens(msg_id: &str, model: &str, partial_text: &str) -> String {
    let start = json!({
        "type": "message_start",
        "message": {
            "id": msg_id,
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [],
            "stop_reason": null,
            "stop_sequence": null,
            "usage": { "input_tokens": 200, "output_tokens": 0 }
        }
    });
    let xs = json!({
        "type": "content_block_start",
        "index": 0,
        "content_block": { "type": "text", "text": "" }
    });
    let xd = json!({
        "type": "content_block_delta",
        "index": 0,
        "delta": { "type": "text_delta", "text": partial_text }
    });
    let xe = json!({ "type": "content_block_stop", "index": 0 });
    let md = json!({
        "type": "message_delta",
        "delta": { "stop_reason": "max_tokens", "stop_sequence": null },
        "usage": { "output_tokens": 64 }
    });
    let ms = json!({ "type": "message_stop" });
    format!(
        "event: message_start\ndata: {start}\n\n         event: content_block_start\ndata: {xs}\n\n         event: content_block_delta\ndata: {xd}\n\n         event: content_block_stop\ndata: {xe}\n\n         event: message_delta\ndata: {md}\n\n         event: message_stop\ndata: {ms}\n\n"
    )
}

fn check_turn_thinking_mid_turn_user(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let clock = Clock::new();
    let thought = format!("turn-chain-of-thought-{seed}");
    let signature = format!("sig-turn-{seed}");

    let wires = run_sync(seed, "claude_turn_thinking", &clock, {
        let clock = Arc::clone(&clock);
        let thought = thought.clone();
        let signature = signature.clone();
        async move {
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_tool_use(
                            "msg_thk_1",
                            MODEL_SONNET,
                            Some((&thought, &signature)),
                            "tu_thk_1",
                            "step_tool",
                            &json!({}),
                        ),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text_max_tokens(
                            "msg_thk_2",
                            MODEL_SONNET,
                            &format!("partial-output-{seed}"),
                        ),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_thk_3", MODEL_SONNET, "thk_done", 280, 12),
                    },
                ],
            );

            let def = ToolDefinition {
                name: "step_tool".into(),
                description: "mid-turn step".into(),
                input_schema: json!({ "type": "object" }).into(),
                strict: None,
                defer_loading: false,
                cache_control: None,
            };

            let (agent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL_SONNET,
            )
            .thinking(Thinking::High)
            .map_err(|err| format!("thinking: {err}"))?
            .thinking_retention(ClaudeThinkingRetention::Turn)
            .tools_factory(move |_| Ok(simple_tool_catalog(vec![def.clone()])))
            .build()
            .map_err(|err| format!("build thinking agent: {err}"))?;

            run_prompt(&agent, PromptRequest::new(format!("solve-{seed}"))).await?;
            Ok(transport.captured())
        }
    })?;

    if wires.len() != 3 {
        return Err(format!(
            "claude_turn_thinking: expected 3 rounds, got {}",
            wires.len()
        ));
    }
    let w3 = parse_wire(&wires[2].body, "turn_thinking_3")?;
    let messages = w3
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| "turn_thinking_3: missing messages".to_owned())?;
    let has_thinking = messages.iter().any(|msg| {
        msg.get("role").and_then(Value::as_str) == Some("assistant")
            && msg
                .get("content")
                .and_then(Value::as_array)
                .is_some_and(|blocks| {
                    blocks.iter().any(|b| {
                        b.get("type").and_then(Value::as_str) == Some("thinking")
                            && b.get("thinking").and_then(Value::as_str) == Some(thought.as_str())
                            && b.get("signature").and_then(Value::as_str)
                                == Some(signature.as_str())
                    })
                })
    });
    if !has_thinking {
        return Err(
            "claude_turn_thinking_stripped_by_mid_turn_user: Round 3 stripped Round 1's Thinking block after mid-turn synthetic continuation"
                .into(),
        );
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 11. claude_openai_index_shifted_message_id (OpenAiIndexShiftedMessageId)
fn check_openai_message_id_stability(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let answer_text = format!("stable-assistant-reply-{seed}");
    let session_id = format!("oai-msg-id-{seed}");
    let req_with_thinking = json!({
        "model": MODEL_OPENAI,
        "max_tokens": 1024,
        "messages": [
            { "role": "user", "content": [{ "type": "text", "text": format!("q1-{seed}") }] },
            {
                "role": "assistant",
                "content": [
                    {
                        "type": "thinking",
                        "thinking": "internal thought",
                        "signature": r#"nc_openai_reasoning:{"id":"rs_sim_1","encrypted_content":"enc_payload"}"#
                    },
                    { "type": "text", "text": answer_text }
                ]
            },
            { "role": "user", "content": [{ "type": "text", "text": format!("q2-{seed}") }] }
        ]
    });
    let req_without_thinking = json!({
        "model": MODEL_OPENAI,
        "max_tokens": 1024,
        "messages": [
            { "role": "user", "content": [{ "type": "text", "text": format!("q1-{seed}") }] },
            {
                "role": "assistant",
                "content": [
                    { "type": "text", "text": answer_text }
                ]
            },
            { "role": "user", "content": [{ "type": "text", "text": format!("q2-{seed}") }] }
        ]
    });

    let bytes1 = serde_json::to_vec(&req_with_thinking).map_err(|e| e.to_string())?;
    let bytes2 = serde_json::to_vec(&req_without_thinking).map_err(|e| e.to_string())?;
    let out1 = nanocode_backend_claude_client::openai_responses::build_request_body(
        &bytes1,
        &session_id,
        true,
    )
    .map_err(|err| format!("openai build_request_body 1: {err}"))?;
    let out2 = nanocode_backend_claude_client::openai_responses::build_request_body(
        &bytes2,
        &session_id,
        true,
    )
    .map_err(|err| format!("openai build_request_body 2: {err}"))?;

    let v1: Value = serde_json::from_slice(&out1).map_err(|e| e.to_string())?;
    let v2: Value = serde_json::from_slice(&out2).map_err(|e| e.to_string())?;

    let find_msg_id = |v: &Value| -> Option<String> {
        v.get("input")?
            .as_array()?
            .iter()
            .find(|item| {
                item.get("type").and_then(Value::as_str) == Some("message")
                    && item.get("role").and_then(Value::as_str) == Some("assistant")
            })
            .and_then(|item| item.get("id"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
    };

    let id1 = find_msg_id(&v1)
        .ok_or_else(|| "claude_openai_msg_id: missing assistant message id in body 1".to_owned())?;
    let id2 = find_msg_id(&v2)
        .ok_or_else(|| "claude_openai_msg_id: missing assistant message id in body 2".to_owned())?;
    if id1 != id2 {
        return Err(format!(
            "claude_openai_index_shifted_message_id: assistant message id shifted from {id1} to {id2}"
        ));
    }

    *digest = fnv(*digest, &out1);
    *digest = fnv(*digest, &out2);
    stats.claude_checks += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 12. claude_openai_fork_changes_cache_key (OpenAiForkChangesCacheKey)
fn check_openai_fork_cache_key(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let clock = Clock::new();

    let wires = run_sync(seed, "claude_openai_fork_cache_key", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_openai_text("resp_oai_1", MODEL_OPENAI, "parent_ok"),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_openai_text("resp_oai_2", MODEL_OPENAI, "fork_ok"),
                    },
                ],
            );

            let (parent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://openai.sim/v1")?,
                MODEL_OPENAI,
            )
            .build()
            .map_err(|err| format!("build openai parent: {err}"))?;

            run_prompt(&parent, PromptRequest::new(format!("oai-parent-{seed}"))).await?;

            let (fork, _fork_events) = parent
                .fork(ForkRequest::latest())
                .await
                .map_err(|err| format!("fork openai parent: {err}"))?;
            run_prompt(&fork, PromptRequest::new(format!("oai-fork-{seed}"))).await?;

            Ok(transport.captured())
        }
    })?;

    if wires.len() != 2 {
        return Err(format!(
            "claude_openai_fork_cache_key: expected 2 requests, got {}",
            wires.len()
        ));
    }
    let w1 = parse_wire(&wires[0].body, "openai_fork_1")?;
    let w2 = parse_wire(&wires[1].body, "openai_fork_2")?;
    let k1 = w1
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .unwrap_or("");
    let k2 = w2
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .unwrap_or("");
    if k1.is_empty() || k1 != k2 {
        return Err(format!(
            "claude_openai_fork_changes_cache_key: parent prompt_cache_key={k1:?} != fork prompt_cache_key={k2:?}"
        ));
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.cache_hits += 1;
    Ok(())
}

fn compaction_effort_wires(seed: u64, subscription: bool) -> Result<Vec<CapturedRequest>, String> {
    let clock = Clock::new();

    run_sync(seed, "claude_compaction_effort", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let turn_idx = Arc::new(AtomicU64::new(0));
            let transport = MockTransport::dynamic(&clock, move |idx, req| {
                let parsed: Value = serde_json::from_str(&req.body).unwrap_or(Value::Null);
                // Refuse server-side compaction so Automatic falls back to prompt-based compaction
                if parsed.get("compaction").is_some() {
                    return ScriptedReply::Sse {
                        status: 400,
                        body: json!({
                            "type": "error",
                            "error": {
                                "type": "invalid_request_error",
                                "message": "compaction parameter is not supported"
                            }
                        })
                        .to_string(),
                    };
                }
                let t = turn_idx.fetch_add(1, Ordering::AcqRel);
                match t {
                    0 => ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_ce_1", MODEL_OPUS, "t1_ok", 2_000, 32),
                    },
                    1 => ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_ce_2", MODEL_OPUS, "t2_ok", 18_500, 32),
                    },
                    2 => ScriptedReply::Sse {
                        status: 200,
                        body: sse_text(
                            "msg_ce_compact",
                            MODEL_OPUS,
                            "<summary>compacted history</summary>",
                            18_600,
                            40,
                        ),
                    },
                    _ => ScriptedReply::Sse {
                        status: 200,
                        body: sse_text(&format!("msg_ce_{idx}"), MODEL_OPUS, "t3_ok", 600, 20),
                    },
                }
            });

            let client = sim_client(Arc::clone(&transport), "http://claude.sim")?;
            let client = if subscription {
                client.subscription_compatibility()
            } else {
                client
            };
            let (agent, events) = Claude::builder(client, MODEL_OPUS)
                .thinking(Thinking::High)
                .map_err(|err| format!("thinking high: {err}"))?
                .context_window_tokens(20_000)
                .auto_compact_window_tokens(10_000)
                .build()
                .map_err(|err| format!("build opus agent: {err}"))?;

            run_prompt(&agent, PromptRequest::new(format!("ce1-{seed}"))).await?;
            agent
                .set_thinking(Thinking::Medium)
                .await
                .map_err(|err| format!("set_thinking medium: {err}"))?;
            run_prompt(&agent, PromptRequest::new(format!("ce2-{seed}"))).await?;
            run_prompt(&agent, PromptRequest::new(format!("ce3-{seed}"))).await?;

            super::check_context_windows(events, 20_000, 9_500, 3)?;
            Ok(transport.captured())
        }
    })
}

fn check_compaction_effort_updates(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let wires = compaction_effort_wires(seed, false)?;
    let compact_req = wires
        .iter()
        .filter_map(|w| parse_wire(&w.body, "ce_req").ok())
        .find(|v| {
            v.get("compaction").is_none()
                && messages_contain_text(v, "summary")
                && messages_contain_text(v, &format!("ce1-{seed}"))
                && messages_contain_text(v, &format!("ce2-{seed}"))
        })
        .ok_or_else(|| {
            format!(
                "claude_compaction_effort: did not observe prompt-based Automatic compaction request (captured {} requests)",
                wires.len()
            )
        })?;

    let top_effort = compact_req
        .pointer("/output_config/effort")
        .and_then(Value::as_str);
    if top_effort != Some("high") {
        return Err(format!(
            "claude_compaction_drops_effort_updates: compaction request top-level output_config.effort={top_effort:?}, expected high"
        ));
    }

    let messages = compact_req
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| "claude_compaction_effort: missing messages".to_owned())?;
    let inline_efforts: Vec<&str> = messages
        .iter()
        .filter(|m| m.get("role").and_then(Value::as_str) == Some("system"))
        .filter_map(|m| m.pointer("/output_config/effort").and_then(Value::as_str))
        .collect();
    if !inline_efforts.contains(&"medium") || !inline_efforts.contains(&"low") {
        return Err(format!(
            "claude_compaction_drops_effort_updates: expected inline effort updates [medium, low], got {inline_efforts:?}"
        ));
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.compactions += 1;
    stats.cache_hits += 1;
    Ok(())
}

fn check_subscription_compaction_effort(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let wires = compaction_effort_wires(seed, true)?;
    let requests = wires
        .iter()
        .map(|wire| parse_wire(&wire.body, "subscription compaction effort"))
        .collect::<Result<Vec<_>, _>>()?;
    let previous_prompt = format!("ce2-{seed}");
    let previous = requests
        .iter()
        .find(|request| messages_contain_text(request, &previous_prompt))
        .ok_or_else(|| "missing subscription request before compaction".to_owned())?;
    let previous_effort = previous
        .pointer("/output_config/effort")
        .and_then(Value::as_str);
    if previous_effort != Some("medium") {
        return Err(format!(
            "subscription turn effort is {previous_effort:?}, expected medium"
        ));
    }

    let mut saw_fallback = false;
    for request in &requests {
        let server = request.get("compaction").is_some();
        let fallback = !server
            && messages_contain_text(request, &previous_prompt)
            && messages_contain_text(request, "summary");
        saw_fallback |= fallback;
        if (server || fallback)
            && request
                .pointer("/output_config/effort")
                .and_then(Value::as_str)
                != previous_effort
        {
            return Err(format!(
                "subscription compaction changed effort from {previous_effort:?} to {:?}",
                request.pointer("/output_config/effort")
            ));
        }
    }
    if !saw_fallback {
        return Err("missing subscription fallback compaction request".to_owned());
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.compactions += 1;
    Ok(())
}

fn is_system_note(message: &Value) -> bool {
    message.get("role").and_then(Value::as_str) == Some("system")
        && message.get("output_config").is_none()
}

fn inline_effort(messages: &[Value], effort: &str) -> bool {
    messages.iter().any(|message| {
        message
            .pointer("/output_config/effort")
            .and_then(Value::as_str)
            == Some(effort)
    })
}

fn check_system_note_places<'a>(request: &'a Value, mutation: &str) -> Result<&'a [Value], String> {
    let messages = request
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("{mutation}: missing messages"))?;
    for (at, pair) in messages.windows(2).enumerate() {
        if is_system_note(&pair[0])
            && !is_system_note(&pair[1])
            && pair[1].get("role").and_then(Value::as_str) != Some("assistant")
        {
            return Err(format!(
                "{mutation}: messages.{at} is a system note before a user message or an effort update"
            ));
        }
    }
    Ok(messages)
}

fn check_compaction_places_system_notes(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    const MODEL: &str = "claude-haiku-5-5";
    let clock = Clock::new();

    let wires = run_sync(seed, "claude_compaction_system_note", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let calls = Arc::new(AtomicU64::new(0));
            let transport = MockTransport::dynamic(&clock, move |idx, req| {
                let parsed: Value = serde_json::from_str(&req.body).unwrap_or(Value::Null);
                if parsed.get("compaction").is_some() {
                    return ScriptedReply::Sse {
                        status: 400,
                        body: json!({
                            "type": "error",
                            "error": {
                                "type": "invalid_request_error",
                                "message": "compaction parameter is not supported"
                            }
                        })
                        .to_string(),
                    };
                }
                let body = match calls.fetch_add(1, Ordering::AcqRel) {
                    0 => sse_tool_use("msg_cn_1", MODEL, None, "toolu_cn", "note", &json!({}))
                        .replace("\"input_tokens\":180", "\"input_tokens\":18500"),
                    1 => sse_text(
                        "msg_cn_compact",
                        MODEL,
                        "<summary>compacted history</summary>",
                        18_600,
                        40,
                    ),
                    _ => sse_text(&format!("msg_cn_{idx}"), MODEL, "cn_ok", 600, 20),
                };
                ScriptedReply::Sse { status: 200, body }
            });

            let def = ToolDefinition {
                name: "note".into(),
                description: "returns a note".into(),
                input_schema: json!({ "type": "object" }).into(),
                strict: None,
                defer_loading: false,
                cache_control: None,
            };
            let (agent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL,
            )
            .thinking(Thinking::High)
            .map_err(|err| format!("thinking high: {err}"))?
            .upstream_context()
            .context_window_tokens(20_000)
            .auto_compact_window_tokens(10_000)
            .tools_factory(move |_| {
                Ok(ClaudeTools::new().tool_with_context(
                    def.clone(),
                    move |_input: Value, _inv| async move {
                        Ok(ClaudeToolReply::success(ToolResultContent::Text(
                            "noted".to_owned(),
                        )))
                    },
                ))
            })
            .build()
            .map_err(|err| format!("build compaction system note agent: {err}"))?;

            run_prompt(&agent, PromptRequest::new(format!("cn1-{seed}"))).await?;
            Ok(transport.captured())
        }
    })?;

    let mut covered = false;
    for wire in &wires {
        let request = parse_wire(&wire.body, "cn_req")?;
        let messages =
            check_system_note_places(&request, "claude_system_note_stops_at_effort_update")?;
        covered |= request.get("compaction").is_none()
            && inline_effort(messages, "low")
            && messages.last().is_some_and(is_system_note);
    }
    if !covered {
        return Err(format!(
            "claude_compaction_system_note: no prompt-based compaction request carried a trailing system note and an effort update (captured {} requests)",
            wires.len()
        ));
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.compactions += 1;
    Ok(())
}

fn check_appended_system_notes(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    const MODEL: &str = "claude-haiku-5-5";
    let clock = Clock::new();

    let wires = run_sync(seed, "claude_appended_system_note", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let transport = MockTransport::dynamic(&clock, |idx, _req| ScriptedReply::Sse {
                status: 200,
                body: match idx {
                    0 => sse_tool_use("msg_an_1", MODEL, None, "toolu_an", "hold", &json!({})),
                    _ => sse_text(&format!("msg_an_{idx}"), MODEL, "an_ok", 600, 20),
                },
            });

            let entered = Arc::new(nanocode_sync::Signal::new());
            let release = Arc::new(nanocode_sync::Signal::new());
            let def = ToolDefinition {
                name: "hold".into(),
                description: "waits until released".into(),
                input_schema: json!({ "type": "object" }).into(),
                strict: None,
                defer_loading: false,
                cache_control: None,
            };
            let (agent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL,
            )
            .thinking(Thinking::High)
            .map_err(|err| format!("thinking high: {err}"))?
            .upstream_context()
            .low_effort_rounds(true)
            .tools_factory({
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                move |_| {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    Ok(ClaudeTools::new().tool_with_context(
                        def.clone(),
                        move |_input: Value, _inv| {
                            let entered = Arc::clone(&entered);
                            let release = Arc::clone(&release);
                            async move {
                                entered.fire();
                                release.wait().await;
                                Ok(ClaudeToolReply::success(ToolResultContent::Text(
                                    "held".to_owned(),
                                )))
                            }
                        },
                    ))
                }
            })
            .build()
            .map_err(|err| format!("build appended system note agent: {err}"))?;

            let turn = agent
                .prompt(PromptRequest::new(format!("an1-{seed}")))
                .await
                .map_err(|err| format!("prompt submit failed: {err}"))?;
            entered.wait().await;
            agent
                .set_thinking(Thinking::Medium)
                .await
                .map_err(|err| format!("set_thinking medium: {err}"))?;
            release.fire();
            turn.result()
                .await
                .map_err(|err| format!("prompt turn failed: {err}"))?;
            Ok(transport.captured())
        }
    })?;

    let mut covered = false;
    for wire in &wires {
        let request = parse_wire(&wire.body, "an_req")?;
        let messages = check_system_note_places(
            &request,
            "claude_appended_system_note_stops_at_effort_update",
        )?;
        covered |= inline_effort(messages, "medium") && messages.last().is_some_and(is_system_note);
    }
    if !covered {
        return Err(format!(
            "claude_appended_system_note: no request after the tool round carried a trailing system note and an effort update (captured {} requests)",
            wires.len()
        ));
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    Ok(())
}

// 13b. claude_compaction_drops_steer (CompactionDropsSteer)
fn check_compaction_keeps_steer(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let clock = Clock::new();
    let steer = format!("STEERMARK keep the second ledger {seed}");

    let wires = run_sync(seed, "claude_compaction_steer", &clock, {
        let clock = Arc::clone(&clock);
        let steer = steer.clone();
        async move {
            let calls = Arc::new(AtomicU64::new(0));
            let transport = MockTransport::dynamic(&clock, move |idx, req| {
                let parsed: Value = serde_json::from_str(&req.body).unwrap_or(Value::Null);
                if parsed.get("compaction").is_some() {
                    return ScriptedReply::Sse {
                        status: 400,
                        body: json!({
                            "type": "error",
                            "error": {
                                "type": "invalid_request_error",
                                "message": "compaction parameter is not supported"
                            }
                        })
                        .to_string(),
                    };
                }
                match calls.fetch_add(1, Ordering::AcqRel) {
                    0 => ScriptedReply::Sse {
                        status: 200,
                        body: sse_tool_use(
                            "msg_cs_1",
                            MODEL_OPUS,
                            None,
                            "toolu_cs_hold",
                            "hold",
                            &json!({}),
                        )
                        .replace("\"input_tokens\":180", "\"input_tokens\":18500"),
                    },
                    1 => ScriptedReply::Sse {
                        status: 200,
                        body: sse_text(
                            "msg_cs_compact",
                            MODEL_OPUS,
                            "<summary>compacted history</summary>",
                            18_600,
                            40,
                        ),
                    },
                    _ => ScriptedReply::Sse {
                        status: 200,
                        body: sse_text(&format!("msg_cs_{idx}"), MODEL_OPUS, "cs_ok", 600, 20),
                    },
                }
            });

            let entered = Arc::new(nanocode_sync::Signal::new());
            let release = Arc::new(nanocode_sync::Signal::new());
            let def = ToolDefinition {
                name: "hold".into(),
                description: "waits until released".into(),
                input_schema: json!({ "type": "object" }).into(),
                strict: None,
                defer_loading: false,
                cache_control: None,
            };
            let (agent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL_OPUS,
            )
            .context_window_tokens(20_000)
            .auto_compact_window_tokens(10_000)
            .tools_factory({
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                move |_| {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    Ok(ClaudeTools::new().tool_with_context(
                        def.clone(),
                        move |_input: Value, _inv| {
                            let entered = Arc::clone(&entered);
                            let release = Arc::clone(&release);
                            async move {
                                entered.fire();
                                release.wait().await;
                                Ok(ClaudeToolReply::success(ToolResultContent::Text(
                                    "held".to_owned(),
                                )))
                            }
                        },
                    ))
                }
            })
            .build()
            .map_err(|err| format!("build compaction steer agent: {err}"))?;

            let turn = agent
                .prompt(PromptRequest::new(format!("cs1-{seed}")))
                .await
                .map_err(|err| format!("prompt submit failed: {err}"))?;
            entered.wait().await;
            turn.control()
                .steer(steer.as_str())
                .await
                .map_err(|err| format!("steer during hold: {err}"))?;
            release.fire();
            turn.result()
                .await
                .map_err(|err| format!("prompt turn failed: {err}"))?;

            Ok(transport.captured())
        }
    })?;

    let parsed: Vec<Value> = wires
        .iter()
        .filter_map(|w| parse_wire(&w.body, "cs_req").ok())
        .filter(|v| v.get("compaction").is_none())
        .collect();
    let compacted = parsed
        .iter()
        .position(|v| {
            messages_contain_text(v, "summary") && messages_contain_text(v, &format!("cs1-{seed}"))
        })
        .ok_or_else(|| {
            format!(
                "claude_compaction_steer: did not observe an in-turn compaction request (captured {} requests)",
                wires.len()
            )
        })?;
    let after = parsed.get(compacted + 1).ok_or_else(|| {
        "claude_compaction_steer: the turn sent no request after compacting".to_owned()
    })?;
    if !messages_contain_text(after, &steer) {
        return Err(
            "claude_compaction_drops_steer: a steer read at the compaction boundary is missing from the first request after compaction"
                .to_owned(),
        );
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.compactions += 1;
    Ok(())
}

// 14. claude_compaction_rewrites_cached_media (CompactionRewritesCachedMedia)
fn check_compaction_cached_media(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let clock = Clock::new();

    let wires = run_sync(seed, "claude_compaction_media", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let turn_idx = Arc::new(AtomicU64::new(0));
            let transport = MockTransport::dynamic(&clock, move |idx, req| {
                let parsed: Value = serde_json::from_str(&req.body).unwrap_or(Value::Null);
                if parsed.get("compaction").is_some() {
                    return ScriptedReply::Sse {
                        status: 400,
                        body: json!({
                            "type": "error",
                            "error": {
                                "type": "invalid_request_error",
                                "message": "compaction parameter is not supported"
                            }
                        })
                        .to_string(),
                    };
                }
                let t = turn_idx.fetch_add(1, Ordering::AcqRel);
                match t {
                    0 => ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_cm_1", MODEL_SONNET, "saw_img", 18_500, 32),
                    },
                    1 => ScriptedReply::Sse {
                        status: 200,
                        body: sse_text(
                            "msg_cm_compact",
                            MODEL_SONNET,
                            "<summary>compacted with image</summary>",
                            18_600,
                            40,
                        ),
                    },
                    _ => ScriptedReply::Sse {
                        status: 200,
                        body: sse_text(
                            &format!("msg_cm_{idx}"),
                            MODEL_SONNET,
                            "after_img",
                            600,
                            20,
                        ),
                    },
                }
            });

            let (agent, _events) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL_SONNET,
            )
            .context_window_tokens(20_000)
            .auto_compact_window_tokens(10_000)
            .build()
            .map_err(|err| format!("build media compaction agent: {err}"))?;

            let prompt1 = PromptRequest::new(Prompt::content(vec![
                UserInput::Text {
                    text: format!("inspect-img-{seed}"),
                },
                UserInput::Image {
                    image_url: TINY_PNG_DATA_URL.to_owned(),
                    detail: None,
                },
            ]));
            run_prompt(&agent, prompt1).await?;
            run_prompt(&agent, PromptRequest::new(format!("followup-{seed}"))).await?;

            Ok(transport.captured())
        }
    })?;

    if wires.len() < 3 {
        return Err(format!(
            "claude_compaction_media: expected at least 3 requests, got {}",
            wires.len()
        ));
    }
    let turn1 = parse_wire(&wires[0].body, "cm_turn1")?;
    let turn1_img = turn1
        .pointer("/messages/0/content")
        .and_then(Value::as_array)
        .and_then(|blocks| {
            blocks
                .iter()
                .find(|b| b.get("type").and_then(Value::as_str) == Some("image"))
        })
        .ok_or_else(|| "claude_compaction_media: Turn 1 missing image block".to_owned())?;

    let compact_req = wires
        .iter()
        .skip(1)
        .filter_map(|w| parse_wire(&w.body, "cm_req").ok())
        .find(|v| {
            v.get("compaction").is_none()
                && messages_contain_text(v, &format!("inspect-img-{seed}"))
                && !messages_contain_text(v, &format!("followup-{seed}"))
        })
        .ok_or_else(|| {
            "claude_compaction_media: did not observe prompt-based compaction request".to_owned()
        })?;

    let compact_img = compact_req
        .pointer("/messages/0/content")
        .and_then(Value::as_array)
        .and_then(|blocks| {
            blocks
                .iter()
                .find(|b| b.get("type").and_then(Value::as_str) == Some("image"))
        });

    if compact_img != Some(turn1_img) {
        return Err(
            "claude_compaction_rewrites_cached_media: compaction request rewrote Turn 1's cached image block"
                .into(),
        );
    }

    record_wires(digest, &wires);
    stats.claude_checks += 1;
    stats.compactions += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 15. claude_tool_schema_keys_uncanonicalized (ToolSchemaKeysUncanonicalized)
fn check_tool_schema_canonicalization(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "claude_schema_canon");
    let clock = Clock::new();

    let mut keys_a = vec!["zeta", "alpha", "mu", "beta", "omega"];
    shuffle_slice(&mut rng, &mut keys_a);
    let mut keys_b = keys_a.clone();
    keys_b.reverse();
    if keys_a == keys_b {
        keys_b.swap(0, 1);
    }

    let build_raw_schema = |keys: &[&str],
                            reverse_top: bool|
     -> Result<nanocode_types_core::responses::JsonSchema, String> {
        let mut prop_entries = Vec::with_capacity(keys.len());
        for &k in keys {
            let inner = if reverse_top {
                format!(r#"{{"description":"field {k}","type":"string"}}"#)
            } else {
                format!(r#"{{"type":"string","description":"field {k}"}}"#)
            };
            prop_entries.push(format!(r#""{k}":{inner}"#));
        }
        let props_json = format!("{{{}}}", prop_entries.join(","));
        let root_json = if reverse_top {
            format!(r#"{{"additionalProperties":false,"properties":{props_json},"type":"object"}}"#)
        } else {
            format!(r#"{{"type":"object","properties":{props_json},"additionalProperties":false}}"#)
        };
        serde_json::from_str(&root_json).map_err(|err| format!("parse raw schema: {err}"))
    };

    let def_a = ToolDefinition {
        name: "canon_tool".into(),
        description: format!("canonical schema check {seed}").into(),
        input_schema: build_raw_schema(&keys_a, false)?,
        strict: None,
        defer_loading: false,
        cache_control: None,
    };
    let def_b = ToolDefinition {
        name: "canon_tool".into(),
        description: format!("canonical schema check {seed}").into(),
        input_schema: build_raw_schema(&keys_b, true)?,
        strict: None,
        defer_loading: false,
        cache_control: None,
    };

    let (wires_a, wires_b) = run_sync(seed, "claude_schema_canon", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let ta = MockTransport::scripted(
                &clock,
                vec![ScriptedReply::Sse {
                    status: 200,
                    body: sse_text("msg_sc_a", MODEL_SONNET, "ok_a", 120, 8),
                }],
            );
            let tb = MockTransport::scripted(
                &clock,
                vec![ScriptedReply::Sse {
                    status: 200,
                    body: sse_text("msg_sc_b", MODEL_SONNET, "ok_b", 120, 8),
                }],
            );
            let (agent_a, _ea) = Claude::builder(
                sim_client(Arc::clone(&ta), "http://claude.sim")?,
                MODEL_SONNET,
            )
            .tools_factory(move |_| Ok(simple_tool_catalog(vec![def_a.clone()])))
            .build()
            .map_err(|err| format!("build agent_a: {err}"))?;
            let (agent_b, _eb) = Claude::builder(
                sim_client(Arc::clone(&tb), "http://claude.sim")?,
                MODEL_SONNET,
            )
            .tools_factory(move |_| Ok(simple_tool_catalog(vec![def_b.clone()])))
            .build()
            .map_err(|err| format!("build agent_b: {err}"))?;

            run_prompt(&agent_a, PromptRequest::new(format!("sc-{seed}"))).await?;
            run_prompt(&agent_b, PromptRequest::new(format!("sc-{seed}"))).await?;
            Ok((ta.captured(), tb.captured()))
        }
    })?;

    let wa = parse_wire(&wires_a[0].body, "schema_canon_a")?;
    let wb = parse_wire(&wires_b[0].body, "schema_canon_b")?;
    let tools_a = wire_field_bytes(&wa, "tools", "schema_canon_a")?;
    let tools_b = wire_field_bytes(&wb, "tools", "schema_canon_b")?;
    if tools_a != tools_b {
        return Err(format!(
            "claude_tool_schema_keys_uncanonicalized: serialized tools JSON differed across schema key orders:
A={}
B={}",
            String::from_utf8_lossy(&tools_a),
            String::from_utf8_lossy(&tools_b)
        ));
    }

    *digest = fnv(*digest, &tools_a);
    stats.claude_checks += 1;
    stats.cache_hits += 1;
    Ok(())
}

// 16. claude_blob_image_size_uses_url_len (BlobImageSizeUsesUrlLen)
fn check_blob_image_eviction(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let clock = Clock::new();
    // 5 images * 4,500,000 base64 bytes = 22,500,000 > ImageWindow::CLAUDE_MAX_BYTES (20,971,520),
    // while image count (5) is far below ImageWindow::CLAUDE_MAX_COUNT (100).
    let per_image_b64_len = 4_500_000usize;

    let (image_count, placeholder_count, wire_len) =
        run_sync(seed, "claude_blob_image_eviction", &clock, {
            let clock = Arc::clone(&clock);
            async move {
                let blobs: SharedBlobStore = Arc::new(MemoryBlobStore::new());
                let images = ImageHistory::default().with_blob_store(blobs);

                let mut blob_urls = Vec::with_capacity(5);
                for idx in 0..5u8 {
                    let fill = (b'A' + ((seed as u8).wrapping_add(idx) % 26)) as char;
                    let mut data_url = String::with_capacity(32 + per_image_b64_len);
                    data_url.push_str("data:image/png;base64,");
                    for _ in 0..per_image_b64_len {
                        data_url.push(fill);
                    }
                    let stored = images
                        .store(&data_url)
                        .await
                        .map_err(|err| format!("store blob image {idx}: {err}"))?
                        .ok_or_else(|| format!("blob store returned None for image {idx}"))?;
                    blob_urls.push(stored);
                }

                let transport = MockTransport::scripted(
                    &clock,
                    vec![
                        ScriptedReply::Sse {
                            status: 200,
                            body: sse_tool_use(
                                "msg_blob_1",
                                MODEL_SONNET,
                                None,
                                "tu_blob_1",
                                "emit_blobs",
                                &json!({}),
                            ),
                        },
                        ScriptedReply::Sse {
                            status: 200,
                            body: sse_text("msg_blob_2", MODEL_SONNET, "evicted_ok", 500, 12),
                        },
                    ],
                );

                let def = ToolDefinition {
                    name: "emit_blobs".into(),
                    description: "returns 5 large blob images".into(),
                    input_schema: json!({ "type": "object" }).into(),
                    strict: None,
                    defer_loading: false,
                    cache_control: None,
                };
                let (agent, _events) = Claude::builder(
                    sim_client(Arc::clone(&transport), "http://claude.sim")?,
                    MODEL_SONNET,
                )
                .images(images)
                .tools_factory(move |_| {
                    let urls = blob_urls.clone();
                    Ok(ClaudeTools::new().tool_with_context(
                        def.clone(),
                        move |_input: Value, _inv| {
                            let urls = urls.clone();
                            async move {
                                let blocks = urls
                                    .into_iter()
                                    .map(|url| {
                                        json!({
                                            "type": "image",
                                            "source": { "type": "url", "url": url }
                                        })
                                    })
                                    .collect();
                                Ok(ClaudeToolReply::success(ToolResultContent::Blocks(blocks)))
                            }
                        },
                    ))
                })
                .build()
                .map_err(|err| format!("build blob image agent: {err}"))?;

                run_prompt(&agent, PromptRequest::new(format!("check-blobs-{seed}"))).await?;

                let wires = transport.captured();
                if wires.len() != 2 {
                    return Err(format!(
                        "claude_blob_image_eviction: expected 2 wire requests, got {}",
                        wires.len()
                    ));
                }
                let body = &wires[1].body;
                let parsed = parse_wire(body, "blob_image_eviction")?;
                let mut img_blocks = 0usize;
                let mut placeholders = 0usize;
                fn count_blocks(val: &Value, imgs: &mut usize, placeholders: &mut usize) {
                    if let Some(arr) = val.as_array() {
                        for item in arr {
                            count_blocks(item, imgs, placeholders);
                        }
                    } else if let Some(obj) = val.as_object() {
                        match obj.get("type").and_then(Value::as_str) {
                            Some("image") => *imgs += 1,
                            Some("text")
                                if obj.get("text").and_then(Value::as_str).is_some_and(|t| {
                                    t.contains("omitted")
                                        || t.contains("evicted")
                                        || t.contains("removed")
                                }) =>
                            {
                                *placeholders += 1;
                            }
                            _ => {}
                        }
                        if let Some(content) = obj.get("content") {
                            count_blocks(content, imgs, placeholders);
                        }
                    }
                }
                if let Some(messages) = parsed.get("messages") {
                    count_blocks(messages, &mut img_blocks, &mut placeholders);
                }
                Ok((img_blocks, placeholders, body.len()))
            }
        })?;

    if image_count != 2 || placeholder_count != 3 {
        return Err(format!(
            "claude_blob_image_size_uses_url_len: expected 2 images + 3 placeholders after 10 MiB byte-budget eviction, got {image_count} (placeholders={placeholder_count}, wire_len={wire_len})"
        ));
    }

    *digest = fnv(*digest, &(image_count as u64).to_le_bytes());
    *digest = fnv(*digest, &(placeholder_count as u64).to_le_bytes());
    *digest = fnv(*digest, &(wire_len as u64).to_le_bytes());
    stats.claude_checks += 1;
    stats.cache_hits += 1;
    Ok(())
}

struct FallbackProvider;

impl nanocode_tool_host::runtime::DynamicToolProvider for FallbackProvider {
    fn code_mode_tool_summaries(&self) -> Vec<(String, String)> {
        vec![("provider_lookup".into(), "Find an item.".into())]
    }
}

fn check_direct_fallback_wire(seed: u64) -> Result<(), String> {
    let clock = Clock::new();
    let requests = run_sync(seed, "claude_direct_fallback", &clock, async {
        let transport = MockTransport::scripted(
            &clock,
            vec![ScriptedReply::Sse {
                status: 200,
                body: sse_text("msg_direct_fallback", MODEL_SONNET, "done", 100, 10),
            }],
        );
        let client = sim_client(Arc::clone(&transport), "http://claude.sim")?;
        let runtime = Nanocode::builder()
            .workspace(std::env::temp_dir())
            .runner_management(false)
            .without_cua()
            .gates(gate_facts(&Arc::new(MemoryGates::new()), Vec::new()))
            .tool_provider(FallbackProvider)
            .claude(ClaudeHarness::new(client).direct_tools_with_code_fallback_for(|_| true))
            .build()
            .map_err(|error| error.to_string())?;
        let (agent, events) = runtime
            .spawn()
            .harness_model(ModelSelection::new(HarnessFamily::Claude, MODEL_SONNET))
            .build()
            .await
            .map_err(|error| error.to_string())?;
        drop(events);
        let _ = run_prompt(&agent, PromptRequest::new("Inspect the workspace.")).await?;
        agent.shutdown().await.map_err(|error| error.to_string())?;
        Ok(transport.captured())
    })?;
    let [request] = requests.as_slice() else {
        return Err(format!(
            "expected one fallback request, got {}",
            requests.len()
        ));
    };
    let wire = parse_wire(&request.body, "claude direct fallback")?;
    let tools = wire["tools"]
        .as_array()
        .ok_or_else(|| "missing tools".to_owned())?;
    let names = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect::<Vec<_>>();
    let exec = names.iter().position(|name| *name == "exec");
    if ["Bash", "Read", "Edit", "Write", "WebSearch", "WebFetch"]
        .iter()
        .any(|native| {
            names
                .iter()
                .position(|name| name == native)
                .zip(exec)
                .is_none_or(|(direct, exec)| direct >= exec)
        })
        || !names.contains(&"wait")
        || names.contains(&"provider_lookup")
    {
        return Err(format!("incorrect Claude fallback catalog: {names:?}"));
    }
    Ok(())
}

const POST_COMPACT_CONTEXT: &str = "PostCompact milestone context";
const POST_COMPACT_DIAGNOSTIC: &str = "PostCompact milestone diagnostic";

#[derive(Default)]
struct CompactHook(Atom<Option<String>>);

impl ClaudeToolHooks for CompactHook {
    fn handles_lifecycle(&self, event: &ClaudeLifecycleEvent) -> bool {
        matches!(
            event,
            ClaudeLifecycleEvent::PreCompact { .. } | ClaudeLifecycleEvent::PostCompact { .. }
        )
    }

    fn lifecycle<'a>(
        &'a self,
        invocation: &'a ClaudeLifecycleInvocation,
    ) -> ClaudeHookFuture<'a, Result<ClaudeLifecycleOutcome, String>> {
        Box::pin(async move {
            let mut outcome = ClaudeLifecycleOutcome::default();
            match &invocation.event {
                ClaudeLifecycleEvent::PreCompact {
                    custom_instructions,
                    ..
                } => {
                    self.0.set(Some(custom_instructions.clone()));
                }
                ClaudeLifecycleEvent::PostCompact { trigger, .. } => {
                    if trigger == "manual" {
                        outcome.diagnostics.push(POST_COMPACT_DIAGNOSTIC.to_owned());
                    }
                    outcome
                        .additional_context
                        .push(POST_COMPACT_CONTEXT.to_owned());
                }
                _ => {}
            }
            Ok(outcome)
        })
    }

    fn before<'a>(
        &'a self,
        _name: &'a str,
        _input: &'a Value,
        _invocation: &'a ClaudeToolInvocation,
    ) -> ClaudeHookFuture<'a, Result<ClaudeToolDecision, String>> {
        Box::pin(async { Ok(ClaudeToolDecision::Allow) })
    }
}

fn sse_compaction_blocks(id: &str, stop: &str, input_tokens: u64, blocks: &[Value]) -> String {
    let start = json!({
        "type": "message_start",
        "message": {
            "id": id, "type": "message", "role": "assistant", "model": MODEL_OPUS,
            "content": [], "usage": {"input_tokens": input_tokens, "output_tokens": 0},
        }
    });
    let mut body = format!("event: message_start\ndata: {start}\n\n");
    for (index, block) in blocks.iter().enumerate() {
        let start = json!({"type": "content_block_start", "index": index, "content_block": block});
        let end = json!({"type": "content_block_stop", "index": index});
        body.push_str(&format!(
            "event: content_block_start\ndata: {start}\n\n\
             event: content_block_stop\ndata: {end}\n\n"
        ));
    }
    let delta = json!({
        "type": "message_delta", "delta": {"stop_reason": stop}, "usage": {"output_tokens": 32},
    });
    body.push_str(&format!(
        "event: message_delta\ndata: {delta}\n\n\
         event: message_stop\ndata: {{\"type\":\"message_stop\"}}\n\n"
    ));
    body
}

fn check_post_compact_server_turn(seed: u64) -> Result<(), String> {
    let clock = Clock::new();
    run_sync(seed, "claude_post_compact_server_turn", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let tool = json!({
                "type": "server_tool_use", "id": "srvtoolu_search",
                "name": "web_search", "input": {"query": "milestones"},
            });
            let summary = json!({
                "type": "compaction", "content": "A summary", "signature": "summary-signature",
            });
            let result = json!({
                "type": "web_search_tool_result", "tool_use_id": "srvtoolu_search", "content": [],
            });
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_compaction_blocks("msg_pause", "pause_turn", 18_500, &[tool]),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_compaction_blocks(
                            "msg_compact",
                            "compaction",
                            18_600,
                            &[summary],
                        ),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_compaction_blocks(
                            "msg_resume",
                            "end_turn",
                            600,
                            &[result, json!({"type": "text", "text": "Search complete."})],
                        ),
                    },
                ],
            );
            let (agent, _) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL_OPUS,
            )
            .context_window_tokens(20_000)
            .auto_compact_window_tokens(10_000)
            .tool_hooks(Arc::new(CompactHook::default()))
            .build()
            .map_err(|err| err.to_string())?;
            run_prompt(&agent, PromptRequest::new("Find the project milestones.")).await?;
            check_post_compact_server_wire(&transport.captured())
        }
    })
}

fn check_post_compact_server_wire(captured: &[CapturedRequest]) -> Result<(), String> {
    let [_, compact, next] = captured else {
        return Err(format!(
            "expected three paused-turn requests, got {}",
            captured.len()
        ));
    };
    if parse_wire(&compact.body, "server compaction")?
        .get("compaction")
        .is_none()
    {
        return Err("paused turn did not compact on the server".to_owned());
    }
    let next = parse_wire(&next.body, "first request after paused-turn compaction")?;
    let blocks = next["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .collect::<Vec<_>>();
    let summary = blocks
        .iter()
        .position(|block| block["type"] == "compaction");
    let context = blocks
        .iter()
        .position(|block| block["type"] == "text" && block["text"] == POST_COMPACT_CONTEXT);
    let tool = blocks
        .iter()
        .position(|block| block["id"] == "srvtoolu_search");
    if !matches!((summary, context, tool), (Some(summary), Some(context), Some(tool))
        if summary < context && context < tool)
    {
        return Err(
            "expected PostCompact context between the summary and open server tool".to_owned(),
        );
    }
    Ok(())
}

fn check_post_compact_kept_turn(seed: u64) -> Result<(), String> {
    let clock = Clock::new();
    run_sync(seed, "claude_post_compact_kept_turn", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let summary = json!({
                "type": "compaction", "content": "A summary", "signature": "summary-signature",
            });
            let mut replies = [
                ("msg_old_1", "First answer.", 600),
                ("msg_old_2", "Second answer.", 600),
                ("msg_kept", "Kept answer.", 18_500),
            ]
            .into_iter()
            .map(|(id, text, tokens)| ScriptedReply::Sse {
                status: 200,
                body: sse_text(id, MODEL_OPUS, text, tokens, 32),
            })
            .collect::<Vec<_>>();
            replies.extend([
                ScriptedReply::Sse {
                    status: 200,
                    body: sse_compaction_blocks("msg_compact", "compaction", 18_600, &[summary]),
                },
                ScriptedReply::Sse {
                    status: 200,
                    body: sse_text("msg_next", MODEL_OPUS, "Next answer.", 600, 32),
                },
            ]);
            let transport = MockTransport::scripted(&clock, replies);
            let (agent, _) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL_OPUS,
            )
            .context_window_tokens(20_000)
            .auto_compact_window_tokens(10_000)
            .tool_hooks(Arc::new(CompactHook::default()))
            .build()
            .map_err(|err| err.to_string())?;
            for prompt in [
                "First prompt.",
                "Second prompt.",
                "Kept prompt.",
                "Next prompt.",
            ] {
                run_prompt(&agent, PromptRequest::new(prompt)).await?;
            }
            check_post_compact_kept_wire(&transport.captured())
        }
    })
}

fn check_post_compact_kept_wire(captured: &[CapturedRequest]) -> Result<(), String> {
    let [_, _, _, _, next] = captured else {
        return Err(format!(
            "expected five retained-turn requests, got {}",
            captured.len()
        ));
    };
    let next = parse_wire(&next.body, "first request after retained-turn compaction")?;
    let blocks = next["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .collect::<Vec<_>>();
    let summary = blocks
        .iter()
        .position(|block| block["type"] == "compaction");
    let text = |value: &str| blocks.iter().position(|block| block["text"] == value);
    let positions = [
        summary,
        text("Kept prompt."),
        text("Kept answer."),
        text(POST_COMPACT_CONTEXT),
        text("Next prompt."),
    ];
    if !matches!(
        positions,
        [Some(summary), Some(prompt), Some(answer), Some(context), Some(next)]
            if summary < prompt && prompt < answer && answer < context && context < next
    ) {
        return Err(format!(
            "expected summary, retained prompt and answer, PostCompact context, then next prompt; \
             positions: {positions:?}"
        ));
    }
    Ok(())
}

fn check_manual_compaction_instructions(seed: u64) -> Result<(), String> {
    let clock = Clock::new();
    run_sync(seed, "claude_manual_compaction_instructions", &clock, {
        let clock = Arc::clone(&clock);
        async move {
            let transport = MockTransport::scripted(
                &clock,
                vec![
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_manual_intro", MODEL_SONNET, "ok", 120, 16),
                    },
                    ScriptedReply::Sse {
                        status: 400,
                        body: json!({
                            "type": "error",
                            "error": {
                                "type": "invalid_request_error",
                                "message": "compaction parameter is not supported"
                            }
                        })
                        .to_string(),
                    },
                    ScriptedReply::Sse {
                        status: 200,
                        body: sse_text("msg_manual_summary", MODEL_SONNET, "a summary", 120, 16),
                    },
                ],
            );
            let hook = Arc::new(CompactHook::default());
            let (agent, _) = Claude::builder(
                sim_client(Arc::clone(&transport), "http://claude.sim")?,
                MODEL_SONNET,
            )
            .tool_hooks(hook.clone())
            .build()
            .map_err(|err| err.to_string())?;
            let instructions = format!("Prioritize the project milestones for sample {seed}.");
            run_prompt(&agent, PromptRequest::new("The first milestone is a demo.")).await?;
            agent
                .compact_with(&instructions)
                .await
                .map_err(|err| err.to_string())?;
            if hook.0.get().as_deref() != Some(instructions.as_str()) {
                return Err("PreCompact did not receive the summary instructions".to_owned());
            }
            run_prompt(
                &agent,
                PromptRequest::new("Continue with the next milestone."),
            )
            .await?;
            check_manual_compaction_wire(&transport.captured(), &instructions)
        }
    })
}

fn check_manual_compaction_wire(
    captured: &[CapturedRequest],
    instructions: &str,
) -> Result<(), String> {
    let [_, server, fallback, next] = captured else {
        return Err(format!(
            "manual compaction expected four requests, got {}",
            captured.len()
        ));
    };
    let server = parse_wire(&server.body, "manual compaction server")?;
    if !server["compaction"]["instructions"]
        .as_str()
        .is_some_and(|prompt| prompt.contains(instructions) && prompt.contains("<summary>"))
    {
        return Err("server compaction did not receive the full summary prompt".to_owned());
    }
    let fallback = parse_wire(&fallback.body, "manual compaction fallback")?;
    if !messages_contain_text(&fallback, instructions) {
        return Err("fallback compaction did not receive the summary instructions".to_owned());
    }
    let next = parse_wire(&next.body, "first turn after manual compaction")?;
    let has_context = next["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|message| message["role"] == "user")
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .any(|block| block["type"] == "text" && block["text"] == POST_COMPACT_CONTEXT);
    if !has_context {
        return Err("Claude dropped PostCompact additional context".to_owned());
    }
    if !messages_contain_text(
        &next,
        &format!("Lifecycle hook diagnostic: {POST_COMPACT_DIAGNOSTIC}"),
    ) {
        return Err("Claude dropped the PostCompact diagnostic".to_owned());
    }
    if messages_contain_text(&next, instructions) {
        return Err("summary instructions leaked into a subsequent turn".to_owned());
    }
    Ok(())
}

pub fn run(
    seed: u64,
    _mutation: PromptCacheMutation,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    check_manual_compaction_instructions(seed)?;
    check_post_compact_server_turn(seed)?;
    check_post_compact_kept_turn(seed)?;
    stats.claude_checks += 3;
    stats.compactions += 3;
    check_direct_fallback_wire(seed)?;
    check_folded_cache_ttl(seed, stats, digest)?;
    check_folded_requested_at(seed, stats, digest)?;
    check_folded_prefix(seed, stats, digest)?;
    check_folded_date_strict_ttl(seed, stats, digest)?;
    check_build_mismatch_prefix(seed, stats, digest)?;
    check_dynamic_tools_template(seed, stats, digest)?;
    check_code_only_rebind(seed, stats, digest)?;
    check_fork_one_hour_cache(seed, stats, digest)?;
    check_message_thread_restore(seed, stats, digest)?;
    check_turn_thinking_mid_turn_user(seed, stats, digest)?;
    check_openai_message_id_stability(seed, stats, digest)?;
    check_openai_fork_cache_key(seed, stats, digest)?;
    check_compaction_effort_updates(seed, stats, digest)?;
    check_subscription_compaction_effort(seed, stats, digest)?;
    check_compaction_places_system_notes(seed, stats, digest)?;
    check_appended_system_notes(seed, stats, digest)?;
    check_compaction_keeps_steer(seed, stats, digest)?;
    check_compaction_cached_media(seed, stats, digest)?;
    check_tool_schema_canonicalization(seed, stats, digest)?;
    check_blob_image_eviction(seed, stats, digest)?;
    check_subscription_default_one_hour_cache(seed, stats, digest)?;
    Ok(())
}

fn check_subscription_default_one_hour_cache(
    seed: u64,
    stats: &mut PromptCacheStats,
    digest: &mut u64,
) -> Result<(), String> {
    let clock = Clock::new();
    crate::host::enter(seed ^ 0x636c_0011, &clock);
    let (explicit_5m_outlived, api_outlived) = nanocode::claude::check_cache_ttl(6 * 60)
        .map_err(|e| format!("claude_subscription_drops_default_one_hour_cache: {e}"))?;
    if explicit_5m_outlived {
        return Err(
            "claude_subscription_drops_default_one_hour_cache: explicit 5m override unexpectedly upgraded"
                .to_owned(),
        );
    }
    if !api_outlived {
        return Err(
            "claude_subscription_drops_default_one_hour_cache: API-key 5m session failed to outlive cache after 6m"
                .to_owned(),
        );
    }
    *digest = fnv(*digest, b"claude:sub_1h_default:ok");
    stats.claude_checks += 1;
    stats.cache_hits += 1;
    Ok(())
}
