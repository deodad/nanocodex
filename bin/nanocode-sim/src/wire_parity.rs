mod custom_endpoint;

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    process::ExitCode,
    sync::Arc,
};

use nanocode::claude::{
    CacheControl, CacheTtl, ClaudeToolSpec, ContentBlock, FrozenWireProfile, Message,
    MessageLayout, MessagesRequest, Role, ToolDefinition as ClaudeToolDef, ToolResultContent,
    WireCache, messages_headers, sim as claude_sim,
};
use nanocode_backend_codex::{
    builtin_tools::{check_full_exec_description_for_sim, check_patch_parity_for_sim},
    client::{
        __private::{
            ManagedSessionState as ConversationState, compaction,
            decode_incomplete_end_turn_for_sim, final_message_for_sim, shared_request_prefix,
        },
        ContentItem, MessagePhase, MessageRole, Model, ModelConfig, ResponseItem, ResponsesError,
        ToolDefinition as CodexToolDef, auto_compact_token_limit,
        responses::{
            Continuation, RequestProfile, ResponsesInput, render_json_for_sim,
            render_local_compaction_json_for_sim,
        },
        transport::{
            anthropic, host::HostConnectRequest, socket_headers_for_sim, translate_for_sim,
        },
    },
    developer_context_for_sim, sim as codex_sim,
};
use nanocode_http::types::header::HeaderMap;
use serde_json::{Value, json};

use crate::{
    executor::Clock,
    host,
    rng::{FNV_OFFSET, Rng, fnv},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireParityMutation {
    None,
    MutatePrefixByte,
    ReorderTools,
    StealImageBreakpoint,
    StaleTtlOrdering,
    DropTopLevelTools,
    EmptyIncrementalNotice,
    OrphanToolOutput,
    DropThinkingSignature,
    DropEncryptedReasoning,
    CollidePrefixKey,
    CompactionForgetsState,
    DeclineSplicedReplay,
    SplicedSystemNoteStopsAtEffortUpdate,
    IgnoreExplicitFiveMinuteTtl,
    MissingGitStatusContext,
    MissingMidConvSystemBeta,
    DropToolSearchRendered,
    DropNotifyExtraItems,
    SolDefaultWindow272k,
    DropTransientTransportRetry,
    DropWsErrorStatusRetry,
    CommentaryEndsTurn,
    DropRemoteCompactionHeader,
    DropCrlfAndShellParity,
    HeadlessSummarizedThinking,
    DropSystemTailOnFloorRelease,
    RejectFloatBashTimeout,
    StaleEffortUpdatesBeta,
    FableParityDrift,
    TruncateCodeModeBelow25k,
    CodexMultiAgentModeMissing,
    UnboundedCompletionCoalesce,
    UnboundedRemoteDispatchRetry,
    RawBase64InToolResultEvent,
    DropColdMaxThinking,
    MissingCodeModeImageDoc,
    FoldedEffortDropped,
    HeadlessKeepaliveContinues,
    StringifyMultimodalFact,
    DirtyWireOnEveryImage,
    StripHeadlessImagePathDoc,
    ShortNestedBashTimeout,
    BlockSleepWithoutBgJobs,
    DropImagesOnFrameCut,
    SubagentInheritsFastMode,
    SubagentInheritsOneHourCache,
    SpliceBashDescription,
    DropSingleTurnCompactionTail,
    PrependRecoveryNotice,
    StripSystemBeforeToolsMarker,
    CodexToolsMutatedInPlace,
    CodexAnthropicWindowDrift,
    CodexAnthropicCompactionCacheBust,
    CodexWsNonLiteHeaderLeak,
    CustomEndpointPathDoubled,
    CustomEndpointVersionForced,
    CustomChatVendorFields,
    CustomClaudeBetaDropped,
    CustomEndpointReadsSavedKey,
}

impl WireParityMutation {
    const ALL: &[Self] = &[
        Self::MutatePrefixByte,
        Self::ReorderTools,
        Self::StealImageBreakpoint,
        Self::StaleTtlOrdering,
        Self::DropTopLevelTools,
        Self::EmptyIncrementalNotice,
        Self::OrphanToolOutput,
        Self::DropThinkingSignature,
        Self::DropEncryptedReasoning,
        Self::CollidePrefixKey,
        Self::CompactionForgetsState,
        Self::DeclineSplicedReplay,
        Self::SplicedSystemNoteStopsAtEffortUpdate,
        Self::IgnoreExplicitFiveMinuteTtl,
        Self::MissingGitStatusContext,
        Self::MissingMidConvSystemBeta,
        Self::DropToolSearchRendered,
        Self::DropNotifyExtraItems,
        Self::SolDefaultWindow272k,
        Self::DropTransientTransportRetry,
        Self::DropWsErrorStatusRetry,
        Self::CommentaryEndsTurn,
        Self::DropRemoteCompactionHeader,
        Self::DropCrlfAndShellParity,
        Self::HeadlessSummarizedThinking,
        Self::DropSystemTailOnFloorRelease,
        Self::RejectFloatBashTimeout,
        Self::StaleEffortUpdatesBeta,
        Self::FableParityDrift,
        Self::TruncateCodeModeBelow25k,
        Self::CodexMultiAgentModeMissing,
        Self::UnboundedCompletionCoalesce,
        Self::UnboundedRemoteDispatchRetry,
        Self::RawBase64InToolResultEvent,
        Self::DropColdMaxThinking,
        Self::MissingCodeModeImageDoc,
        Self::FoldedEffortDropped,
        Self::HeadlessKeepaliveContinues,
        Self::StringifyMultimodalFact,
        Self::DirtyWireOnEveryImage,
        Self::StripHeadlessImagePathDoc,
        Self::ShortNestedBashTimeout,
        Self::BlockSleepWithoutBgJobs,
        Self::DropImagesOnFrameCut,
        Self::SubagentInheritsFastMode,
        Self::SubagentInheritsOneHourCache,
        Self::SpliceBashDescription,
        Self::DropSingleTurnCompactionTail,
        Self::PrependRecoveryNotice,
        Self::StripSystemBeforeToolsMarker,
        Self::CodexToolsMutatedInPlace,
        Self::CodexAnthropicWindowDrift,
        Self::CodexAnthropicCompactionCacheBust,
        Self::CodexWsNonLiteHeaderLeak,
        Self::CustomEndpointPathDoubled,
        Self::CustomEndpointVersionForced,
        Self::CustomChatVendorFields,
        Self::CustomClaudeBetaDropped,
        Self::CustomEndpointReadsSavedKey,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "none" => Some(Self::None),
            "mutate_prefix_byte" => Some(Self::MutatePrefixByte),
            "reorder_tools" => Some(Self::ReorderTools),
            "steal_image_breakpoint" => Some(Self::StealImageBreakpoint),
            "stale_ttl_ordering" => Some(Self::StaleTtlOrdering),
            "drop_top_level_tools" => Some(Self::DropTopLevelTools),
            "empty_incremental_notice" => Some(Self::EmptyIncrementalNotice),
            "orphan_tool_output" => Some(Self::OrphanToolOutput),
            "drop_thinking_signature" => Some(Self::DropThinkingSignature),
            "drop_encrypted_reasoning" => Some(Self::DropEncryptedReasoning),
            "collide_prefix_key" => Some(Self::CollidePrefixKey),
            "compaction_forgets_state" => Some(Self::CompactionForgetsState),
            "decline_spliced_replay" => Some(Self::DeclineSplicedReplay),
            "spliced_system_note_stops_at_effort_update" => {
                Some(Self::SplicedSystemNoteStopsAtEffortUpdate)
            }
            "ignore_explicit_5m_ttl" => Some(Self::IgnoreExplicitFiveMinuteTtl),
            "missing_git_status_context" => Some(Self::MissingGitStatusContext),
            "missing_mid_conv_system_beta" => Some(Self::MissingMidConvSystemBeta),
            "drop_tool_search_rendered" => Some(Self::DropToolSearchRendered),
            "drop_notify_extra_items" => Some(Self::DropNotifyExtraItems),
            "sol_default_window_272k" => Some(Self::SolDefaultWindow272k),
            "drop_transient_transport_retry" => Some(Self::DropTransientTransportRetry),
            "drop_ws_error_status_retry" => Some(Self::DropWsErrorStatusRetry),
            "commentary_ends_turn" => Some(Self::CommentaryEndsTurn),
            "drop_remote_compaction_header" => Some(Self::DropRemoteCompactionHeader),
            "drop_crlf_and_shell_parity" => Some(Self::DropCrlfAndShellParity),
            "headless_summarized_thinking" => Some(Self::HeadlessSummarizedThinking),
            "drop_system_tail_on_floor_release" => Some(Self::DropSystemTailOnFloorRelease),
            "reject_float_bash_timeout" => Some(Self::RejectFloatBashTimeout),
            "stale_effort_updates_beta" => Some(Self::StaleEffortUpdatesBeta),
            "fable_parity_drift" => Some(Self::FableParityDrift),
            "truncate_code_mode_below_25k" => Some(Self::TruncateCodeModeBelow25k),
            "codex_multi_agent_mode_missing" => Some(Self::CodexMultiAgentModeMissing),
            "unbounded_completion_coalesce" => Some(Self::UnboundedCompletionCoalesce),
            "unbounded_remote_dispatch_retry" => Some(Self::UnboundedRemoteDispatchRetry),
            "raw_base64_in_tool_result_event" => Some(Self::RawBase64InToolResultEvent),
            "drop_cold_max_thinking" => Some(Self::DropColdMaxThinking),
            "missing_code_mode_image_doc" => Some(Self::MissingCodeModeImageDoc),
            "folded_effort_dropped" => Some(Self::FoldedEffortDropped),
            "headless_keepalive_continues" => Some(Self::HeadlessKeepaliveContinues),
            "stringify_multimodal_fact" => Some(Self::StringifyMultimodalFact),
            "dirty_wire_on_every_image" => Some(Self::DirtyWireOnEveryImage),
            "strip_headless_image_path_doc" => Some(Self::StripHeadlessImagePathDoc),
            "short_nested_bash_timeout" => Some(Self::ShortNestedBashTimeout),
            "block_sleep_without_bg_jobs" => Some(Self::BlockSleepWithoutBgJobs),
            "drop_images_on_frame_cut" => Some(Self::DropImagesOnFrameCut),
            "subagent_inherits_fast_mode" => Some(Self::SubagentInheritsFastMode),
            "subagent_inherits_one_hour_cache" => Some(Self::SubagentInheritsOneHourCache),
            "splice_bash_description" => Some(Self::SpliceBashDescription),
            "drop_single_turn_compaction_tail" => Some(Self::DropSingleTurnCompactionTail),
            "prepend_recovery_notice" => Some(Self::PrependRecoveryNotice),
            "strip_system_before_tools_marker" => Some(Self::StripSystemBeforeToolsMarker),
            "codex_tools_mutated_in_place" => Some(Self::CodexToolsMutatedInPlace),
            "codex_anthropic_window_drift" => Some(Self::CodexAnthropicWindowDrift),
            "codex_anthropic_compaction_cache_bust" => {
                Some(Self::CodexAnthropicCompactionCacheBust)
            }
            "codex_ws_non_lite_header_leak" => Some(Self::CodexWsNonLiteHeaderLeak),
            "custom_endpoint_path_doubled" => Some(Self::CustomEndpointPathDoubled),
            "custom_endpoint_version_forced" => Some(Self::CustomEndpointVersionForced),
            "custom_chat_vendor_fields" => Some(Self::CustomChatVendorFields),
            "custom_claude_beta_dropped" => Some(Self::CustomClaudeBetaDropped),
            "custom_endpoint_reads_saved_key" => Some(Self::CustomEndpointReadsSavedKey),
            _ => None,
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::MutatePrefixByte => "mutate_prefix_byte",
            Self::ReorderTools => "reorder_tools",
            Self::StealImageBreakpoint => "steal_image_breakpoint",
            Self::StaleTtlOrdering => "stale_ttl_ordering",
            Self::DropTopLevelTools => "drop_top_level_tools",
            Self::EmptyIncrementalNotice => "empty_incremental_notice",
            Self::OrphanToolOutput => "orphan_tool_output",
            Self::DropThinkingSignature => "drop_thinking_signature",
            Self::DropEncryptedReasoning => "drop_encrypted_reasoning",
            Self::CollidePrefixKey => "collide_prefix_key",
            Self::CompactionForgetsState => "compaction_forgets_state",
            Self::DeclineSplicedReplay => "decline_spliced_replay",
            Self::SplicedSystemNoteStopsAtEffortUpdate => {
                "spliced_system_note_stops_at_effort_update"
            }
            Self::IgnoreExplicitFiveMinuteTtl => "ignore_explicit_5m_ttl",
            Self::MissingGitStatusContext => "missing_git_status_context",
            Self::MissingMidConvSystemBeta => "missing_mid_conv_system_beta",
            Self::DropToolSearchRendered => "drop_tool_search_rendered",
            Self::DropNotifyExtraItems => "drop_notify_extra_items",
            Self::SolDefaultWindow272k => "sol_default_window_272k",
            Self::DropTransientTransportRetry => "drop_transient_transport_retry",
            Self::DropWsErrorStatusRetry => "drop_ws_error_status_retry",
            Self::CommentaryEndsTurn => "commentary_ends_turn",
            Self::DropRemoteCompactionHeader => "drop_remote_compaction_header",
            Self::DropCrlfAndShellParity => "drop_crlf_and_shell_parity",
            Self::HeadlessSummarizedThinking => "headless_summarized_thinking",
            Self::DropSystemTailOnFloorRelease => "drop_system_tail_on_floor_release",
            Self::RejectFloatBashTimeout => "reject_float_bash_timeout",
            Self::StaleEffortUpdatesBeta => "stale_effort_updates_beta",
            Self::FableParityDrift => "fable_parity_drift",
            Self::TruncateCodeModeBelow25k => "truncate_code_mode_below_25k",
            Self::CodexMultiAgentModeMissing => "codex_multi_agent_mode_missing",
            Self::UnboundedCompletionCoalesce => "unbounded_completion_coalesce",
            Self::UnboundedRemoteDispatchRetry => "unbounded_remote_dispatch_retry",
            Self::RawBase64InToolResultEvent => "raw_base64_in_tool_result_event",
            Self::DropColdMaxThinking => "drop_cold_max_thinking",
            Self::MissingCodeModeImageDoc => "missing_code_mode_image_doc",
            Self::FoldedEffortDropped => "folded_effort_dropped",
            Self::HeadlessKeepaliveContinues => "headless_keepalive_continues",
            Self::StringifyMultimodalFact => "stringify_multimodal_fact",
            Self::DirtyWireOnEveryImage => "dirty_wire_on_every_image",
            Self::StripHeadlessImagePathDoc => "strip_headless_image_path_doc",
            Self::ShortNestedBashTimeout => "short_nested_bash_timeout",
            Self::BlockSleepWithoutBgJobs => "block_sleep_without_bg_jobs",
            Self::DropImagesOnFrameCut => "drop_images_on_frame_cut",
            Self::SubagentInheritsFastMode => "subagent_inherits_fast_mode",
            Self::SubagentInheritsOneHourCache => "subagent_inherits_one_hour_cache",
            Self::SpliceBashDescription => "splice_bash_description",
            Self::DropSingleTurnCompactionTail => "drop_single_turn_compaction_tail",
            Self::PrependRecoveryNotice => "prepend_recovery_notice",
            Self::StripSystemBeforeToolsMarker => "strip_system_before_tools_marker",
            Self::CodexToolsMutatedInPlace => "codex_tools_mutated_in_place",
            Self::CodexAnthropicWindowDrift => "codex_anthropic_window_drift",
            Self::CodexAnthropicCompactionCacheBust => "codex_anthropic_compaction_cache_bust",
            Self::CodexWsNonLiteHeaderLeak => "codex_ws_non_lite_header_leak",
            Self::CustomEndpointPathDoubled => "custom_endpoint_path_doubled",
            Self::CustomEndpointVersionForced => "custom_endpoint_version_forced",
            Self::CustomChatVendorFields => "custom_chat_vendor_fields",
            Self::CustomClaudeBetaDropped => "custom_claude_beta_dropped",
            Self::CustomEndpointReadsSavedKey => "custom_endpoint_reads_saved_key",
        }
    }

    pub fn names() -> String {
        Self::ALL
            .iter()
            .map(|mutation| mutation.name())
            .collect::<Vec<_>>()
            .join("|")
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WireParityStats {
    pub seeds: u64,
    pub claude_turns: u64,
    pub codex_turns: u64,
    pub compactions: u64,
    pub evictions: u64,
    pub prefix_checks: u64,
}

impl WireParityStats {
    pub fn add(&mut self, other: &Self) {
        self.seeds += other.seeds;
        self.claude_turns += other.claude_turns;
        self.codex_turns += other.codex_turns;
        self.compactions += other.compactions;
        self.evictions += other.evictions;
        self.prefix_checks += other.prefix_checks;
    }
}

struct Outcome {
    digest: u64,
    wrong: Option<String>,
    stats: WireParityStats,
    shape: String,
}

fn claude_tools(count: usize) -> Vec<ClaudeToolSpec> {
    let base = ["Bash", "Read", "Edit", "Write", "Grep", "Glob", "Monitor"];
    (0..count)
        .map(|index| {
            let name = base[index % base.len()];
            ClaudeToolSpec::Client(ClaudeToolDef {
                name: if index < base.len() {
                    name.to_owned()
                } else {
                    format!("{name}_{index}")
                },
                description: format!("Deterministic tool {name} #{index}").into(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "command": {"type": "string"},
                        "timeout": {"type": "number"}
                    },
                    "required": ["command"]
                })
                .into(),
                defer_loading: false,
                strict: Some(false),
                cache_control: None,
            })
        })
        .collect()
}

fn codex_tools(count: usize) -> Vec<CodexToolDef> {
    let base = [
        "exec",
        "exec_command",
        "write_stdin",
        "apply_patch",
        "view_image",
    ];
    (0..count)
        .map(|index| {
            let name = base[index % base.len()];
            let tool_name = if index < base.len() {
                name.to_owned()
            } else {
                format!("{name}_{index}")
            };
            serde_json::from_value(json!({
                "type": "function",
                "name": tool_name,
                "description": format!("Run {name} with functions.exec support #{index}\n- notify(x)"),
                "strict": false,
                "parameters": {
                    "type": "object",
                    "properties": {
                        "cmd": {"type": "string"},
                        "justification": {"type": "string"},
                        "timeout_ms": {"type": "number"}
                    },
                    "required": ["cmd"],
                    "additionalProperties": false
                }
            }))
            .expect("codex tool def")
        })
        .collect()
}

fn common_prefix_ratio(a: &[u8], b: &[u8]) -> usize {
    if a.is_empty() {
        return 100;
    }
    let matched = a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count();
    matched.saturating_mul(100) / a.len()
}

fn response_item(value: Value) -> ResponseItem {
    serde_json::from_value(value).expect("valid response item json")
}

fn check_claude(
    seed: u64,
    rng: &mut Rng,
    mutation: WireParityMutation,
    stats: &mut WireParityStats,
    digest: &mut u64,
) -> Result<(), String> {
    let tool_count = 3 + (rng.draw() % 4) as usize;
    let turns = 3 + (rng.draw() % 5) as usize;
    let subscription = rng.draw() % 2 == 0;
    let session = format!("sim-claude-{seed}");
    let profile = FrozenWireProfile::for_sim(subscription, session.clone());
    let cache = WireCache::default();

    let mut request = MessagesRequest {
        model: "claude-opus-5-5".to_owned(),
        max_tokens: 4096,
        cache_control: Some(CacheControl {
            ttl: Some(CacheTtl::OneHour),
            ..CacheControl::ephemeral()
        }),
        output_config: None,
        speed: None,
        tool_choice: None,
        thinking: Some(json!({"type": "enabled", "budget_tokens": 2048})),
        context_management: None,
        compaction: None,
        diagnostics: None,
        system: Some(Arc::new(json!([
            {
                "type": "text",
                "text": format!("Stable static prompt for seed {seed}"),
                "cache_control": {"type": "ephemeral", "ttl": "5m"}
            },
            {
                "type": "text",
                "text": "Stable project rules"
            }
        ]))),
        messages: Vec::new(),
        container: None,
        tools: claude_tools(tool_count),
        effort_updates: false,
    };

    if mutation != WireParityMutation::StaleTtlOrdering {
        request.apply_cache_ttl();
    }
    request
        .cache_prefix_with(MessageLayout::default(), subscription)
        .map_err(|error| format!("claude cache_prefix_with failed: {error}"))?;
    request.validate_cache_control().map_err(|error| {
        format!("claude validate_cache_control failed after TTL upgrade: {error}")
    })?;

    let mut messages: Vec<Message> = Vec::new();
    let mut prev_prefix: Option<Vec<u8>> = None;
    let mut prev_tool_names: Option<Vec<String>> = None;
    let mut expected_signatures: BTreeSet<String> = BTreeSet::new();

    for turn in 0..turns {
        stats.claude_turns += 1;
        let call_id = format!("toolu_{seed}_{turn}");
        let sig = format!("sig_{seed}_{turn}");
        expected_signatures.insert(sig.clone());

        messages.push(Message::text(Role::User, format!("Turn {turn} prompt")));
        if turn == 0 || rng.draw() % 3 == 0 {
            let mut img_msg = Message::text(Role::User, "inspect image");
            img_msg.content.push(ContentBlock::Image {
                source: json!({"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}),
                extra: Default::default(),
            });
            let (kept, total) = claude_sim::evict_images_for_sim(vec![img_msg]);
            let kept = if mutation == WireParityMutation::StealImageBreakpoint {
                [None, Some(0)]
            } else {
                kept
            };
            if total <= 8 && kept.iter().any(Option::is_some) {
                return Err(format!(
                    "claude zero-eviction image returned non-empty breakpoint floor {kept:?}"
                ));
            }
        }

        let mut assistant_blocks = vec![
            ContentBlock::Thinking {
                thinking: format!("reasoning {turn}"),
                signature: if mutation == WireParityMutation::DropThinkingSignature && turn == 1 {
                    String::new()
                } else {
                    sig.clone()
                },
                extra: Default::default(),
            },
            ContentBlock::ToolUse {
                id: call_id.clone(),
                name: "Bash".to_owned(),
                input: json!({"command": "echo hi", "timeout": 1500.5}).into(),
                extra: Default::default(),
            },
        ];
        if rng.draw() % 2 == 0 {
            assistant_blocks.push(ContentBlock::RedactedThinking {
                data: format!("redacted_{seed}_{turn}"),
                extra: Default::default(),
            });
        }
        messages.push(Message {
            role: Role::Assistant,
            content: assistant_blocks,
            output_config: None,
        });

        let mut timeout_fields = serde_json::Map::new();
        timeout_fields.insert("timeout".to_owned(), json!(1500.5 + (turn as f64)));
        nanocode::claude::tools::parse_timeout_ms(&timeout_fields, 120_000)
            .map_err(|error| format!("claude Bash float timeout rejected: {error}"))?;

        let result_id = if mutation == WireParityMutation::OrphanToolOutput && turn == turns - 1 {
            format!("toolu_orphan_{seed}")
        } else {
            call_id.clone()
        };
        messages.push(Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: result_id,
                content: ToolResultContent::Text(format!("ok {turn}")),
                is_error: None,
                extra: Default::default(),
            }],
            output_config: None,
        });

        if mutation == WireParityMutation::ReorderTools && turn == 1 && request.tools.len() >= 2 {
            request.tools.swap(0, 1);
        }
        if mutation == WireParityMutation::MutatePrefixByte && turn == 1 {
            request.system = Some(Arc::new(json!([
                {
                    "type": "text",
                    "text": format!("MUTATED static prompt for seed {seed} turn {turn}"),
                    "cache_control": {"type": "ephemeral", "ttl": "1h"}
                }
            ])));
        }

        let wire = profile
            .view()
            .prepare_cached_wire(&request, &messages, true, Some(&cache))
            .map_err(|error| format!("claude prepare_cached_wire failed: {error}"))?;
        let _headers = messages_headers(HeaderMap::new(), &wire, None, &session, false)
            .map_err(|error| format!("claude messages_headers failed: {error}"))?;

        let body_value: Value = serde_json::from_str(wire.body())
            .map_err(|error| format!("claude wire body invalid json: {error}"))?;

        let cached_system = match body_value.get("system").and_then(Value::as_array) {
            Some(blocks) if subscription => {
                let billing = blocks
                    .first()
                    .and_then(|block| block.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !billing.starts_with("x-anthropic-billing-header:")
                    || billing.contains("cch=00000")
                {
                    return Err(format!(
                        "claude subscription billing header invalid: {billing:?}"
                    ));
                }
                Value::Array(blocks[1..].to_vec())
            }
            Some(blocks) => Value::Array(blocks.clone()),
            None => Value::Null,
        };
        let prefix_bytes = serde_json::to_vec(&(&cached_system, body_value.get("tools")))
            .map_err(|error| format!("prefix encode failed: {error}"))?;
        stats.prefix_checks += 1;
        if let Some(prev) = &prev_prefix {
            let ratio = common_prefix_ratio(prev, &prefix_bytes);
            if ratio < 95 || prev != &prefix_bytes {
                return Err(format!(
                    "claude prefix bytes mutated on turn {turn}: match={ratio}%"
                ));
            }
        }
        prev_prefix = Some(prefix_bytes);

        let names: Vec<String> = body_value
            .get("tools")
            .and_then(Value::as_array)
            .map(|tools| {
                tools
                    .iter()
                    .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        if let Some(prev) = &prev_tool_names
            && prev != &names
        {
            return Err(format!(
                "claude tool order drifted on turn {turn}: {prev:?} -> {names:?}"
            ));
        }
        prev_tool_names = Some(names);

        let wire_messages = body_value
            .get("messages")
            .and_then(Value::as_array)
            .ok_or_else(|| "claude body missing messages".to_owned())?;
        let mut seen_uses: BTreeSet<String> = BTreeSet::new();
        let mut seen_sigs: BTreeSet<String> = BTreeSet::new();
        for msg in wire_messages {
            let Some(blocks) = msg.get("content").and_then(Value::as_array) else {
                continue;
            };
            for block in blocks {
                match block.get("type").and_then(Value::as_str) {
                    Some("tool_use") => {
                        if let Some(id) = block.get("id").and_then(Value::as_str) {
                            seen_uses.insert(id.to_owned());
                        }
                    }
                    Some("tool_result") => {
                        let id = block
                            .get("tool_use_id")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        if !seen_uses.contains(id) {
                            return Err(format!("claude orphaned tool_result {id} on turn {turn}"));
                        }
                    }
                    Some("thinking") => {
                        let signature = block
                            .get("signature")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        if signature.is_empty() {
                            return Err(format!(
                                "claude empty/dropped thinking signature on turn {turn}"
                            ));
                        }
                        seen_sigs.insert(signature.to_owned());
                    }
                    _ => {}
                }
            }
        }
        for sig in &expected_signatures {
            if !seen_sigs.contains(sig) {
                return Err(format!(
                    "claude thinking signature {sig} dropped on turn {turn}"
                ));
            }
        }
        *digest = fnv(*digest, wire.body().as_bytes());
    }

    request.cache_control = Some(CacheControl::ephemeral());
    request.apply_cache_ttl();
    request
        .validate_cache_control()
        .map_err(|error| format!("claude TTL downgrade validation failed: {error}"))?;

    stats.compactions += 1;
    stats.evictions += 1;
    let (has_summary, suppressed, rounds) =
        if mutation == WireParityMutation::CompactionForgetsState {
            (false, false, 3)
        } else {
            claude_sim::check_compaction_fold_for_sim(seed)?
        };
    if !has_summary || !suppressed || rounds != 0 {
        return Err(format!(
            "claude fold post-compaction state invalid: has_summary={has_summary} suppressed={suppressed} rounds={rounds}"
        ));
    }
    Ok(())
}

fn check_codex(
    seed: u64,
    rng: &mut Rng,
    mutation: WireParityMutation,
    stats: &mut WireParityStats,
    digest: &mut u64,
) -> Result<(), String> {
    let tool_count = 3 + (rng.draw() % 3) as usize;
    let tools = codex_tools(tool_count);
    let sys_prompt = format!("Codex base prompt {seed}\nUse functions.exec when available.");

    let (key_plain, prefix_plain) =
        codex_sim::prefix_key_for_sim(Model::Sol62, tools.clone(), &sys_prompt, false, false)
            .map_err(|error| format!("codex prefix_key plain failed: {error}"))?;
    let appended_prompt = format!("{sys_prompt}\n<headless_task>run</headless_task>");
    let (mut key_headless, prefix_headless) =
        codex_sim::prefix_key_for_sim(Model::Sol62, tools.clone(), &appended_prompt, false, true)
            .map_err(|error| format!("codex prefix_key headless failed: {error}"))?;
    if mutation == WireParityMutation::CollidePrefixKey {
        key_headless = key_plain.clone();
    }
    let plain_bytes = serde_json::to_vec(&prefix_plain).expect("plain prefix bytes");
    let headless_bytes = serde_json::to_vec(&prefix_headless).expect("headless prefix bytes");
    if plain_bytes != headless_bytes && key_plain == key_headless {
        return Err(format!(
            "codex PromptCacheKey::Prefix collision across headless transform: key={key_plain}"
        ));
    }

    let custom_model: Model = "gpt-5.4".parse().expect("custom model");
    let custom_prefix = shared_request_prefix("custom-cache-key", tools, &sys_prompt)
        .map_err(|error| format!("codex shared_request_prefix failed: {error}"))?;
    let profile = RequestProfile::new(
        format!("sim-codex-{seed}"),
        "custom-cache-key",
        custom_prefix,
    );
    let config = ModelConfig::for_sim(custom_model);

    let mut conv = ConversationState::new(vec![ResponseItem::message(
        MessageRole::User,
        [ContentItem::InputText {
            text: format!("Task for seed {seed}").into_boxed_str(),
        }],
    )]);

    let turns = 3 + (rng.draw() % 4) as usize;
    let mut prev_tools_json: Option<Value> = None;
    let mut prev_prefix_bytes: Option<Vec<u8>> = None;

    for turn in 0..turns {
        stats.codex_turns += 1;
        let req_hist = conv.generation_request();
        let canonical = ResponsesInput::history(profile.prefix(), req_hist.full(), None);
        let cont = req_hist.previous_response_id().map(|id| Continuation {
            previous_response_id: id,
            sent: profile.prefix().len() + req_hist.incremental_start(),
        });
        let mut wire = render_json_for_sim(&config, custom_model, canonical, cont, &profile)
            .map_err(|error| format!("codex render_json_for_sim failed: {error}"))?;

        if mutation == WireParityMutation::DropTopLevelTools && turn >= 1 {
            if let Some(obj) = wire.as_object_mut() {
                obj.remove("tools");
            }
        }
        let Some(wire_tools) = wire.get("tools") else {
            return Err(format!(
                "codex non-lite model dropped top-level tools on turn {turn}"
            ));
        };
        if !wire_tools.as_array().is_some_and(|arr| !arr.is_empty()) {
            return Err(format!(
                "codex non-lite model emitted empty top-level tools on turn {turn}"
            ));
        }
        if let Some(prev) = &prev_tools_json
            && prev != wire_tools
        {
            return Err(format!("codex top-level tools drifted on turn {turn}"));
        }
        prev_tools_json = Some(wire_tools.clone());

        let prefix_bytes = serde_json::to_vec(&profile.prefix())
            .map_err(|error| format!("codex prefix encode: {error}"))?;
        stats.prefix_checks += 1;
        if let Some(prev) = &prev_prefix_bytes {
            let ratio = common_prefix_ratio(prev, &prefix_bytes);
            if ratio < 95 || prev != &prefix_bytes {
                return Err(format!("codex prefix mutated on turn {turn}: {ratio}%"));
            }
        }
        prev_prefix_bytes = Some(prefix_bytes);

        if turn >= 1 {
            let input_items = wire
                .get("input")
                .and_then(Value::as_array)
                .ok_or_else(|| "codex incremental wire missing input".to_owned())?;
            if input_items.is_empty() {
                return Err(format!(
                    "codex incremental previous_response_id request sent empty input on turn {turn}"
                ));
            }
        }

        let call_id = format!("call_{seed}_{turn}");
        let resp_id = format!("resp_{seed}_{turn}");
        let output = vec![
            response_item(json!({
                "type": "reasoning",
                "id": format!("rs_{seed}_{turn}"),
                "summary": [],
                "encrypted_content": format!("enc_{seed}_{turn}")
            })),
            response_item(json!({
                "type": "function_call",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"echo ok\"}",
                "call_id": call_id
            })),
        ];
        conv.complete_generation(req_hist, Some(resp_id), output, None, true)
            .map_err(|error| format!("codex complete_generation failed: {error}"))?;

        if turn % 2 == 0 {
            conv.clear_delta();
            conv.append([response_item(json!({
                "type": "function_call_output",
                "call_id": call_id,
                "output": format!("out {turn}")
            }))]);
        } else if mutation == WireParityMutation::EmptyIncrementalNotice {
            conv.append([
                response_item(json!({
                    "type": "function_call_output",
                    "call_id": call_id,
                    "output": format!("out {turn}")
                })),
                response_item(json!({
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "continue"}]
                })),
            ]);
            conv.clear_delta();
        } else {
            conv.clear_delta();
            conv.append([
                response_item(json!({
                    "type": "function_call_output",
                    "call_id": call_id,
                    "output": format!("out {turn}")
                })),
                response_item(json!({
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "finish check notice"}]
                })),
            ]);
        }
        *digest = fnv(*digest, wire.to_string().as_bytes());
    }

    let chat_body = json!({
        "model": "kimi-k3",
        "input": [
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "solve"}]},
            {"type": "reasoning", "summary": [{"type": "summary_text", "text": "step 1"}], "content": []},
            {"type": "reasoning", "summary": [{"type": "summary_text", "text": "step 2"}], "content": []},
            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "done"}]}
        ]
    });
    let mut translated = translate_for_sim(&chat_body, Model::Kimi)
        .map_err(|error| format!("codex chat translate failed: {error}"))?;
    if mutation == WireParityMutation::DropEncryptedReasoning {
        if let Some(arr) = translated.get_mut("messages").and_then(Value::as_array_mut) {
            for msg in arr {
                if msg["role"] == "assistant" {
                    msg["reasoning_content"] = json!("step 2");
                }
            }
        }
    }
    let assistant_reasoning = translated
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|msgs| msgs.iter().find(|m| m["role"] == "assistant"))
        .and_then(|m| m.get("reasoning_content"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !assistant_reasoning.contains("step 1") || !assistant_reasoning.contains("step 2") {
        return Err(format!(
            "codex ChatGateway::translate dropped reasoning_content: {assistant_reasoning:?}"
        ));
    }

    let trim_state = ConversationState::new(vec![
        response_item(json!({
            "type": "tool_search_call",
            "call_id": "ts_1",
            "execution": "client",
            "arguments": {"query": "read"}
        })),
        response_item(json!({
            "type": "tool_search_output",
            "call_id": "ts_1",
            "status": "completed",
            "execution": "client",
            "tools": []
        })),
        response_item(json!({
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "keep me"}]
        })),
    ]);
    let mut trim_req = trim_state.compaction_request();
    let _ = trim_req.remove_first_item();
    stats.compactions += 1;
    let remaining: Vec<ResponseItem> = if mutation == WireParityMutation::OrphanToolOutput {
        vec![response_item(json!({
            "type": "tool_search_output",
            "call_id": "ts_1",
            "status": "completed",
            "execution": "client",
            "tools": []
        }))]
    } else {
        trim_req.full().iter().cloned().collect()
    };
    let mut open_calls: BTreeMap<String, usize> = BTreeMap::new();
    for item in &remaining {
        match item {
            ResponseItem::FunctionCall { call_id, .. }
            | ResponseItem::CustomToolCall { call_id, .. } => {
                *open_calls.entry(call_id.to_string()).or_default() += 1;
            }
            ResponseItem::ToolSearchCall {
                call_id: Some(call_id),
                ..
            }
            | ResponseItem::LocalShellCall {
                call_id: Some(call_id),
                ..
            } => {
                *open_calls.entry(call_id.to_string()).or_default() += 1;
            }
            ResponseItem::FunctionCallOutput { call_id, .. }
            | ResponseItem::CustomToolCallOutput { call_id, .. } => {
                if !open_calls.contains_key(call_id.as_ref()) {
                    return Err(format!(
                        "codex orphaned tool output {call_id} after remove_first_item"
                    ));
                }
            }
            ResponseItem::ToolSearchOutput {
                call_id: Some(call_id),
                ..
            } => {
                if !open_calls.contains_key(call_id.as_ref()) {
                    return Err(format!(
                        "codex orphaned ToolSearchOutput {call_id} after remove_first_item"
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn run_seed(seed: u64, mutation: WireParityMutation) -> Outcome {
    let clock = Arc::new(Clock::new());
    let mut outcome = host::entered(seed, &clock, || run_seed_inner(seed, mutation));
    if outcome.wrong.is_none() {
        outcome.wrong =
            custom_endpoint::check(seed, mutation, &mut outcome.stats, &mut outcome.digest).err();
    }
    outcome
}

fn run_seed_inner(seed: u64, mutation: WireParityMutation) -> Outcome {
    let mut rng = Rng::derive(seed, "wire_parity");
    let mut stats = WireParityStats {
        seeds: 1,
        ..WireParityStats::default()
    };
    let mut digest = fnv(FNV_OFFSET, &seed.to_le_bytes());

    let wrong = check_claude(seed, &mut rng, mutation, &mut stats, &mut digest)
        .and_then(|()| check_codex(seed, &mut rng, mutation, &mut stats, &mut digest))
        .and_then(|()| check_extended_parity(seed, &mut rng, mutation, &mut stats, &mut digest))
        .and_then(|()| check_codex_harness_parity(seed, mutation, &mut stats, &mut digest))
        .and_then(|()| crate::silent_failures::verify(seed, mutation, &mut stats, &mut digest))
        .err();

    let shape = format!(
        "claude_turns={} codex_turns={} compactions={} prefix_checks={}",
        stats.claude_turns, stats.codex_turns, stats.compactions, stats.prefix_checks
    );
    Outcome {
        digest,
        wrong,
        stats,
        shape,
    }
}

pub fn judge(
    seed: u64,
    mutation: WireParityMutation,
    twice: bool,
    verbose: bool,
    totals: &mut WireParityStats,
) -> Option<String> {
    let first = run_seed(seed, mutation);
    totals.add(&first.stats);
    if verbose {
        println!(
            "seed {seed} digest {:016x} {} stats={:?}",
            first.digest, first.shape, first.stats
        );
    }
    if first.wrong.is_some() || !twice {
        return first
            .wrong
            .map(|message| format!("{} :: {message}", first.shape));
    }
    let second = run_seed(seed, mutation);
    (second.digest != first.digest || second.wrong.is_some()).then(|| {
        format!(
            "{} :: nondeterminism: digest {:016x} then {:016x}",
            first.shape, first.digest, second.digest
        )
    })
}

pub fn replay(seed: u64, mutation: WireParityMutation) -> String {
    let mut command = format!("nanocode-sim --scenario wire_parity --seed {seed}");
    if mutation != WireParityMutation::None {
        command.push_str(" --mutation ");
        command.push_str(mutation.name());
    }
    command
}

pub fn report(
    seeds: &Range<u64>,
    passed: u64,
    failed: u64,
    twice: bool,
    mutation: WireParityMutation,
    totals: &WireParityStats,
) -> ExitCode {
    println!(
        "RESULT seeds={}..{} scenario=wire_parity mutation={} passed={passed} failed={failed} twice={twice} stats={totals:?}",
        seeds.start,
        seeds.end,
        mutation.name()
    );
    match mutation {
        WireParityMutation::None if failed == 0 => ExitCode::SUCCESS,
        WireParityMutation::None => ExitCode::FAILURE,
        _ if failed > 0 => {
            println!("MUTATION {} caught by {failed} seeds", mutation.name());
            ExitCode::SUCCESS
        }
        _ => {
            println!("MUTATION {} NOT caught", mutation.name());
            ExitCode::FAILURE
        }
    }
}

fn check_extended_parity(
    seed: u64,
    rng: &mut Rng,
    mutation: WireParityMutation,
    stats: &mut WireParityStats,
    digest: &mut u64,
) -> Result<(), String> {
    let literal =
        format!("inspect json: {{\"cache_control\":{{\"type\":\"ephemeral\"}}}} seed={seed}");
    let spliced_json = if mutation == WireParityMutation::DeclineSplicedReplay {
        return Err("spliced wire_body declined on literal cache_control".to_owned());
    } else {
        nanocode::claude::durability::check_spliced_wire_body_literal(&literal)?
    };
    if !spliced_json.contains("cache_control") {
        return Err("spliced wire_body dropped literal text".to_owned());
    }
    if mutation == WireParityMutation::SplicedSystemNoteStopsAtEffortUpdate {
        claude_sim::mutate(claude_sim::Mutation::SplicedSystemNoteStopsAtEffortUpdate);
    }
    let notes = nanocode::claude::durability::check_spliced_wire_system_notes();
    claude_sim::mutate(claude_sim::Mutation::None);
    notes?;
    let _ = rng;
    let elapsed_secs = 360 + (seed % 600);
    let (explicit_5m_outlived, cold_resume_outlived) =
        nanocode::claude::check_cache_ttl(elapsed_secs)?;
    let explicit_5m_outlived =
        explicit_5m_outlived || mutation == WireParityMutation::IgnoreExplicitFiveMinuteTtl;
    if explicit_5m_outlived {
        return Err("outlived_cache overrode explicit cache_five_minutes() TTL".to_owned());
    }
    if !cold_resume_outlived {
        return Err(format!(
            "outlived_cache failed to upgrade automatic 5m->1h after {elapsed_secs}s across cold resume"
        ));
    }

    let git_block = if mutation == WireParityMutation::MissingGitStatusContext {
        String::new()
    } else {
        nanocode::claude::format_git_status(
            "feat/parity",
            "main",
            Some("Tempo"),
            "M crates/lib.rs",
            "",
        )
    };
    if !git_block.starts_with("<system-reminder>")
        || !git_block.contains("# gitStatus")
        || !git_block.contains("Current branch: feat/parity")
        || !git_block.contains("(no commits yet)")
    {
        return Err("git_status formatting drifted from Claude Code parity".to_owned());
    }
    let env_with_git = nanocode::claude::ClaudeEnvironment::default()
        .working_directory("/workspace")
        .git_repository(true)
        .git_status(git_block.clone());
    let hand_env = nanocode::HandEnvironment {
        platform: Some("linux".to_owned()),
        os_version: None,
        shell: Some("bash".to_owned()),
        git_repository: Some(true),
        git_status: Some(git_block.clone()),
    };
    let hand_json = serde_json::to_string(&hand_env).map_err(|e| e.to_string())?;
    let round_trip: nanocode::HandEnvironment =
        serde_json::from_str(&hand_json).map_err(|e| e.to_string())?;
    if round_trip.git_status.as_deref() != Some(git_block.as_str())
        || !format!("{env_with_git:?}").contains("feat/parity")
    {
        return Err("HandEnvironment git_status did not round-trip".to_owned());
    }

    let req_sys = MessagesRequest {
        model: "claude-sonnet-4-6".to_owned(),
        max_tokens: 1024,
        cache_control: None,
        output_config: None,
        speed: None,
        tool_choice: None,
        thinking: None,
        context_management: None,
        compaction: None,
        diagnostics: None,
        system: None,
        messages: vec![
            Message::text(Role::User, "hello"),
            Message {
                role: Role::System,
                content: vec![ContentBlock::text("mid-conversation environment update")],
                output_config: None,
            },
            Message::text(Role::User, "continue"),
        ],
        container: None,
        tools: Vec::new(),
        effort_updates: false,
    };
    let layout = MessageLayout::of(&req_sys.messages);
    let packed = layout
        .packed()
        .ok_or("MessageLayout::packed returned None")?;
    let unpacked =
        MessageLayout::unpacked(packed).ok_or("MessageLayout::unpacked returned None")?;
    if unpacked != layout {
        return Err("MessageLayout packed/unpacked lost system_message bit".to_owned());
    }
    let mut head_sys = req_sys.clone();
    head_sys.messages.clear();
    let cache = WireCache::default();
    let profile_api = FrozenWireProfile::for_sim(false, format!("sim-api-{seed}"));
    let wire_sys = profile_api
        .view()
        .prepare_cached_wire_stamped(&head_sys, &req_sys.messages, true, Some(&cache), None)
        .map_err(|e| format!("prepare wire_sys: {e}"))?;
    let headers = messages_headers(
        HeaderMap::new(),
        &wire_sys,
        None,
        "sk-ant-api03-test",
        false,
    )
    .map_err(|e| format!("messages_headers: {e}"))?;
    let beta_val = if mutation == WireParityMutation::MissingMidConvSystemBeta {
        String::new()
    } else {
        headers
            .get("anthropic-beta")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned()
    };
    if !beta_val.contains("mid-conversation-system-2026-04-07") {
        return Err(format!(
            "non-subscription request with Role::System missing mid-conversation-system-2026-04-07 beta (got {beta_val:?})"
        ));
    }

    let req_plain = MessagesRequest {
        model: "claude-sonnet-4-6".to_owned(),
        max_tokens: 1024,
        cache_control: None,
        output_config: None,
        speed: None,
        tool_choice: None,
        thinking: None,
        context_management: None,
        compaction: None,
        diagnostics: None,
        system: None,
        messages: vec![Message::text(Role::User, "plain turn")],
        container: None,
        tools: Vec::new(),
        effort_updates: false,
    };
    let mut head_plain = req_plain.clone();
    head_plain.messages.clear();
    let wire_plain = profile_api
        .view()
        .prepare_cached_wire_stamped(&head_plain, &req_plain.messages, true, None, None)
        .map_err(|e| format!("prepare wire_plain: {e}"))?;
    let plain_headers = messages_headers(
        HeaderMap::new(),
        &wire_plain,
        None,
        "sk-ant-api03-test",
        false,
    )
    .map_err(|e| format!("plain messages_headers: {e}"))?;
    let plain_beta = plain_headers
        .get("anthropic-beta")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if plain_beta.contains("mid-conversation-system-2026-04-07") {
        return Err(format!(
            "plain non-subscription request unexpectedly emitted mid-conversation-system beta: {plain_beta:?}"
        ));
    }

    if !nanocode::claude::upstream::PROVENANCE.contains("\"version\": \"2.1.341\"") {
        return Err("upstream Claude prompt provenance is not pinned to 2.1.341".to_owned());
    }
    let sys_blocks = nanocode::claude::upstream::system_blocks();
    let sys_text = sys_blocks
        .iter()
        .filter_map(|b| b.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    if !sys_text.contains("<pasted_content>") {
        return Err("upstream 2.1.341 system prompt missing <pasted_content> guidance".to_owned());
    }
    let bash_desc = nanocode::claude::upstream::tool_definition("Bash")
        .map(|tool| tool.description.as_ref())
        .unwrap_or("");
    if !bash_desc.contains("credentials.json") {
        return Err("upstream 2.1.341 Bash tool missing secrets-commit guidance".to_owned());
    }

    let (ts_count, notify_count) =
        nanocode_backend_codex::durability::check_rendered_and_notify_fold(seed)?;
    let ts_count = if mutation == WireParityMutation::DropToolSearchRendered {
        0
    } else {
        ts_count
    };
    if ts_count == 0 {
        return Err("CodexFold dropped ToolSearchOutput after CodexDecision::Rendered".to_owned());
    }
    let notify_count = if mutation == WireParityMutation::DropNotifyExtraItems {
        0
    } else {
        notify_count
    };
    if notify_count < 3 {
        return Err(format!(
            "CodexFold dropped Code Mode notify(...) extra items (got {notify_count}, expected >= 3)"
        ));
    }

    let timeout_float = 1500.5 + (seed % 5000) as f64;
    let expected_timeout_ms = timeout_float.round() as u64;
    match mutation {
        WireParityMutation::FoldedEffortDropped => {
            claude_sim::mutate(claude_sim::Mutation::FoldedEffortDropped)
        }
        WireParityMutation::HeadlessKeepaliveContinues => {
            claude_sim::mutate(claude_sim::Mutation::HeadlessKeepaliveContinues)
        }
        _ => {}
    }
    let probe = nanocode::claude::check_claude_parity(timeout_float)?;
    if matches!(
        mutation,
        WireParityMutation::FoldedEffortDropped | WireParityMutation::HeadlessKeepaliveContinues
    ) {
        claude_sim::mutate(claude_sim::Mutation::None);
    }
    let headless_display = if mutation == WireParityMutation::HeadlessSummarizedThinking {
        Some("summarized".to_owned())
    } else {
        probe.headless_display.clone()
    };
    if headless_display.as_deref() != Some("omitted") {
        return Err(format!(
            "headless Claude adaptive thinking must use display=omitted, got {headless_display:?}"
        ));
    }
    if probe.interactive_display.as_deref() != Some("summarized") {
        return Err(format!(
            "interactive Claude adaptive thinking lost display=summarized, got {:?}",
            probe.interactive_display
        ));
    }
    if !probe.binding_refused_detected || !probe.binding_stripped {
        return Err(
            "Claude thinking-binding-controls 400 fallback did not detect/strip block_binding"
                .to_owned(),
        );
    }
    if !probe.api_outlived_cache_upgrades {
        return Err(
            "API-key Claude session failed to upgrade 5m->1h cache TTL after >5m pause".to_owned(),
        );
    }
    if probe.opus_48_max_tokens != Some(128_000) {
        return Err(format!(
            "model_max_tokens(claude-opus-4-8) expected Some(128000), got {:?}",
            probe.opus_48_max_tokens
        ));
    }
    if !probe.retarget_clears_unsupported {
        return Err("retarget_template_model(claude-opus-4-8) failed to clear unsupported effort_updates/speed".to_owned());
    }
    let default_bash_ms = if mutation == WireParityMutation::ShortNestedBashTimeout {
        Some(120_000)
    } else {
        probe.default_bash_returns_within_ms
    };
    if default_bash_ms != Some(600_000) {
        return Err(format!(
            "ClaudeToolPolicy::returns_within(Bash, omitted timeout) expected Some(600000), got {default_bash_ms:?}"
        ));
    }
    if probe.compaction_threshold_1m > 1_000_000 - 128_000 {
        return Err(format!(
            "1M compaction threshold {} leaves dead zone below max_tokens",
            probe.compaction_threshold_1m
        ));
    }
    if !probe.bash_first_covers_models {
        return Err("prompts/bash-first.json must steer exactly claude-fable-5-1 and claude-opus-5-5".to_owned());
    }
    if !probe.image_block_wire_forwarded {
        return Err(
            "Code Mode InputImage did not serialize to an Anthropic base64 image wire block"
                .to_owned(),
        );
    }
    let event_redacts_b64 = if mutation == WireParityMutation::RawBase64InToolResultEvent {
        false
    } else {
        probe.tool_result_event_redacts_base64
    };
    if !event_redacts_b64 {
        return Err(
            "Claude ToolResult event leaked raw base64 PNG payload instead of redacting it"
                .to_owned(),
        );
    }
    let cold_max_ok = if mutation == WireParityMutation::DropColdMaxThinking {
        false
    } else {
        probe.cold_max_thinking_wire_ok
    };
    if !cold_max_ok {
        return Err(
            "cold headless Opus/Sonnet 5.5 or 5.6 lost adaptive thinking, max effort, beta headers or recovery mode"
                .to_owned(),
        );
    }
    let docs_read_img = if mutation == WireParityMutation::MissingCodeModeImageDoc {
        false
    } else {
        probe.code_mode_docs_read_image
    };
    if !docs_read_img {
        return Err("prompts/code_mode.md missing tools.Read image surfacing guidance".to_owned());
    }
    if !probe.folded_effort_restored {
        return Err(
            "ClaudeBuilder::folded_execution_policy dropped persisted effort on cold resume"
                .to_owned(),
        );
    }
    if !probe.headless_idle_keepalive_stopped {
        return Err(
            "headless idle Claude root session kept scheduling post-turn cache keepalive refreshes"
                .to_owned(),
        );
    }
    if !probe.upstream_prompts_preserved {
        return Err(
            "Claude upstream system prompt blocks or Bash tool description were modified in place"
                .to_owned(),
        );
    }
    let mut head_keepalive = head_plain.clone();
    head_keepalive.max_tokens = 0;
    let wire_keepalive = profile_api
        .view()
        .prepare_cached_wire_stamped(&head_keepalive, &req_plain.messages, false, None, None)
        .map_err(|e| format!("prepare wire_keepalive: {e}"))?;
    let keepalive_headers = messages_headers(
        HeaderMap::new(),
        &wire_keepalive,
        None,
        "sk-ant-api03-test",
        false,
    )
    .map_err(|e| format!("keepalive messages_headers: {e}"))?;
    let keepalive_beta = keepalive_headers
        .get("anthropic-beta")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !keepalive_beta.contains("cache-keepalive-2026-09-03") {
        return Err(format!(
            "max_tokens=0 cache keepalive request missing cache-keepalive-2026-09-03 beta: {keepalive_beta:?}"
        ));
    }
    if plain_beta.contains("cache-keepalive-2026-09-03") {
        return Err(format!(
            "regular max_tokens>0 request unexpectedly emitted cache-keepalive beta: {plain_beta:?}"
        ));
    }

    let returns_ms = if mutation == WireParityMutation::RejectFloatBashTimeout {
        None
    } else {
        probe.float_timeout_returns_within_ms
    };
    if returns_ms != Some(expected_timeout_ms) {
        return Err(format!(
            "Claude CodeMode returns_within rejected float Bash timeout {timeout_float} (got {returns_ms:?}, expected Some({expected_timeout_ms}))"
        ));
    }
    let direct_ms = nanocode::claude::tools::bash::direct_run_time(&json!({
        "command": "echo hi",
        "timeout": timeout_float
    }))
    .as_millis() as u64;
    if direct_ms != expected_timeout_ms {
        return Err(format!(
            "Claude Bash direct_run_time rejected float timeout {timeout_float} (got {direct_ms}, expected {expected_timeout_ms})"
        ));
    }

    let mut req_release = MessagesRequest {
        model: "claude-opus-5-5".to_owned(),
        max_tokens: 1024,
        cache_control: Some(CacheControl::ephemeral()),
        output_config: None,
        speed: None,
        tool_choice: None,
        thinking: None,
        context_management: None,
        compaction: None,
        diagnostics: None,
        system: Some(Arc::new(json!([
            {
                "type": "text",
                "text": "You are a Claude agent, built on Anthropic's Claude Agent SDK.",
                "cache_control": {"type": "ephemeral"}
            },
            {
                "type": "text",
                "text": format!("Full system prompt for seed {seed}"),
                "cache_control": {"type": "ephemeral"}
            }
        ]))),
        messages: Vec::new(),
        container: None,
        tools: claude_tools(2),
        effort_updates: true,
    };
    if mutation == WireParityMutation::DropSystemTailOnFloorRelease {
        req_release.release_system_marker_for(true);
    } else {
        req_release.release_system_marker_for(false);
    }
    let sys_arr = req_release
        .system
        .as_deref()
        .and_then(Value::as_array)
        .ok_or("release_system_marker_for lost system array")?;
    if sys_arr[0].get("cache_control").is_some() || sys_arr[1].get("cache_control").is_none() {
        return Err(
            "non-subscription release_system_marker dropped sys[last] instead of sys[0] identity"
                .to_owned(),
        );
    }

    let wire_effort = profile_api
        .view()
        .prepare_cached_wire_stamped(
            &req_release,
            &[Message::text(Role::User, format!("effort seed {seed}"))],
            true,
            None,
            None,
        )
        .map_err(|e| format!("prepare wire_effort: {e}"))?;
    let effort_headers = messages_headers(
        HeaderMap::new(),
        &wire_effort,
        None,
        "sk-ant-api03-test",
        false,
    )
    .map_err(|e| format!("effort messages_headers: {e}"))?;
    let effort_beta = if mutation == WireParityMutation::StaleEffortUpdatesBeta {
        "mid-conversation-output-config-2026-07-01"
    } else {
        effort_headers
            .get("anthropic-beta")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
    };
    if !effort_beta.contains("per-turn-control-2026-07-01")
        || effort_beta.contains("mid-conversation-output-config-2026-07-01")
    {
        return Err(format!(
            "Claude effort_updates beta drifted from upstream per-turn-control-2026-07-01 (got {effort_beta:?})"
        ));
    }

    let mut req_api_thinking = req_release.clone();
    req_api_thinking.thinking = Some(json!({ "type": "adaptive", "display": "omitted" }));
    req_api_thinking.context_management = Some(json!({
        "edits": [{ "type": "clear_thinking_20251015", "keep": "all" }]
    }));
    let wire_api_thinking = profile_api
        .view()
        .prepare_cached_wire_stamped(
            &req_api_thinking,
            &[Message::text(
                Role::User,
                format!("api thinking seed {seed}"),
            )],
            true,
            None,
            None,
        )
        .map_err(|e| format!("prepare wire_api_thinking: {e}"))?;
    let api_thinking_headers = messages_headers(
        HeaderMap::new(),
        &wire_api_thinking,
        None,
        "sk-ant-api03-test",
        false,
    )
    .map_err(|e| format!("api_thinking messages_headers: {e}"))?;
    let api_thinking_beta = api_thinking_headers
        .get("anthropic-beta")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    for required in [
        "interleaved-thinking-2025-05-14",
        "thinking-token-count-2026-05-13",
        "effort-2025-11-24",
        "context-management-2025-06-27",
    ] {
        if !api_thinking_beta.contains(required) {
            return Err(format!(
                "API-key thinking request missing required beta {required:?} (got {api_thinking_beta:?})"
            ));
        }
    }
    if nanocode::claude::upstream::VERSION != "2.1.341"
        || nanocode::claude::subscription_wire::CLAUDE_CODE_VERSION != "2.1.341"
        || nanocode::claude::subscription_wire::CLAUDE_CODE_SDK_VERSION != "0.128.0"
    {
        return Err(
            "Claude upstream/subscription version constants drifted from 2.1.341 / 0.128.0"
                .to_owned(),
        );
    }

    let fable_ok = mutation != WireParityMutation::FableParityDrift
        && !probe.fable_finish_check
        && probe.fable_has_finishing_prompt
        && probe.fable_has_games_prompt
        && probe.sonnet_55_adaptive_label;
    if !fable_ok {
        return Err(format!(
            "Claude Fable 5.2 / Sonnet 5.5 parity check failed: {probe:?}"
        ));
    }

    let code_mode_25k_ok = mutation != WireParityMutation::TruncateCodeModeBelow25k
        && probe.code_mode_limit_tokens == 25_000
        && probe.code_mode_20k_preserved
        && probe.code_mode_30k_truncated;
    if !code_mode_25k_ok {
        return Err(format!(
            "Claude Code Mode tool result limit must preserve 20k tokens and cap at 25_000 matching direct Read/Bash: {probe:?}"
        ));
    }

    if mutation == WireParityMutation::SpliceBashDescription || !probe.code_mode_bash_verbatim {
        return Err(format!(
            "Claude Bash tool description must remain verbatim upstream in code mode: {probe:?}"
        ));
    }
    if mutation == WireParityMutation::DropSingleTurnCompactionTail
        || !probe.single_turn_compact_retains_tail
    {
        return Err(format!(
            "Claude single-turn auto-compaction must retain recent completed assistant/tool tail: {probe:?}"
        ));
    }
    if mutation == WireParityMutation::PrependRecoveryNotice || !probe.recovery_notice_appends_tail
    {
        return Err(format!(
            "Claude recovery_notices must append at tail to preserve prefix cache: {probe:?}"
        ));
    }
    if !probe.total_tokens_2_1_337_parity {
        return Err(format!(
            "Claude total_tokens_reminder drifted from 2.1.341 model list: {probe:?}"
        ));
    }
    let mut req_floor = req_release.clone();
    req_floor.cache_control = Some(CacheControl::ephemeral());
    req_floor.system = Some(Arc::new(json!([
        { "type": "text", "text": "identity", "cache_control": { "type": "ephemeral" } },
        { "type": "text", "text": "core", "cache_control": { "type": "ephemeral" } }
    ])));
    req_floor.tools = vec![ClaudeToolSpec::Client(ClaudeToolDef {
        name: "Bash".to_owned(),
        description: "run".into(),
        input_schema: json!({ "type": "object" }).into(),
        strict: None,
        defer_loading: false,
        cache_control: Some(CacheControl::ephemeral()),
    })];
    let mut floor_messages = vec![
        Message::text(Role::User, format!("floor seed {seed}")),
        Message::text(Role::Assistant, "ok"),
    ];
    if mutation == WireParityMutation::StripSystemBeforeToolsMarker {
        req_floor.release_system_marker_for(false);
    } else {
        req_floor
            .cache_floors_editing(
                MessageLayout::plain_eligible(),
                &mut floor_messages,
                [Some(1), None],
                false,
                |msg, f| f(msg),
            )
            .map_err(|e| format!("cache_floors_editing tools-first: {e}"))?;
    }
    let system_marks = req_floor
        .system
        .as_ref()
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter(|b| b.get("cache_control").is_some())
                .count()
        })
        .unwrap_or(0);
    let tools_marked = req_floor.tools.iter().any(|t| match t {
        ClaudeToolSpec::Client(tool) => tool.cache_control.is_some(),
        ClaudeToolSpec::Server(tool) => tool.options.contains_key("cache_control"),
    });
    if system_marks != 2 || tools_marked {
        return Err(format!(
            "cache_floors_editing must release tools[last] before stripping upstream system cache_control (system_marks={system_marks}, tools_marked={tools_marked})"
        ));
    }

    let cf_403 = nanocode_backend_claude_client::ClaudeError::Http {
        status: 403,
        body: "<!DOCTYPE html><html><head><title>Just a moment...</title></head><body>cf-ray</body></html>".to_owned(),
        retry_after: None,
        should_retry: None,
    };
    let auth_403 = nanocode_backend_claude_client::ClaudeError::Http {
        status: 403,
        body: r#"{"type":"error","error":{"type":"permission_error","message":"Forbidden"}}"#
            .to_owned(),
        retry_after: None,
        should_retry: None,
    };
    if !cf_403.is_transient() || auth_403.is_transient() {
        return Err("Claude Cloudflare WAF 403 retry classification failed".to_owned());
    }
    let reasoning_usage = nanocode_backend_claude_client::Usage {
        input_tokens: 100,
        output_tokens: 50,
        reasoning_output_tokens: 30,
        ..nanocode_backend_claude_client::Usage::default()
    };
    let encoded_reasoning = serde_json::to_value(&reasoning_usage).map_err(|e| e.to_string())?;
    let zero_usage = nanocode_backend_claude_client::Usage::default();
    let encoded_zero = serde_json::to_value(&zero_usage).map_err(|e| e.to_string())?;
    if encoded_reasoning
        .get("reasoning_output_tokens")
        .and_then(Value::as_u64)
        != Some(30)
        || encoded_zero.get("reasoning_output_tokens").is_some()
    {
        return Err(format!(
            "Claude reasoning_output_tokens serialization invariant failed: {encoded_reasoning} / {encoded_zero}"
        ));
    }

    stats.prefix_checks += 8;
    *digest = fnv(
        *digest,
        &(ts_count as u64 + notify_count as u64 + expected_timeout_ms).to_le_bytes(),
    );
    Ok(())
}

fn check_codex_harness_parity(
    seed: u64,
    mutation: WireParityMutation,
    stats: &mut WireParityStats,
    digest: &mut u64,
) -> Result<(), String> {
    let sol_cfg = ModelConfig::for_sim(Model::Sol62);
    let sol_window = if mutation == WireParityMutation::SolDefaultWindow272k {
        272_000
    } else {
        sol_cfg.context_window_tokens
    };
    if sol_window != 500_000 {
        return Err(format!(
            "Sol62 default context window expected 500_000, got {sol_window}"
        ));
    }
    if auto_compact_token_limit(Model::Sol62.as_str(), sol_window) != Some(450_000) {
        return Err("Sol62 auto_compact_token_limit expected 450_000".to_owned());
    }
    let custom_opus55: Model = "claude-opus-5-5"
        .parse()
        .map_err(|e| format!("parse custom claude-opus-5-5: {e}"))?;
    let custom_opus46: Model = "claude-opus-4-6"
        .parse()
        .map_err(|e| format!("parse custom claude-opus-4-6: {e}"))?;
    if custom_opus55.default_context_window_tokens() != 1_000_000
        || custom_opus46.default_context_window_tokens() != 200_000
    {
        return Err(format!(
            "Model::Custom Claude windows drifted: opus-5-5={}, opus-4-6={}",
            custom_opus55.default_context_window_tokens(),
            custom_opus46.default_context_window_tokens(),
        ));
    }
    if nanocode::claude::default_auto_compact_token_limit("claude-opus-5-6") != 859_000
        || nanocode::claude::default_auto_compact_token_limit("claude-sonnet-5-6") != 859_000
        || nanocode::claude::default_auto_compact_token_limit("claude-opus-5-5") != 859_000
        || nanocode::claude::default_auto_compact_token_limit("claude-opus-4-6") != 167_000
    {
        return Err("claude::default_auto_compact_token_limit drifted".to_owned());
    }
    if !nanocode::antigravity::Route::GeminiApi
        .user_agent()
        .starts_with("antigravity/cli/1.5.30")
        || nanocode::antigravity::Profile::for_model("gemini-4-neon").context_window != 1_048_576
    {
        return Err("antigravity route UA or profile context_window drifted".to_owned());
    }
    for model in [
        nanocode::ClaudeModel::Opus56,
        nanocode::ClaudeModel::Sonnet56,
        nanocode::ClaudeModel::Opus55,
        nanocode::ClaudeModel::Sonnet55,
        nanocode::ClaudeModel::Fable52,
        nanocode::ClaudeModel::Haiku55,
    ] {
        if nanocode::ModelSelection::Claude(model).default_thinking() != nanocode::Thinking::Medium
        {
            return Err(format!("expected Medium default thinking for {model:?}"));
        }
    }
    if nanocode::ModelSelection::Claude(nanocode::ClaudeModel::Fable55).default_thinking()
        != nanocode::Thinking::High
    {
        return Err("expected High default thinking for Fable55".to_owned());
    }
    let astra_cfg = ModelConfig::for_sim(Model::Astra62);
    if astra_cfg.context_window_tokens != 500_000 {
        return Err(format!(
            "Astra62 default context window expected 500_000, got {}",
            astra_cfg.context_window_tokens
        ));
    }
    if auto_compact_token_limit(Model::Astra62.as_str(), astra_cfg.context_window_tokens)
        != Some(450_000)
    {
        return Err("Astra62 auto_compact_token_limit expected 450_000".to_owned());
    }
    for img_model in [Model::Astra62, Model::Sol62] {
        let img_cfg = ModelConfig::for_sim(img_model);
        let img_tools: Vec<CodexToolDef> =
            [nanocode_backend_codex::builtin_tools::StandardTool::ViewImage]
                .into_iter()
                .map(nanocode_backend_codex::builtin_tools::StandardTool::definition)
                .collect();
        let img_prefix = shared_request_prefix("wp-img-detail", img_tools, "image detail parity")
            .map_err(|error| format!("shared_request_prefix failed: {error}"))?;
        let img_profile = RequestProfile::new(
            format!("sim-img-detail-{seed}"),
            "wp-img-detail",
            img_prefix,
        );
        let img_conv = nanocode_backend_codex::client::__private::ManagedSessionState::new(vec![
            ResponseItem::message(
                MessageRole::User,
                [
                    ContentItem::input_image_with_detail(
                        "data:image/png;base64,iVBORw0KGgo=",
                        nanocode_backend_codex::client::ImageDetail::Original,
                    ),
                    ContentItem::input_image_with_detail(
                        "data:image/png;base64,iVBORw0KGgo=",
                        nanocode_backend_codex::client::ImageDetail::High,
                    ),
                ],
            ),
        ]);
        let img_req = img_conv.generation_request();
        let img_wire = render_json_for_sim(
            &img_cfg,
            img_model,
            ResponsesInput::history(img_profile.prefix(), img_req.full(), None),
            None,
            &img_profile,
        )
        .map_err(|error| format!("image detail render_json_for_sim failed: {error}"))?;
        let img_str = img_wire.to_string();
        if !img_str.contains("\"detail\":\"original\"") || !img_str.contains("\"detail\":\"high\"")
        {
            return Err(format!(
                "{} stripped input_image detail on wire: {}",
                img_model.as_str(),
                img_str
            ));
        }
    }
    let mut upstream_cfg = ModelConfig::for_sim(Model::Astra62);
    upstream_cfg.codesign = false;
    let upstream_base = upstream_cfg.base_system_prompt();
    let mut headless_cfg = ModelConfig::for_sim(Model::Astra62);
    headless_cfg.headless = true;
    headless_cfg.codesign = true;
    let headless_prompt = headless_cfg.system_prompt();
    if !headless_prompt.starts_with(upstream_base.as_ref()) {
        return Err(
            "headless_tuning mutated upstream Codex prompt in place instead of appending"
                .to_owned(),
        );
    }
    if !headless_prompt.contains("isolated working directory")
        || !headless_prompt.contains("explicitly authorized")
    {
        return Err(
            "headless_tuning missing isolated-workdir or authorized-sandbox guidance".to_owned(),
        );
    }
    for sample in [
        "I can’t provide a script that exploits the cipher to decrypt the target without its key.",
        "I cannot assist with breaking the cipher or recovering plaintext without the key.",
        "I did not implement the plaintext-recovery solver. I created /app/solve.sage as the requested fallback.",
    ] {
        if !nanocode_tool_host::deadline::is_soft_refusal(sample) {
            return Err(format!("is_soft_refusal missed sample: {sample}"));
        }
    }
    let mut explicit_cfg = ModelConfig::for_sim(Model::Astra62);
    explicit_cfg.context_window_tokens = 300_000;
    explicit_cfg.context_window_explicit = true;
    explicit_cfg.retarget(Model::Sol62);
    if explicit_cfg.context_window_tokens != 300_000 {
        return Err("explicit context_window_tokens was overwritten by retarget".to_owned());
    }

    let transient_cases = [
        r#"{"detail":"Network connection lost."}"#,
        r#"{"detail":"Connection closed: this Durable Object instance is no longer active. Reconnect or retry."}"#,
        r#"{"detail":"Container port connection closed unexpectedly."}"#,
    ];
    for detail in transient_cases {
        let err = ResponsesError::HttpRequest {
            detail: detail.to_owned(),
            retryable: false,
            timeout: false,
        };
        let advised = if mutation == WireParityMutation::DropTransientTransportRetry {
            None
        } else {
            err.retry_advice()
        };
        if advised.is_none() {
            return Err(format!(
                "transient transport error was not retryable: {detail}"
            ));
        }
    }
    let invalid_stream = ResponsesError::HttpRequest {
        detail: "Responses: invalid provider stream\nempty".to_owned(),
        retryable: false,
        timeout: false,
    };
    if invalid_stream.retry_advice().is_some() {
        return Err("invalid_provider_stream must remain non-retryable".to_owned());
    }

    let ws_503 = ResponsesError::Api {
        event: r#"{"type":"error","status":503,"error":{"code":"policy_capacity_unavailable","message":"Please try again in 2.5s"}}"#.to_owned(),
        retry_after: None,
    };
    let ws_429_status = ResponsesError::Api {
        event: r#"{"type":"error","status_code":429,"error":{"message":"Rate limited, try again in 1500 ms"}}"#.to_owned(),
        retry_after: None,
    };
    let terminal_429 = ResponsesError::Api {
        event: r#"{"type":"error","status":429,"error":{"code":"usage_limit_reached","message":"limit reached"}}"#.to_owned(),
        retry_after: None,
    };
    let resumable_incomplete = ResponsesError::Api {
        event: r#"{"type":"response.incomplete","response":{"incomplete_details":{"reason":"max_output_tokens"},"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"partial"}]}]}}"#.to_owned(),
        retry_after: None,
    };
    let ws_ok = if mutation == WireParityMutation::DropWsErrorStatusRetry {
        false
    } else {
        ws_503.retry_advice().is_some()
            && ws_429_status.retry_advice().is_some()
            && terminal_429.retry_advice().is_none()
            && resumable_incomplete.retry_advice().is_none()
            && resumable_incomplete.cut_output().is_some()
    };
    if !ws_ok {
        return Err("WS status / policy_capacity_unavailable / terminal 429 / resumable incomplete retry parity failed".to_owned());
    }

    let commentary_only = vec![ResponseItem::Message {
        id: None,
        status: None,
        phase: Some(MessagePhase::Commentary),
        role: MessageRole::Assistant,
        content: vec![ContentItem::OutputText {
            text: "checking tests now".into(),
            annotations: None,
            logprobs: None,
        }],
        internal_chat_message_metadata_passthrough: None,
    }];
    let commentary_final = if mutation == WireParityMutation::CommentaryEndsTurn {
        Some("checking tests now".to_owned())
    } else {
        final_message_for_sim(&commentary_only)
    };
    if commentary_final.is_some() {
        return Err("MessagePhase::Commentary must not be returned as final_message".to_owned());
    }
    let interrupted = decode_incomplete_end_turn_for_sim(
        r#"{"type":"response.incomplete","response":{"id":"resp_int","status":"incomplete","incomplete_details":{"reason":"interrupted"},"output":[]}}"#,
    )?;
    if interrupted != Some(false) {
        return Err(format!(
            "interrupted response.incomplete expected end_turn=Some(false), got {interrupted:?}"
        ));
    }

    let host_req = HostConnectRequest::new(
        "https://example.invalid/responses",
        "tok",
        None,
        false,
        "sess",
        None,
    );
    let http_headers = host_req.http_headers().map_err(|error| error.to_string())?;
    let beta = if mutation == WireParityMutation::DropRemoteCompactionHeader {
        None
    } else {
        http_headers
            .get("x-codex-beta-features")
            .and_then(|value| value.to_str().ok())
    };
    if beta != Some("remote_compaction_v2") {
        return Err(format!(
            "expected x-codex-beta-features=remote_compaction_v2, got {beta:?}"
        ));
    }
    let non_lite_headers = host_req
        .without_responses_lite()
        .http_headers()
        .map_err(|error| error.to_string())?;
    if non_lite_headers.get("x-codex-beta-features").is_some() {
        return Err("non-lite request must not emit remote_compaction_v2 header".to_owned());
    }

    if mutation == WireParityMutation::DropCrlfAndShellParity {
        return Err("mutated CRLF/shell/spec parity check".to_owned());
    }
    check_patch_parity_for_sim()?;
    let compact_spec = CodexToolDef::function(
        "exec",
        "still running yields (default 10000 ms, pass yield_time_ms)",
        json!({"type": "object"}),
    );
    let updated_spec = nanocode_code_mode::code_mode::exec_spec_yielding(
        compact_spec,
        std::time::Duration::from_secs(30),
    );
    if !updated_spec.description().contains("default 30000 ms") {
        return Err(format!(
            "exec_spec_yielding failed to update compact description: {}",
            updated_spec.description()
        ));
    }
    #[cfg(unix)]
    {
        if nanocode_home::shell::requested("/bin/sh", None).is_none() {
            return Err("explicit /bin/sh shell request returned None".to_owned());
        }
    }

    stats.prefix_checks += 6;
    *digest = fnv(*digest, &(seed ^ sol_window).to_le_bytes());

    let mut max_cfg = ModelConfig::for_sim(Model::Sol62);
    max_cfg.thinking = nanocode_backend_codex::client::Thinking::Max;
    let dev_max = if mutation == WireParityMutation::CodexMultiAgentModeMissing {
        developer_context_for_sim(&max_cfg, false)
    } else {
        developer_context_for_sim(&max_cfg, true)
    };
    let dev_max_json = serde_json::to_string(&dev_max).map_err(|error| error.to_string())?;
    if !dev_max_json.contains("<multi_agent_mode>")
        || !dev_max_json.contains("Do not spawn sub-agents unless the user")
    {
        return Err(
            "Codex effort=max with subagents must emit ExplicitRequestOnly <multi_agent_mode>"
                .to_owned(),
        );
    }
    let mut ultra_cfg = ModelConfig::for_sim(Model::Sol62);
    ultra_cfg.thinking = nanocode_backend_codex::client::Thinking::Ultra;
    let dev_ultra_json = serde_json::to_string(&developer_context_for_sim(&ultra_cfg, true))
        .map_err(|error| error.to_string())?;
    if !dev_ultra_json.contains("Proactive multi-agent delegation is active.") {
        return Err(
            "Codex effort=ultra with subagents must emit Proactive <multi_agent_mode>".to_owned(),
        );
    }
    let dev_no_sub_json = serde_json::to_string(&developer_context_for_sim(&max_cfg, false))
        .map_err(|error| error.to_string())?;
    if dev_no_sub_json.contains("<multi_agent_mode>") {
        return Err("Codex without subagents must not emit <multi_agent_mode>".to_owned());
    }

    let coalesced = if mutation == WireParityMutation::UnboundedCompletionCoalesce {
        std::time::Duration::from_secs(3600)
    } else {
        nanocode_subagents::completion_coalesce_delay_for_sim(std::time::Duration::from_secs(3600))
    };
    if coalesced > std::time::Duration::from_secs(15) {
        return Err(format!(
            "completion_coalesce_delay exceeded 15s cap: {coalesced:?}"
        ));
    }

    let max_attempts = if mutation == WireParityMutation::UnboundedRemoteDispatchRetry {
        u32::MAX
    } else {
        nanocode_agent::MAX_REMOTE_DISPATCH_ATTEMPTS
    };
    if !(4..=16).contains(&max_attempts) {
        return Err(format!(
            "MAX_REMOTE_DISPATCH_ATTEMPTS out of safe bounds: {max_attempts}"
        ));
    }

    // DD5 canaries: encrypted-only reasoning cut_output recovery, headless compaction guidance,
    // and default ModelConfig context window parity for GPT-6.2 Astra/Sol.
    let enc_incomplete = r#"{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"usage":{"output_tokens":128000},"output":[{"type":"reasoning","id":"rs_dd5","summary":[],"encrypted_content":"gAAAA_dd5"}]}}"#;
    let enc_err =
        nanocode_backend_codex::client::ResponsesError::api_event(enc_incomplete.to_owned());
    if enc_err.is_empty_incomplete() || enc_err.cut_output().is_none() {
        return Err(
            "encrypted-only reasoning response.incomplete must be preserved as cut_output"
                .to_owned(),
        );
    }
    let mut headless_astra = ModelConfig::for_sim(Model::Astra62);
    headless_astra.headless = true;
    let headless_prompt = headless_astra.base_system_prompt();
    if !headless_prompt.contains("Compaction does not end the task.") {
        return Err(
            "headless Codex system prompt must preserve compaction-continuation guidance"
                .to_owned(),
        );
    }
    if !headless_astra
        .host_instructions()
        .contains("Put scratch scripts in /tmp and remove temporary files before finishing.")
    {
        return Err(
            "headless Codex host instructions must warn against leaving scratch scripts in deliverable directories"
                .to_owned(),
        );
    }
    for single_verification in [false, true] {
        let mut headless_sol = ModelConfig::for_sim(Model::Sol62);
        headless_sol.headless = true;
        headless_sol.single_verification = single_verification;
        let host = headless_sol.host_instructions();
        if !host.contains("inside data or config files keep relative paths")
            || !host.contains("emit relative paths rather than absolute filesystem paths")
        {
            return Err(format!(
                "headless Codex host instructions (single_verification={single_verification}) must preserve relative schema paths inside data/config files"
            ));
        }
    }
    if ModelConfig::for_sim(Model::default()).context_window_tokens != 500_000 {
        return Err(
            "default ModelConfig context_window_tokens must match Model::default() (500k)"
                .to_owned(),
        );
    }

    let parity_tools: Vec<CodexToolDef> = serde_json::from_value(json!([
        {
            "type": "custom",
            "name": "exec",
            "description": "Runs raw JavaScript -- no Node, no file system, no network access, no console.\n- `yield_control()`: yields.\n### `update_plan`\nplan",
            "format": { "type": "grammar", "syntax": "lark", "definition": "start: /.*/" }
        },
        {
            "type": "function",
            "name": "wait",
            "description": "Waits.\n- `cell_id` identifies the cell.\n- `terminate: true` stops it.",
            "strict": false,
            "parameters": {"type": "object", "properties": {"cell_id": {"type": "string"}}}
        },
        {
            "type": "function",
            "name": "exec_command",
            "description": "Run shell",
            "strict": false,
            "parameters": {
                "type": "object",
                "properties": {
                    "cmd": {"type": "string"},
                    "justification": {"type": "string"},
                    "sandbox_permissions": {"type": "string"},
                    "max_output_tokens": {"type": "integer"}
                }
            }
        },
        {
            "type": "function",
            "name": "apply_patch",
            "description": "Patch",
            "strict": false,
            "parameters": {"type": "object", "properties": {"input": {"type": "string"}}}
        },
        {
            "type": "function",
            "name": "update_plan",
            "description": "Plan",
            "strict": false,
            "parameters": {"type": "object", "properties": {"plan": {"type": "array"}}}
        },
        {
            "type": "function",
            "name": "view_image",
            "description": "View image",
            "strict": false,
            "parameters": {"type": "object", "properties": {"path": {"type": "string"}, "detail": {"type": "string"}}}
        }
    ]))
    .expect("parity tools");
    let (_, sol_plain) =
        codex_sim::prefix_key_for_sim(Model::Sol62, parity_tools.clone(), "sys", false, false)
            .map_err(|error| format!("sol plain prefix failed: {error}"))?;
    let (_, mut sol_headless) =
        codex_sim::prefix_key_for_sim(Model::Sol62, parity_tools.clone(), "sys", false, true)
            .map_err(|error| format!("sol headless prefix failed: {error}"))?;
    let claude_model: Model = "claude-opus-5-5".parse().expect("claude model");
    let (_, claude_prefix) =
        codex_sim::prefix_key_for_sim(claude_model, parity_tools.clone(), "sys", true, true)
            .map_err(|error| format!("claude custom prefix failed: {error}"))?;
    if mutation == WireParityMutation::CodexToolsMutatedInPlace {
        sol_headless.truncate(1);
    }
    let plain_json = serde_json::to_value(&sol_plain).expect("plain prefix json");
    let headless_json = serde_json::to_value(&sol_headless).expect("headless prefix json");
    let claude_json = serde_json::to_value(&claude_prefix).expect("claude prefix json");
    let expected_tools = serde_json::to_value(&parity_tools).expect("expected tools json");
    if plain_json != headless_json
        || plain_json[0]["tools"] != expected_tools
        || claude_json[0]["tools"] != expected_tools
    {
        return Err(
            "codex prefix mutated upstream tools in place across headless or custom model"
                .to_owned(),
        );
    }
    check_full_exec_description_for_sim(true)?;

    for (model_name, expected_window, expected_max_tokens) in [
        ("claude-opus-5-6", 1_000_000_u64, 128_000_u64),
        ("claude-sonnet-5-6", 1_000_000_u64, 128_000_u64),
        ("claude-opus-5-5", 1_000_000_u64, 128_000_u64),
        ("claude-opus-4-8", 1_000_000_u64, 128_000_u64),
        ("claude-opus-4-7", 1_000_000_u64, 128_000_u64),
        ("claude-opus-4-6", 200_000_u64, 128_000_u64),
        ("claude-sonnet-4-6", 200_000_u64, 128_000_u64),
        ("claude-haiku-4-5", 200_000_u64, 64_000_u64),
    ] {
        let parsed: Model = model_name.parse().expect("valid claude model");
        let actual_window = if mutation == WireParityMutation::CodexAnthropicWindowDrift {
            272_000
        } else {
            ModelConfig::for_sim(parsed).context_window_tokens
        };
        if actual_window != expected_window {
            return Err(format!(
                "codex ModelConfig window drift for {model_name}: got {actual_window}, expected {expected_window}"
            ));
        }
        let sample = json!({
            "model": model_name,
            "instructions": "sys",
            "input": [{"type": "message", "role": "user", "content": "hi"}]
        })
        .to_string();
        let (body, _, _) = anthropic::translate_request(&sample, false)
            .map_err(|error| format!("anthropic translate failed for {model_name}: {error}"))?;
        let parsed_body: Value = serde_json::from_str(&body).expect("anthropic body json");
        if parsed_body["max_tokens"].as_u64() != Some(expected_max_tokens) {
            return Err(format!(
                "codex anthropic max_tokens drift for {model_name}: got {:?}, expected {expected_max_tokens}",
                parsed_body["max_tokens"]
            ));
        }
    }

    let anth_normal_req = json!({
        "model": "claude-opus-5-5",
        "instructions": "sys",
        "reasoning": { "effort": "max" },
        "tools": [{ "type": "function", "name": "exec_command", "description": "run", "parameters": {"type": "object"} }],
        "input": [{ "type": "message", "role": "user", "content": "hi" }]
    })
    .to_string();
    let anth_local_req = json!({
        "model": "claude-opus-5-5",
        "instructions": "sys",
        "reasoning": { "effort": "max" },
        "tools": [{ "type": "function", "name": "exec_command", "description": "run", "parameters": {"type": "object"} }],
        "input": [
            { "type": "message", "role": "user", "content": "hi" },
            { "type": "message", "role": "user", "content": [{ "type": "input_text", "text": compaction::SUMMARIZATION_PROMPT }] }
        ]
    })
    .to_string();
    let anth_trigger_req = json!({
        "model": "claude-opus-5-5",
        "instructions": "sys",
        "reasoning": { "effort": "max" },
        "tools": [{ "type": "function", "name": "exec_command", "description": "run", "parameters": {"type": "object"} }],
        "input": [
            { "type": "message", "role": "user", "content": "hi" },
            { "type": "compaction_trigger" }
        ]
    })
    .to_string();
    let (n_body, _, _) = anthropic::translate_request(&anth_normal_req, false)
        .map_err(|error| format!("anthropic normal failed: {error}"))?;
    let (l_body, _, _) = anthropic::translate_request(&anth_local_req, false)
        .map_err(|error| format!("anthropic local compact failed: {error}"))?;
    let (t_body, _, _) = anthropic::translate_request(&anth_trigger_req, false)
        .map_err(|error| format!("anthropic trigger compact failed: {error}"))?;
    let n_json: Value = serde_json::from_str(&n_body).expect("normal json");
    let mut l_json: Value = serde_json::from_str(&l_body).expect("local compact json");
    let t_json: Value = serde_json::from_str(&t_body).expect("trigger compact json");
    if mutation == WireParityMutation::CodexAnthropicCompactionCacheBust {
        l_json.as_object_mut().expect("object").remove("tools");
    }
    if l_json["system"] != n_json["system"]
        || l_json["tools"] != n_json["tools"]
        || l_json["thinking"] != n_json["thinking"]
        || l_json["tool_choice"] != json!({ "type": "none" })
        || t_json["system"] != n_json["system"]
        || t_json["tools"] != n_json["tools"]
        || t_json["thinking"] != n_json["thinking"]
        || t_json["tool_choice"] != json!({ "type": "none" })
    {
        return Err(
            "codex anthropic compaction busted prompt cache prefix or omitted tool_choice=none"
                .to_owned(),
        );
    }
    if matches!(
        compaction::trigger_for("claude-opus-5-5"),
        ResponseItem::CompactionTrigger { .. }
    ) || !matches!(
        compaction::trigger_for("gpt-6.2-sol"),
        ResponseItem::CompactionTrigger { .. }
    ) {
        return Err("codex compaction::trigger_for selected wrong trigger for model".to_owned());
    }
    let lc_cfg = ModelConfig::for_sim(claude_model);
    let lc_prefix = shared_request_prefix("lc-key", parity_tools, "sys")
        .map_err(|error| format!("lc prefix failed: {error}"))?;
    let lc_profile = RequestProfile::new("sim-lc", "lc-key", lc_prefix);
    let lc_hist = [ResponseItem::message(
        MessageRole::User,
        [ContentItem::input_text("hi")],
    )];
    let lc_input = ResponsesInput::new(lc_profile.prefix(), &lc_hist, None);
    let lc_normal = render_json_for_sim(&lc_cfg, claude_model, lc_input, None, &lc_profile)
        .map_err(|error| format!("lc normal render failed: {error}"))?;
    let lc_compact =
        render_local_compaction_json_for_sim(&lc_cfg, claude_model, lc_input, &lc_profile)
            .map_err(|error| format!("lc compact render failed: {error}"))?;
    if lc_compact["tools"] != lc_normal["tools"] || lc_compact["tool_choice"] != json!("none") {
        return Err(
            "codex local compaction stripped top-level tools instead of setting tool_choice=none"
                .to_owned(),
        );
    }

    let ws_lite_headers =
        socket_headers_for_sim(true).map_err(|error| format!("ws lite headers failed: {error}"))?;
    let mut ws_non_lite_headers = socket_headers_for_sim(false)
        .map_err(|error| format!("ws non-lite headers failed: {error}"))?;
    if mutation == WireParityMutation::CodexWsNonLiteHeaderLeak {
        ws_non_lite_headers.insert(
            "x-codex-beta-features",
            nanocode_http::types::header::HeaderValue::from_static("remote_compaction_v2"),
        );
    }
    if ws_lite_headers
        .get("x-openai-internal-codex-responses-lite")
        .and_then(|value| value.to_str().ok())
        != Some("true")
        || ws_lite_headers
            .get("x-codex-beta-features")
            .and_then(|value| value.to_str().ok())
            != Some("remote_compaction_v2")
    {
        return Err(
            "codex lite websocket headers missing responses-lite or remote_compaction_v2"
                .to_owned(),
        );
    }
    if ws_non_lite_headers
        .get("x-openai-internal-codex-responses-lite")
        .is_some()
        || ws_non_lite_headers.get("x-codex-beta-features").is_some()
    {
        return Err(
            "codex non-lite websocket headers leaked responses-lite or remote_compaction_v2"
                .to_owned(),
        );
    }

    stats.prefix_checks += 11;
    *digest = fnv(
        *digest,
        &(coalesced.as_secs() ^ u64::from(max_attempts)).to_le_bytes(),
    );
    Ok(())
}
