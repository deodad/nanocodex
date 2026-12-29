#!/usr/bin/env bash
set -u
here=$(cd "$(dirname "$0")" && pwd)
if [ -f "$here/results.jsonl" ]; then
  root=${NANOCODE_CFO_ROOT:-$here}
else
  root=${NANOCODE_CFO_ROOT:-$HOME/nanocode-cfo}
fi
remote=${NANOCODE_CFO_REMOTE:-https://github.com/nanocodexyz/nanocode}
branch=${NANOCODE_CFO_BRANCH:-master}
budget_secs=${NANOCODE_CFO_BUDGET_SECS:-3600}
refresh_secs=${NANOCODE_CFO_REFRESH_SECS:-300}
job_secs_target=${NANOCODE_CFO_JOB_SECS:-60}
job_secs_max=${NANOCODE_CFO_TIMEOUT_SECS:-1800}
fuzz_cpus=${NANOCODE_CFO_FUZZ_CPUS:-20-31}
build_cpus=${NANOCODE_CFO_BUILD_CPUS:-16-19}
build_jobs=${NANOCODE_CFO_BUILD_JOBS:-4}
db_remote=${NANOCODE_CFO_DB:-https://github.com/gakonst/nanocode-cfo-db}
host=${NANOCODE_CFO_HOST:-$(hostname -s)}
triage_secs=${NANOCODE_CFO_TRIAGE_SECS:-600}
canary_seeds=${NANOCODE_CFO_CANARY_SEEDS:-400}
memory_max=${NANOCODE_CFO_MEMORY_MAX:-32G}
commits_kept=32
failures_kept=4
upload_tries=32
log_bytes_max=$(( 4 << 20 ))
log_days=7
results_bytes_max=$(( 1 << 30 ))
triage_window_bytes=$(( 64 << 20 ))
upload_first_bytes=$(( 64 << 20 ))
failing_shown=3
message_chars=240
batch_first=20
seeds_min=1
seeds_max=1000000
seed_mask=$(( (1 << 62) - 1 ))
cpu_count() {
  local total=0 part
  for part in $(echo "$1" | tr ',' ' '); do
    total=$(( total + ${part#*-} - ${part%-*} + 1 ))
  done
  echo "$total"
}
workers=${NANOCODE_CFO_WORKERS:-$(cpu_count "$fuzz_cpus")}
results=$root/results.jsonl
logs=$root/failures
default_table='
16 agents pass --scenario agents
4 agents_twice pass --scenario agents --twice
8 turns_gatelog pass --scenario turns --policy gatelog
2 turns_gatelog_twice pass --scenario turns --policy gatelog --twice
2 turns_gatelog_calm pass --scenario turns --policy gatelog --calm
8 runtime_memory pass --scenario runtime --store memory
8 runtime_sql pass --scenario runtime --store sql
2 runtime_memory_twice pass --scenario runtime --store memory --twice
2 runtime_sql_twice pass --scenario runtime --store sql --twice
2 runtime_sql_calm pass --scenario runtime --store sql --calm
8 runtime_sql_http pass --scenario runtime --store sql --wire http
4 runtime_memory_http pass --scenario runtime --store memory --wire http
2 runtime_sql_http_twice pass --scenario runtime --store sql --wire http --twice
8 websocket pass --scenario websocket
2 websocket_twice pass --scenario websocket --twice
8 http_server pass --scenario http_server
2 http_server_twice pass --scenario http_server --twice
8 egress pass --scenario egress
2 egress_twice pass --scenario egress --twice
8 mpp pass --scenario mpp
2 mpp_twice pass --scenario mpp --twice
8 sync pass --scenario sync
8 log_query pass --scenario log_query
2 log_query_twice pass --scenario log_query --twice
1 canary_log_query_skip_exclusion canary --scenario log_query --mutation skip_exclusion
1 canary_log_query_drop_event canary --scenario log_query --mutation drop_event
1 canary_log_query_allow_write canary --scenario log_query --mutation allow_write
1 canary_log_query_deferred_dropped canary --scenario log_query --mutation deferred_dropped
1 canary_log_query_ambiguous_named canary --scenario log_query --mutation ambiguous_named
1 canary_log_query_existing_refused canary --scenario log_query --mutation existing_refused
1 canary_log_query_ties_unordered canary --scenario log_query --mutation ties_unordered
1 canary_log_query_window_gap canary --scenario log_query --mutation window_gap
1 canary_log_query_compaction_race canary --scenario log_query --mutation compaction_race
1 canary_log_query_replay_non_idempotent canary --scenario log_query --mutation replay_non_idempotent
1 canary_log_query_gate_cross_batch_state_lost canary --scenario log_query --mutation gate_cross_batch_state_lost
1 canary_log_query_gate_seq_unordered canary --scenario log_query --mutation gate_seq_unordered
1 canary_log_query_gate_chunk_unbounded canary --scenario log_query --mutation gate_chunk_unbounded
2 sync_twice pass --scenario sync --twice
8 streams pass --scenario streams
2 streams_twice pass --scenario streams --twice
1 canary_streams_drop_pipe_byte canary --scenario streams --mutation drop_pipe_byte
1 canary_streams_early_eof canary --scenario streams --mutation early_eof
1 canary_streams_skip_wake canary --scenario streams --mutation skip_wake
1 canary_streams_drop_spawned canary --scenario streams --mutation drop_spawned
1 canary_streams_corrupt_tls_byte canary --scenario streams --mutation corrupt_tls_byte
1 canary_streams_tls12_without_ed25519 canary --scenario streams --mutation tls12_without_ed25519
1 canary_streams_tls_write_after_error canary --scenario streams --mutation tls_write_after_error
1 canary_streams_tls_cache_by_capacity canary --scenario streams --mutation tls_cache_by_capacity
1 canary_streams_tls_encrypted_ccs canary --scenario streams --mutation tls_encrypted_ccs
1 canary_streams_tls_late_key_update canary --scenario streams --mutation tls_late_key_update
1 canary_durable_seq_before_commit canary --scenario turns --mutation durable_seq_before_commit
1 canary_finish_before_row canary --scenario turns --mutation finish_before_row
1 canary_gate_releases_early canary --scenario turns --mutation gate_releases_early
1 canary_idempotent_reported_unknown canary --scenario turns --mutation idempotent_reported_unknown
1 canary_recovery_skips_clientless canary --scenario turns --mutation recovery_skips_clientless
1 canary_tick_not_atomic canary --scenario turns --mutation tick_not_atomic
1 canary_seal_skipped canary:250 --scenario turns --live-seqs floor --mutation seal_skipped
1 canary_http_reuse_dirty canary:100 --scenario runtime --store sql --wire http --mutation http-reuse-dirty
1 canary_http_no_read_timeout canary:200 --scenario runtime --store sql --wire http --mutation http-no-read-timeout
1 canary_tool_result_twice canary:40 --scenario runtime --store sql --wire http --mutation tool-result-twice
1 canary_http_coding_passthrough canary:40 --scenario runtime --store sql --wire http --mutation http-coding-passthrough
1 canary_http_redirect_resets_headers canary:1000 --scenario runtime --store sql --wire http --mutation http-redirect-resets-headers
1 canary_drop_cancelled_prompt canary:100 --scenario runtime --mutation drop-cancelled-prompt
1 canary_runtime_prompt_unacked canary:16 --scenario runtime --store log --mutation prompt-unacked
1 canary_runtime_resumed_order_lost canary:100 --scenario runtime --store log --children remote --mutation resumed-order-lost
1 canary_runtime_close_by_prompt canary:512 --scenario runtime --store log --children remote --mutation close-by-prompt
1 canary_websocket_corrupt_payload canary --scenario websocket --mutation corrupt_payload
1 canary_websocket_drop_client_byte canary --scenario websocket --mutation drop_client_byte
1 canary_websocket_hold_eof canary --scenario websocket --mutation hold_eof
1 canary_http_server_corrupt_response_byte canary --scenario http_server --mutation corrupt_response_byte
1 canary_http_server_drop_request_byte canary --scenario http_server --mutation drop_request_byte
8 alloc pass --scenario alloc
2 alloc_twice pass --scenario alloc --twice
1 canary_alloc_overstate_size canary --scenario alloc --mutation overstate_size
1 canary_alloc_forget_free canary --scenario alloc --mutation forget_free
1 canary_alloc_scribble canary --scenario alloc --mutation scribble
1 canary_egress_widen_allowlist canary --scenario egress --mutation widen_allowlist
1 canary_egress_corrupt_tunnel_byte canary --scenario egress --mutation corrupt_tunnel_byte
1 canary_mpp_drop_abandon canary --scenario mpp --mutation drop_abandon
1 canary_mpp_receipt_on_refusal canary --scenario mpp --mutation receipt_on_refusal
1 canary_mpp_spent_save_regresses canary --scenario mpp --mutation spent_save_regresses
1 canary_mpp_reserve_skips_compare canary --scenario mpp --mutation reserve_skips_compare
1 canary_mpp_skip_offer_fallback canary --scenario mpp --mutation skip_offer_fallback
1 canary_mpp_deposit_ignores_cap canary --scenario mpp --mutation deposit_ignores_cap
1 canary_mpp_spend_books_quoted canary --scenario mpp --mutation spend_books_quoted
1 canary_mpp_refresh_picks_first_offer canary --scenario mpp --mutation refresh_picks_first_offer
1 canary_mpp_invalid_receipt_commits canary --scenario mpp --mutation invalid_receipt_commits
1 canary_mpp_identity_needs_header canary --scenario mpp --mutation identity_needs_header
1 canary_mpp_identity_trusts_listed_only canary --scenario mpp --mutation identity_trusts_listed_only
1 canary_sync_skip_notify canary --scenario sync --mutation skip_notify
1 canary_sync_leak_permit canary --scenario sync --mutation leak_permit
1 canary_sync_reverse_queue canary --scenario sync --mutation reverse_queue
1 canary_sync_resend canary --scenario sync --mutation resend
1 canary_sync_shrink_capacity canary --scenario sync --mutation shrink_capacity
1 canary_sync_watch_rewind canary --scenario sync --mutation watch_rewind
1 canary_sync_broadcast_extra canary --scenario sync --mutation broadcast_extra
1 canary_sync_ring_off_by_one canary --scenario sync --mutation ring_off_by_one
1 canary_sync_fill_keeps_abandoned canary --scenario sync --mutation fill_keeps_abandoned
1 canary_sync_acquire_ignores_deadline canary --scenario sync --mutation acquire_ignores_deadline
# turns_turnlog_events: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# turns_turnlog_snapshots: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# turns_turnlog_takeover: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# turns_turnlog_chain_bytes_snapshots: TurnLog-only (--policy turnlog); GateLog is the only durability design.
4 runtime_sql_remote pass --scenario runtime --store sql --children remote
1 runtime_sql_remote_twice pass --scenario runtime --store sql --children remote --twice
8 executor pass --scenario executor
2 executor_twice pass --scenario executor --twice
8 capture pass --scenario capture
2 capture_twice pass --scenario capture --twice
1 shell_stop pass --scenario shell_stop
1 canary_shell_stop_credits_attempt canary --scenario shell_stop --mutation credit_attempt
1 shell_memory pass --scenario shell_memory
1 canary_shell_memory_own_budget canary --scenario shell_memory --mutation own_budget
# archive_drops_events: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# snapshot_kept: TurnLog-only (--policy turnlog); GateLog is the only durability design.
1 canary_hedge_unmarked canary:200 --scenario runtime --mutation hedge-unmarked
1 canary_http_real_elapsed canary:40 --scenario runtime --store sql --wire http --twice --mutation http-real-elapsed
1 canary_child_acks_early canary:1000 --scenario runtime --children remote --mutation child-acks-early
1 canary_child_adopts_turn canary:400 --scenario runtime --children remote --mutation child-adopts-turn
1 canary_cross_family_stays_native canary:100 --scenario runtime --children remote --mutation cross-family-stays-native
4 runtime_log pass --scenario runtime --store log
1 runtime_log_pinned_lost_snapshot_answer pass --scenario runtime --store log --seed 48
4 runtime_log_board pass --scenario runtime --store log --subagents-board
1 runtime_board_pinned_claim_terminal pass --scenario runtime --subagents-board --seed 1795172135120000028
1 runtime_log_board_pinned_wake_crash pass --scenario runtime --store log --subagents-board --seed 112
1 runtime_sql_remote_pinned_close_message pass --scenario runtime --store sql --children remote --seed 559288643416904524
1 runtime_sql_remote_pinned_close_cancel pass --scenario runtime --store sql --children remote --seed 557886671430719270
1 runtime_sql_remote_pinned_close_start pass --scenario runtime --store sql --children remote --seed 7300000000000016081
4 agents_board pass --scenario agents --subagents-board
1 canary_coordinator_forgets_spawns canary:200 --scenario runtime --children remote --mutation coordinator-forgets-spawns
1 canary_reopen_forgets_agents canary:100 --scenario runtime --store log --subagents-board --mutation reopen-forgets-agents
1 canary_board_failures_unread canary:100 --scenario agents --subagents-board --mutation board_failures_unread
1 canary_child_forgets_notice canary:100 --scenario runtime --children remote --mutation child-forgets-notice
1 canary_child_conversation_claimed canary:300 --scenario runtime --store sql --children remote --mutation child-conversation-claimed
1 canary_child_respawns_fresh canary:400 --scenario runtime --children remote --mutation child-respawns-fresh
1 canary_child_resume_messaged canary:16 --scenario runtime --store sql --children remote --mutation child-resume-messaged
1 canary_child_delivery_fresh canary:1000 --scenario runtime --children remote --mutation child-delivery-fresh
1 runtime_sql_remote_cancel_unsent pass:16 --scenario runtime --store sql --children remote --child-cancel-unsent-once
1 canary_child_cancel_unretried canary:16:16 --scenario runtime --store sql --children remote --child-cancel-unsent-once --mutation child-cancel-unretried
4 runtime_log_remote pass --scenario runtime --store log --children remote
1 runtime_log_remote_usage pass --scenario runtime --store log --children remote --calm --seed 5
1 canary_child_usage_dropped canary:16 --scenario runtime --store log --children remote --calm --mutation child-usage-dropped
1 canary_child_tree_unreopened canary:100 --scenario runtime --store log --children remote --mutation child-tree-unreopened
1 canary_child_remote_calls_unlogged canary:100 --scenario runtime --store log --children remote --mutation child-remote-calls-unlogged
1 canary_child_remote_calls_unread canary:100 --scenario runtime --store log --children remote --mutation child-remote-calls-unread
1 canary_child_remote_sends_unlogged canary:200 --scenario runtime --store log --children remote --mutation child-remote-sends-unlogged
1 canary_child_queued_spawn_unlogged canary:100 --scenario runtime --store log --children remote --mutation child-queued-spawn-unlogged
1 canary_child_settle_unlogged canary:100 --scenario runtime --store log --children remote --mutation child-settle-unlogged
1 canary_child_dispatch_unlogged canary:400 --scenario runtime --store log --children remote --mutation child-dispatch-unlogged
1 canary_child_drop_unlogged canary:400 --scenario runtime --store log --children remote --mutation child-drop-unlogged
1 canary_child_cut_rerun canary:400 --scenario runtime --store log --children remote --mutation child-cut-rerun
1 canary_child_cut_unlogged canary:400 --scenario runtime --store log --children remote --mutation child-cut-unlogged
1 canary_child_reattach_always canary:400 --scenario runtime --store log --children remote --mutation child-reattach-always
1 canary_child_reattach_ignored canary:400 --scenario runtime --store log --children remote --mutation child-reattach-ignored
1 canary_child_last_output_dropped canary:1024 --scenario runtime --store log --children remote --mutation child-last-output-dropped
# child-settles-lazily: OneLog-only: turned off settle_durably, which only the OneLog and OneLog thread-scope stores have; remote children run on the gate log since a25c776b1.
4 workspace_host pass --scenario workspace_host
1 canary_workspace_host_hand_environment_ignored canary:8 --scenario workspace_host --mutation hand_environment_ignored
1 canary_workspace_host_shell_environment_dropped canary:8 --scenario workspace_host --mutation shell_environment_dropped
1 canary_workspace_host_read_pdf_dropped canary:8 --scenario workspace_host --mutation read_pdf_dropped
1 canary_workspace_host_view_pdf_decoded canary:8 --scenario workspace_host --mutation view_pdf_decoded
8 workspace_stack pass --scenario workspace_stack
2 workspace_stack_twice pass --scenario workspace_stack --twice
1 canary_workspace_stack_torn_commit canary:200 --scenario workspace_stack --mutation torn_commit
1 canary_workspace_stack_visible_before_commit canary:200 --scenario workspace_stack --mutation visible_before_commit
1 canary_workspace_stack_answers_now canary:200 --scenario workspace_stack --mutation answers_now
1 canary_workspace_stack_has_nothing canary:200 --scenario workspace_stack --mutation has_nothing
1 canary_workspace_stack_has_everything canary:200 --scenario workspace_stack --mutation has_everything
1 canary_workspace_stack_auto_off canary:200 --scenario workspace_stack --mutation auto_off
4 git_remote pass --scenario git_remote
1 git_remote_twice pass --scenario git_remote --twice
1 canary_git_remote_stores_secret canary:200 --scenario git_remote --mutation stores_secret
1 canary_git_remote_updates_ref_on_bad_pack canary:200 --scenario git_remote --mutation updates_ref_on_bad_pack
1 canary_git_remote_server_drops_object canary:200 --scenario git_remote --mutation server_drops_object
1 canary_git_remote_server_keeps_ref canary:200 --scenario git_remote --mutation server_keeps_ref
1 canary_git_remote_stale_tracking canary:200 --scenario git_remote --mutation stale_tracking
1 canary_git_remote_push_wrong_base canary:200 --scenario git_remote --mutation push_wrong_base
1 canary_git_remote_forgets_shallow canary:200 --scenario git_remote --mutation forgets_shallow
1 canary_git_remote_keeps_pruned canary:200 --scenario git_remote --mutation keeps_pruned
1 canary_git_remote_forces_refspec canary:200 --scenario git_remote --mutation forces_refspec
1 canary_git_remote_reverts_upstream canary:200 --scenario git_remote --mutation reverts_upstream
4 workspace_crash pass --scenario workspace_crash
1 workspace_crash_twice pass --scenario workspace_crash --twice
1 canary_workspace_crash_torn_commit canary:200 --scenario workspace_crash --mutation torn_commit
1 canary_workspace_crash_backend_failure_acked canary:200 --scenario workspace_crash --mutation backend_failure_acked
1 canary_workspace_crash_visible_before_commit canary:200 --scenario workspace_crash --mutation visible_before_commit
1 canary_workspace_crash_lost_update canary:200 --scenario workspace_crash --mutation lost_update
1 canary_workspace_crash_stale_retry_overwrites canary:200 --scenario workspace_crash --mutation stale_retry_overwrites
1 canary_workspace_crash_stale_surfaces canary:200 --scenario workspace_crash --mutation stale_surfaces
1 canary_workspace_crash_seq_rename_copies canary:200 --scenario workspace_crash --mutation seq_rename_copies
1 canary_workspace_crash_held_redirect_appends canary:200 --scenario workspace_crash --mutation held_redirect_appends
8 workspace_sql pass --scenario workspace_sql
1 canary_workspace_sql_stale_read_skips_reload canary:400 --scenario workspace_sql --mutation stale_read_skips_reload
1 canary_workspace_sql_sweep_ignores_refs canary:200 --scenario workspace_sql --mutation sweep_ignores_refs
1 canary_workspace_sql_open_migrates canary:8 --scenario workspace_sql --mutation open_migrates
1 canary_executor_skip_abort canary --scenario executor --mutation skip_abort
1 canary_executor_leak_cancelled canary --scenario executor --mutation leak_cancelled
1 canary_executor_uncounted_polls canary:100 --scenario executor --mutation uncounted_polls
1 canary_executor_unchecked_drive canary:40 --scenario executor --mutation unchecked_drive
1 canary_executor_stale_waiters canary:100:21 --scenario executor --mutation stale_waiters
1 canary_executor_strands_refused canary --scenario executor --mutation strands_refused
1 canary_executor_refuses_served canary --scenario executor --mutation refuses_served
1 canary_executor_unchained_search canary:40 --scenario executor --mutation unchained_search
1 canary_executor_stray_wake canary:1 --scenario executor --mutation stray_wake
1 canary_executor_foreign_drive canary:40 --scenario executor --mutation foreign_drive
1 canary_executor_unroused canary:40 --scenario executor --mutation unroused
1 canary_executor_strands_blocked canary:40 --scenario executor --mutation strands_blocked
2 cost pass --scenario cost
1 canary_cost_cache_counted_twice canary:8 --scenario cost --mutation cache_counted_twice
8 board pass --scenario board
2 board_twice pass --scenario board --twice
1 board_pinned_squatted_ids pass --scenario board --seed 1795147396000000556
1 board_pinned_join_root pass --scenario board --seed 1208986242872782921
1 board_pinned_watch_drain pass --scenario board --seed 95701
1 board_shards_pinned_short_lease pass --scenario board_shards --seed 156486433204944099
1 board_shards_pinned_checkpoint_host pass --scenario board_shards --seed 42004
1 canary_rate_limit_counts_attempt canary:100 --scenario board_sync --mutation rate_limit_counts_attempt
1 canary_split_drops_break canary:20 --scenario board_sync --mutation split_drops_break
1 canary_split_ignores_message_limit canary:20 --scenario board_sync --mutation split_ignores_message_limit
1 board_shards_pinned_lapse_budget pass --scenario board_shards --seed 1795200002000022054
4 board_steer pass --scenario board_steer
2 board_steer_twice pass --scenario board_steer --twice
1 canary_board_steer_lost_on_move canary:40 --scenario board_steer --mutation steer_lost_on_move
4 acp pass --scenario acp
1 acp_twice pass --scenario acp --twice
1 canary_acp_pre_init_allowed canary:8 --scenario acp --mutation pre_init_allowed
1 canary_acp_replays_interrupted_on_load canary:8 --scenario acp --mutation replays_interrupted_on_load
1 canary_acp_drops_cancelled_stop_reason canary:8 --scenario acp --mutation drops_cancelled_stop_reason
1 canary_acp_drops_unknown_session_code canary:8 --scenario acp --mutation drops_unknown_session_code
1 canary_acp_shares_gate_facts_across_hosts canary:8 --scenario acp --mutation shares_gate_facts_across_hosts
1 canary_acp_advertises_fixed_model_mutable canary:8 --scenario acp --mutation advertises_fixed_model_mutable
1 canary_acp_exposes_nested_code_cell canary:8 --scenario acp --mutation exposes_nested_code_cell
1 canary_acp_drops_command_terminal_meta canary:8 --scenario acp --mutation drops_command_terminal_meta
1 canary_acp_shows_failed_patch_diff canary:8 --scenario acp --mutation shows_failed_patch_diff
1 canary_acp_marks_non_zero_exit_completed canary:8 --scenario acp --mutation marks_non_zero_exit_completed
1 canary_board_steer_redelivered_after_heed canary:40 --scenario board_steer --mutation steer_redelivered_after_heed
1 canary_board_heed_from_stale_claim canary:40 --scenario board_steer --mutation heed_from_stale_claim
1 canary_board_leases_never_expire canary:50 --scenario board --mutation leases_never_expire
1 canary_board_move_allows_cycle canary:400 --scenario board --mutation move_allows_cycle
1 canary_board_unschedule_ignored canary:20 --scenario board --mutation unschedule_ignored
1 canary_board_checkpoint_version_ignored canary:20 --scenario board --mutation checkpoint_version_ignored
1 canary_board_checkpoint_tail_unchecked canary:20 --scenario board --mutation checkpoint_tail_unchecked
1 canary_board_checkpoint_ahead canary:20 --scenario board --mutation checkpoint_ahead
1 canary_board_checkpoint_every_fixed canary:50 --scenario board --mutation checkpoint_every_fixed
1 canary_board_eviction_differs_by_replica canary:50 --scenario board --mutation eviction_differs_by_replica
1 canary_board_events_uncapped canary:50 --scenario board --mutation events_uncapped
1 canary_board_gone_unbounded canary:50 --scenario board --mutation gone_unbounded
1 canary_board_text_limit_ignored canary:20 --scenario board --mutation text_limit_ignored
1 canary_board_text_limit_unmanaged canary:20 --scenario board --mutation text_limit_unmanaged
1 canary_board_text_limit_off_by_one canary:20 --scenario board --mutation text_limit_off_by_one
1 canary_board_text_limit_stuck canary:20 --scenario board --mutation text_limit_stuck
1 canary_board_row_bound_ignored canary:20 --scenario board --mutation row_bound_ignored
1 canary_board_json_snapshot_drops_entries canary:20 --scenario board --mutation json_snapshot_drops_entries
1 canary_board_steer_by_claim_follows canary:40 --scenario board_steer --mutation steer_by_claim_follows
1 canary_board_steer_to_terminal canary:40 --scenario board_steer --mutation steer_to_terminal
1 canary_board_finish_ignores_steers canary:40 --scenario board_steer --mutation finish_ignores_steers
1 canary_board_steer_kept_on_cancel canary:40 --scenario board_steer --mutation steer_kept_on_cancel
1 canary_board_step_takes_steers_twice canary:40 --scenario board_steer --mutation step_takes_steers_twice
1 canary_board_step_heeds_unseen_steers canary:40 --scenario board_steer --mutation step_heeds_unseen_steers
4 steer_carry pass:8:8:240 --scenario steer_carry
2 steer_carry_twice pass:8:8:240 --scenario steer_carry --twice
1 canary_steer_carry_as_text canary:40 --scenario steer_carry --mutation carry_steer_as_text
1 canary_steer_carry_ignores_earlier_read canary:40 --scenario steer_carry --mutation carry_ignores_earlier_read
1 canary_steer_carry_ignores_pruned_receipts canary:40 --scenario steer_carry --mutation carry_ignores_pruned_receipts
1 canary_steer_carry_codex_extract_unshifted canary:20 --scenario steer_carry --mutation codex_extract_unshifted
2 steer_carry_codex_turns pass --scenario steer_carry --codex-turns
1 canary_write_set_sqlite_template_dict_unshipped canary:16 --scenario write_set --subject sqlite --mutation template_dict_unshipped
1 canary_write_set_sqlite_spill_unprobed canary:32 --scenario write_set --subject sqlite --mutation spill_unprobed
1 canary_steer_carry_codex_turn_envelope_dropped canary:20 --scenario steer_carry --codex-turns --mutation codex_turn_envelope_dropped
1 canary_steer_carry_gate_dropped canary:8 --scenario steer_carry --mutation carry_gate_dropped
1 canary_runtime_gates_unhooked canary:4 --scenario steer_carry --mutation runtime_gates_unhooked
1 canary_runtime_effects_ungated canary:4 --scenario steer_carry --mutation runtime_effects_ungated
1 canary_runtime_extract_unbound canary:4 --scenario steer_carry --mutation runtime_extract_unbound
1 canary_runtime_routed_unhooked canary:4 --scenario steer_carry --mutation runtime_routed_unhooked
1 canary_runtime_resumed_unhooked canary:4 --scenario steer_carry --mutation runtime_resumed_unhooked
1 canary_runtime_dropped_unfinished canary:4 --scenario steer_carry --mutation runtime_dropped_unfinished
1 canary_steer_waits_round canary:8 --scenario steer_carry --mutation steer_waits_round
1 canary_steer_carry_pass_end_skips_steer_read canary:8 --scenario steer_carry --mutation pass_end_skips_steer_read
1 canary_codex_sampling_steer_preempts_cell canary:8 --scenario steer_carry --mutation codex_sampling_steer_preempts_cell
1 canary_codex_tool_steer_waits canary:8 --scenario steer_carry --mutation codex_tool_steer_waits
1 canary_codex_facts_resume_executes canary:16 --scenario steer_carry --mutation codex_facts_resume_executes
1 canary_codex_facts_turn_unseeded canary:16 --scenario steer_carry --mutation codex_facts_turn_unseeded
1 canary_codex_compaction_unclassified canary:16 --scenario steer_carry --mutation codex_compaction_unclassified
1 canary_codex_compaction_turn_uncounted canary:16 --scenario steer_carry --mutation codex_compaction_turn_uncounted
1 canary_codex_settings_unrestored canary:16 --scenario steer_carry --mutation codex_settings_unrestored
1 canary_codex_folded_settings_override canary:16 --scenario steer_carry --mutation codex_folded_settings_override
1 canary_codex_facts_steer_receipts_unsupported canary:16 --scenario steer_carry --mutation codex_facts_steer_receipts_unsupported
1 canary_codex_facts_steer_unwritten canary:16 --scenario steer_carry --mutation codex_facts_steer_unwritten
1 canary_codex_facts_steer_fold_ignored canary:16 --scenario steer_carry --mutation codex_facts_steer_fold_ignored
1 canary_codex_facts_placed_steer_carried canary:16 --scenario steer_carry --mutation codex_facts_placed_steer_carried
1 canary_claude_facts_steer_unwritten canary:16 --scenario steer_carry --mutation claude_facts_steer_unwritten
1 canary_claude_facts_steer_fold_ignored canary:16 --scenario steer_carry --mutation claude_facts_steer_fold_ignored
1 canary_claude_facts_placed_steer_carried canary:16 --scenario steer_carry --mutation claude_facts_placed_steer_carried
1 canary_claude_facts_steers_unconsumed canary:16 --scenario steer_carry --mutation claude_facts_steers_unconsumed
1 canary_claude_facts_redispatches canary:16 --scenario steer_carry --mutation claude_facts_redispatches
1 canary_steer_carry_gates_seen_ignored canary:16 --scenario steer_carry --mutation gates_seen_ignored
1 canary_steer_carry_gates_rebuild_unbased canary:16 --scenario steer_carry --mutation gates_rebuild_unbased
1 canary_steer_carry_gates_compaction_buffered canary:16 --scenario steer_carry --mutation gates_compaction_buffered
1 canary_steer_carry_gates_native_result_dropped canary:16 --scenario steer_carry --mutation gates_native_result_dropped
1 canary_steer_carry_gates_native_uses_unreconciled canary:16 --scenario steer_carry --mutation gates_native_uses_unreconciled
1 canary_steer_carry_gates_tool_table_dropped canary:8 --scenario steer_carry --mutation gates_tool_table_dropped
1 canary_steer_carry_gates_cells_unreplayed canary:4 --scenario steer_carry --mutation gates_cells_unreplayed
1 canary_steer_carry_gates_cells_redispatched canary:4 --scenario steer_carry --mutation gates_cells_redispatched
1 canary_steer_carry_gates_steer_read_from_operations canary:4 --scenario steer_carry --mutation gates_steer_read_from_operations
1 canary_steer_carry_gates_history_pending_steers_shown canary:4 --scenario steer_carry --policy gatelog --mutation gates_history_pending_steers_shown
1 canary_steer_carry_gates_turn_output_skipped canary:4 --scenario steer_carry --mutation gates_turn_output_skipped
1 canary_steer_carry_gates_cancel_leaves_executing canary:4 --scenario steer_carry --mutation gates_cancel_leaves_executing
1 canary_steer_carry_gates_rendered_leaves_executing canary:4 --scenario steer_carry --mutation gates_rendered_leaves_executing
1 canary_claude_cancel_leaves_tool_unsettled canary:4 --scenario steer_carry --mutation claude_cancel_leaves_tool_unsettled
1 canary_claude_compaction_skipped_on_resume canary:4 --scenario steer_carry --mutation claude_compaction_skipped_on_resume
1 canary_codex_cancel_leaves_tool_unsettled canary:4 --scenario steer_carry --mutation codex_cancel_leaves_tool_unsettled
1 canary_claude_facts_stale_fold_kept canary:16 --scenario steer_carry --mutation claude_facts_stale_fold_kept
1 canary_claude_max_tokens_keeps_thinking canary:8 --scenario steer_carry --mutation claude_max_tokens_keeps_thinking
1 canary_claude_prompt_image_unbounded canary:4 --scenario steer_carry --mutation claude_prompt_image_unbounded
1 canary_codex_facts_stale_fold_kept canary:16 --scenario steer_carry --mutation codex_facts_stale_fold_kept
1 canary_codex_continuation_unrestored canary:16 --scenario steer_carry --mutation codex_continuation_unrestored
1 canary_codex_result_untruncated canary:16 --scenario steer_carry --mutation codex_result_untruncated
1 canary_codex_facts_redispatches canary:16 --scenario steer_carry --mutation codex_facts_redispatches
1 canary_codex_facts_round_unreplayed canary:16 --scenario steer_carry --mutation codex_facts_round_unreplayed
1 canary_call_billing_replayed canary:8 --scenario steer_carry --mutation call_billing_replayed
1 canary_antigravity_facts_resume_executes canary:16 --scenario steer_carry --mutation antigravity_facts_resume_executes
1 canary_antigravity_facts_turn_unseeded canary:16 --scenario steer_carry --mutation antigravity_facts_turn_unseeded
1 canary_antigravity_facts_redispatches canary:16 --scenario steer_carry --mutation antigravity_facts_redispatches
1 canary_antigravity_facts_round_unreplayed canary:16 --scenario steer_carry --mutation antigravity_facts_round_unreplayed
1 canary_antigravity_facts_steer_unwritten canary:16 --scenario steer_carry --mutation antigravity_facts_steer_unwritten
1 canary_antigravity_facts_steer_fold_ignored canary:16 --scenario steer_carry --mutation antigravity_facts_steer_fold_ignored
1 canary_antigravity_folded_settings_override canary:16 --scenario steer_carry --mutation antigravity_folded_settings_override
1 canary_antigravity_facts_stale_fold_kept canary:16 --scenario steer_carry --mutation antigravity_facts_stale_fold_kept
4 steer_carry_gatelog pass --scenario steer_carry --policy gatelog
2 steer_carry_gatelog_twice pass --scenario steer_carry --policy gatelog --twice
4 request_close pass --scenario request_close
2 request_close_twice pass --scenario request_close --twice
1 canary_request_close_owned_request_held canary:8 --scenario request_close --mutation owned_request_held
1 canary_request_close_owned_cancel_closes canary:8 --scenario request_close --mutation owned_cancel_closes
1 canary_request_close_cancel_hold_kept canary:8 --scenario request_close --mutation subagents_cancel_hold_kept
1 canary_request_close_completion_usage_dropped canary:8 --scenario request_close --mutation completion_usage_dropped
1 canary_request_close_late_pass_replaces_answer canary:100 --scenario request_close --mutation late_pass_replaces_answer
1 request_close_pinned_wait_read_bravo pass --scenario request_close --seed 3
1 request_close_pinned_wait_read_alpha pass --scenario request_close --seed 8
1 canary_request_close_hold_subscribes_first canary:500 --scenario request_close --mutation hold_subscribes_first
1 canary_request_close_headless_hand_hold_ignores_steer canary:8 --scenario request_close --mutation headless_hand_hold_ignores_steer
1 canary_request_close_answers_unread canary:8 --scenario request_close --mutation gates_answers_unread
1 canary_request_close_unlogged_cancel_ignored canary:8 --scenario request_close --mutation unlogged_cancel_ignored
1 canary_request_close_resume_replays_active canary:8 --scenario request_close --mutation resume_replays_active
1 canary_request_close_cancel_mark_unread canary:8 --scenario request_close --mutation cancel_mark_unread
# blind_restart: gatelog unifies turn log and durable state; the split this mutation tests cannot occur.
# handoff_flush_skipped: turnlog::thread_scope_sim removed; no gatelog equivalent exists.
# session_reads_last_section: turnlog-only fold logic; gatelog does not use turnlog.
1 canary_host_interrupt_pending_wire_drops canary:8 --scenario host_interrupt --mutation pending_wire_drops
1 canary_host_interrupt_resumed_cache_ttl_upgraded canary:8 --scenario host_interrupt --mutation resumed_cache_ttl_upgraded
1 canary_host_interrupt_boundary_unpinned canary:8 --scenario host_interrupt --mutation boundary_unpinned
1 canary_host_interrupt_resumable_reread canary:8 --scenario host_interrupt --mutation resumable_reread
1 canary_host_interrupt_recovered_turns_dropped canary:8 --scenario host_interrupt --mutation recovered_turns_dropped
4 host_interrupt pass --scenario host_interrupt
2 host_interrupt_twice pass --scenario host_interrupt --twice
1 canary_host_interrupt_codex_identified_refused canary:8 --scenario host_interrupt --mutation codex_identified_refused
1 canary_host_interrupt_claude_identified_refused canary:8 --scenario host_interrupt --mutation claude_identified_refused
1 canary_host_interrupt_codex_nudge_reply_replaces canary:8 --scenario host_interrupt --mutation codex_nudge_reply_replaces
1 canary_host_interrupt_generation_eof_retried canary --scenario host_interrupt --mutation generation_eof_retried
1 canary_host_interrupt_generation_eof_before_selection canary --scenario host_interrupt --mutation generation_eof_before_selection
1 canary_host_interrupt_turn_rate_limit_unclassified canary --scenario host_interrupt --mutation turn_rate_limit_unclassified
1 canary_host_interrupt_antigravity_facts_journal_on_store canary:16 --scenario host_interrupt --mutation antigravity_facts_journal_on_store
1 canary_host_interrupt_antigravity_facts_resume_executes canary:16 --scenario host_interrupt --mutation antigravity_facts_resume_executes
1 canary_host_interrupt_gatelog_interrupt_ignored canary:8 --scenario host_interrupt --policy gatelog --mutation interrupt_ignored
1 canary_host_interrupt_gatelog_boundary_unpinned canary:8 --scenario host_interrupt --policy gatelog --mutation boundary_unpinned
1 canary_host_interrupt_gatelog_resumable_reread canary:8 --scenario host_interrupt --policy gatelog --mutation resumable_reread
1 canary_host_interrupt_gatelog_recovered_turns_dropped canary:8 --scenario host_interrupt --policy gatelog --mutation recovered_turns_dropped
1 canary_host_interrupt_gatelog_turns_unread canary:8 --scenario host_interrupt --policy gatelog --mutation gate_turns_unread
1 canary_host_interrupt_gatelog_takeover_unclaimed canary:8 --scenario host_interrupt --policy gatelog --mutation gates_takeover_unclaimed
1 canary_host_interrupt_fenced_log_reused canary:8 --scenario host_interrupt --mutation fenced_log_reused
1 canary_host_interrupt_resumed_before_close canary:8 --scenario host_interrupt --mutation resumed_before_close
1 canary_host_interrupt_sqlite_forgotten_gates_kept canary --scenario host_interrupt --mutation sqlite_forgotten_gates_kept
1 canary_host_interrupt_fork_turns_unhooked canary --scenario host_interrupt --mutation fork_turns_unhooked
1 canary_host_interrupt_submit_drops_pending_output canary:8 --scenario host_interrupt --mutation submit_drops_pending_output
4 antigravity_durable pass --scenario antigravity_durable
2 antigravity_durable_twice pass --scenario antigravity_durable --twice
1 canary_configured_providers_missing canary:8 --scenario antigravity_durable --mutation configured_providers_missing
1 canary_antigravity_moved_forgets_results canary:8 --scenario antigravity_durable --mutation antigravity_moved_forgets_results
1 canary_antigravity_revision_missing canary:8 --scenario antigravity_durable --mutation antigravity_revision_missing
1 canary_antigravity_host_context_missing canary:8 --scenario antigravity_durable --mutation antigravity_host_context_missing
1 canary_antigravity_steer_revision_ignored canary:8 --scenario antigravity_durable --mutation antigravity_steer_revision_ignored
1 canary_antigravity_revision_forgotten canary:8 --scenario antigravity_durable --mutation antigravity_revision_forgotten
1 canary_antigravity_origin_missing canary:8 --scenario antigravity_durable --mutation antigravity_origin_missing
1 canary_antigravity_compaction_origin_missing canary:8 --scenario antigravity_durable --mutation antigravity_compaction_origin_missing
1 canary_antigravity_compaction_streamed canary:8 --scenario antigravity_durable --mutation antigravity_compaction_streamed
1 canary_antigravity_replay_reruns canary:8 --scenario antigravity_durable --mutation antigravity_replay_reruns
1 canary_antigravity_close_ends_whole_shell canary:8 --scenario antigravity_durable --mutation antigravity_close_ends_whole_shell
1 canary_antigravity_close_forgets_late_command canary:8 --scenario antigravity_durable --mutation antigravity_close_forgets_late_command
1 canary_antigravity_failed_poll_releases canary:8 --scenario antigravity_durable --mutation antigravity_failed_poll_releases
1 canary_antigravity_close_keeps_polling canary:8 --scenario antigravity_durable --mutation antigravity_close_keeps_polling
1 canary_antigravity_owner_is_conversation canary:8 --scenario antigravity_durable --mutation antigravity_owner_is_conversation
1 canary_antigravity_output_kept canary:8 --scenario antigravity_durable --mutation antigravity_output_kept
1 canary_antigravity_log_rewritten canary:8 --scenario antigravity_durable --mutation antigravity_log_rewritten
1 canary_antigravity_priority_omitted canary:8 --scenario antigravity_durable --mutation antigravity_priority_omitted
1 canary_antigravity_xhigh_as_high canary:8 --scenario antigravity_durable --mutation antigravity_xhigh_as_high
1 canary_antigravity_harness_defaults_high canary:8 --scenario antigravity_durable --mutation antigravity_harness_defaults_high
1 canary_antigravity_gemini4_offers_none canary:8 --scenario antigravity_durable --mutation antigravity_gemini4_offers_none
1 canary_antigravity_gemini4_defaults_high canary:8 --scenario antigravity_durable --mutation antigravity_gemini4_defaults_high
1 canary_antigravity_ignore_workspace_override canary:8 --scenario antigravity_durable --mutation antigravity_ignore_workspace_override
1 canary_antigravity_ignore_placement_resolver canary:8 --scenario antigravity_durable --mutation antigravity_ignore_placement_resolver
1 canary_antigravity_fact_sync_skipped canary:8 --scenario antigravity_durable --mutation antigravity_fact_sync_skipped
1 canary_antigravity_steer_joins_responses canary:8 --scenario antigravity_durable --mutation antigravity_steer_joins_responses
1 canary_antigravity_direct_tools_ignored canary:8 --scenario antigravity_durable --mutation antigravity_direct_tools_ignored
1 canary_antigravity_notices_dropped canary:8 --scenario antigravity_durable --mutation antigravity_notices_dropped
1 canary_antigravity_nested_result_unparented canary:8 --scenario antigravity_durable --mutation antigravity_nested_result_unparented
1 canary_antigravity_busy_ignored canary:8 --scenario antigravity_durable --mutation antigravity_busy_ignored
1 canary_antigravity_default_tools_missing canary:8 --scenario antigravity_durable --mutation antigravity_default_tools_missing
1 canary_antigravity_web_search_uses_agent canary:8 --scenario antigravity_durable --mutation antigravity_web_search_uses_agent
1 canary_antigravity_close_skipped canary:8 --scenario antigravity_durable --mutation antigravity_close_skipped
1 canary_antigravity_steps_repeat canary:8 --scenario antigravity_durable --mutation antigravity_steps_repeat
1 canary_antigravity_steer_boundary_per_process canary:8 --scenario antigravity_durable --mutation antigravity_steer_boundary_per_process
1 canary_antigravity_run_steered_missing canary:8 --scenario antigravity_durable --mutation antigravity_run_steered_missing
1 canary_antigravity_environment_dropped canary:8 --scenario antigravity_durable --mutation antigravity_environment_dropped
1 canary_antigravity_cost_dropped canary:8 --scenario antigravity_durable --mutation antigravity_cost_dropped
1 canary_antigravity_transcript_rewritten canary:8 --scenario antigravity_durable --mutation antigravity_transcript_rewritten
1 canary_antigravity_tool_steer_waits canary:8 --scenario antigravity_durable --mutation antigravity_tool_steer_waits
1 canary_antigravity_model_steer_waits canary:8 --scenario antigravity_durable --mutation antigravity_model_steer_waits
1 canary_antigravity_steer_boundary_races canary:8 --scenario antigravity_durable --mutation antigravity_steer_boundary_races
1 canary_antigravity_steer_retain_duplicates canary:8 --scenario antigravity_durable --mutation antigravity_steer_retain_duplicates
1 canary_antigravity_steer_order_broken canary:8 --scenario antigravity_durable --mutation antigravity_steer_order_broken
1 canary_antigravity_carry_before_attempt canary:8 --scenario antigravity_durable --mutation antigravity_carry_before_attempt
1 canary_antigravity_redispatch_on_resume canary:8 --scenario antigravity_durable --mutation antigravity_redispatch_on_resume
1 canary_antigravity_recover_skipped canary:8 --scenario antigravity_durable --mutation antigravity_recover_skipped
1 canary_antigravity_redispatch_on_resume canary:8 --scenario antigravity_durable --mutation antigravity_redispatch_on_resume
1 canary_antigravity_recover_skipped canary:8 --scenario antigravity_durable --mutation antigravity_recover_skipped
1 canary_antigravity_retry_event_missing canary:8 --scenario antigravity_durable --mutation antigravity_retry_event_missing
1 canary_antigravity_retry_attempt_lost canary:8 --scenario antigravity_durable --mutation antigravity_retry_attempt_lost
1 canary_antigravity_timing_dropped canary:8 --scenario antigravity_durable --mutation antigravity_timing_dropped
1 canary_antigravity_session_prefix_unique canary:8 --scenario antigravity_durable --mutation antigravity_session_prefix_unique
1 canary_antigravity_session_paths_before_instructions canary:8 --scenario antigravity_durable --mutation antigravity_session_paths_before_instructions
1 canary_antigravity_clearing_skipped canary:8 --scenario antigravity_durable --mutation antigravity_clearing_skipped
1 canary_antigravity_compaction_advances_on_resume canary:8 --scenario antigravity_durable --mutation antigravity_compaction_advances_on_resume
1 canary_antigravity_overflow_compaction_skipped canary:8 --scenario antigravity_durable --mutation antigravity_overflow_compaction_skipped
1 canary_antigravity_compaction_overflow_not_recovered canary:8 --scenario antigravity_durable --mutation antigravity_compaction_overflow_not_recovered
1 canary_antigravity_compaction_snapshot_missing canary:8 --scenario antigravity_durable --mutation antigravity_compaction_snapshot_missing
1 canary_antigravity_compaction_context_dropped canary:8 --scenario antigravity_durable --mutation antigravity_compaction_context_dropped
1 canary_antigravity_code_mode_reminded canary:8 --scenario antigravity_durable --mutation antigravity_code_mode_reminded
1 canary_antigravity_local_settlement_unlogged canary:8 --scenario antigravity_durable --mutation antigravity_local_settlement_unlogged
1 canary_antigravity_cancel_admission_skips_attempt canary:8 --scenario antigravity_durable --mutation antigravity_cancel_admission_skips_attempt
1 canary_antigravity_retry_hint_kept canary:8 --scenario antigravity_durable --mutation antigravity_retry_hint_kept
1 canary_antigravity_model_retries_keeps_stale canary:8 --scenario antigravity_durable --mutation antigravity_model_retries_keeps_stale
1 canary_antigravity_neon_alias_unresolved canary:8 --scenario antigravity_durable --mutation antigravity_neon_alias_unresolved
1 canary_antigravity_routed_session_id_dropped canary:8 --scenario antigravity_durable --mutation antigravity_routed_session_id_dropped
1 canary_antigravity_user_rules_dropped canary:8 --scenario antigravity_durable --mutation antigravity_user_rules_dropped
1 canary_antigravity_user_rules_dedupe_dropped canary:8 --scenario antigravity_durable --mutation antigravity_user_rules_dedupe_dropped
1 canary_antigravity_reopen_repeats_context canary:8 --scenario antigravity_durable --mutation antigravity_reopen_repeats_context
1 canary_antigravity_read_image_dropped canary:8 --scenario antigravity_durable --mutation antigravity_read_image_dropped
1 canary_antigravity_read_image_structured_dropped canary:8 --scenario antigravity_durable --mutation antigravity_read_image_structured_dropped
1 canary_antigravity_read_pdf_dropped canary:8 --scenario antigravity_durable --mutation antigravity_read_pdf_dropped
1 canary_antigravity_nested_pdf_hidden canary:8 --scenario antigravity_durable --mutation antigravity_nested_pdf_hidden
1 canary_antigravity_tool_result_parts_dropped canary:8 --scenario antigravity_durable --mutation antigravity_tool_result_parts_dropped
1 canary_antigravity_tool_result_base64_kept canary:8 --scenario antigravity_durable --mutation antigravity_tool_result_base64_kept
1 canary_antigravity_nested_tool_result_base64_kept canary:8 --scenario antigravity_durable --mutation antigravity_nested_tool_result_base64_kept
1 canary_antigravity_unsent_cell_moved canary:8 --scenario antigravity_durable --mutation antigravity_unsent_cell_moved
1 canary_antigravity_unsent_cell_any_outcome canary:8 --scenario antigravity_durable --mutation antigravity_unsent_cell_any_outcome
1 canary_antigravity_composite_recover_short_circuits_unsent canary:8 --scenario antigravity_durable --mutation antigravity_composite_recover_short_circuits_unsent
1 canary_antigravity_composite_miss_returns_unsent canary:8 --scenario antigravity_durable --mutation antigravity_composite_miss_returns_unsent
1 canary_antigravity_composite_refusal_returns_unknown canary:8 --scenario antigravity_durable --mutation antigravity_composite_refusal_returns_unknown
1 canary_antigravity_model_call_span_missing canary:8 --scenario antigravity_durable --mutation antigravity_model_call_span_missing
1 canary_antigravity_model_call_context_window_missing canary:8 --scenario antigravity_durable --mutation antigravity_model_call_context_window_missing
1 canary_antigravity_first_event_latency_missing canary:8 --scenario antigravity_durable --mutation antigravity_first_event_latency_missing
1 canary_antigravity_subscription_cas_deadlocks canary:8 --scenario antigravity_durable --mutation antigravity_subscription_cas_deadlocks
1 canary_antigravity_subscription_transient_latched canary:8 --scenario antigravity_durable --mutation antigravity_subscription_transient_latched
1 canary_antigravity_subscription_cancel_deadlocks canary:8 --scenario antigravity_durable --mutation antigravity_subscription_cancel_deadlocks
1 canary_antigravity_subscription_cancel_drops_rotation canary:8 --scenario antigravity_durable --mutation antigravity_subscription_cancel_drops_rotation
1 canary_antigravity_subscription_cas_drops_rotation canary:8 --scenario antigravity_durable --mutation antigravity_subscription_cas_drops_rotation
1 canary_antigravity_subscription_invalid_grant_premature canary:8 --scenario antigravity_durable --mutation antigravity_subscription_invalid_grant_premature
1 canary_antigravity_subscription_ready_invalidate_race canary:8 --scenario antigravity_durable --mutation antigravity_subscription_ready_invalidate_race
1 canary_antigravity_subscription_stale_project canary:8 --scenario antigravity_durable --mutation antigravity_subscription_stale_project
1 canary_antigravity_subscription_login_reload_skipped canary:8 --scenario antigravity_durable --mutation antigravity_subscription_login_reload_skipped
1 canary_antigravity_subscription_harness_reset_skipped canary:8 --scenario antigravity_durable --mutation antigravity_subscription_harness_reset_skipped
4 antigravity_durable_gatelog pass --scenario antigravity_durable --policy gatelog
2 antigravity_durable_gatelog_twice pass --scenario antigravity_durable --policy gatelog --twice
4 inbox_stress pass --scenario inbox_stress
2 inbox_stress_twice pass --scenario inbox_stress --twice
1 canary_inbox_stress_cancel_skips_steer_guard canary:8 --scenario inbox_stress --mutation cancel_skips_steer_guard
1 canary_inbox_stress_edit_skips_steer_guard canary:8 --scenario inbox_stress --mutation edit_skips_steer_guard
1 canary_inbox_stress_move_uses_unreserved_prompt canary:8 --scenario inbox_stress --mutation move_uses_unreserved_prompt
1 canary_inbox_stress_edit_retry_skips_receipt canary:8 --scenario inbox_stress --mutation edit_retry_skips_receipt
1 canary_inbox_stress_rejected_turn_retries canary:8 --scenario inbox_stress --mutation rejected_turn_retries
1 canary_inbox_stress_codex_rejected_retried canary:8 --scenario inbox_stress --mutation codex_rejected_retried
1 canary_inbox_stress_codex_compaction_unbounded canary:8 --scenario inbox_stress --mutation codex_compaction_unbounded
1 canary_inbox_stress_steer_open_unread canary:8 --scenario inbox_stress --mutation gates_steer_open_unread
1 canary_inbox_stress_steer_unacked canary:8 --scenario inbox_stress --mutation steer_unacked
4 inbox_stress_gatelog pass --scenario inbox_stress --policy gatelog
2 inbox_stress_gatelog_twice pass --scenario inbox_stress --policy gatelog --twice
4 event_cursor pass --scenario event_cursor
2 event_cursor_twice pass --scenario event_cursor --twice
1 canary_event_cursor_events_renumbered canary:8 --scenario event_cursor --mutation gates_events_renumbered
1 canary_event_cursor_event_anchor_dropped canary:8 --scenario event_cursor --mutation gates_event_anchor_dropped
1 canary_event_cursor_events_placed_written canary:8 --scenario event_cursor --mutation gates_events_placed_written
1 canary_event_cursor_published_unplaced canary:8 --scenario event_cursor --mutation published_unplaced
8 board_brief pass --scenario board_brief
2 board_brief_twice pass --scenario board_brief --twice
1 canary_board_brief_over_budget canary:40 --scenario board_brief --mutation brief_over_budget
1 canary_board_brief_drops_steer canary:40 --scenario board_brief --mutation brief_drops_steer
1 canary_board_brief_leaks_parent_history canary:40 --scenario board_brief --mutation brief_leaks_parent_history
8 dispatcher pass --scenario dispatcher
2 dispatcher_twice pass --scenario dispatcher --twice
1 canary_dispatcher_starts_before_intent canary:100 --scenario dispatcher --mutation dispatcher_starts_before_intent
1 canary_dispatcher_retire_keeps_claims canary:40 --scenario dispatcher --mutation dispatcher_retire_keeps_claims
1 canary_dispatcher_sleeps_through_idle canary:40 --scenario dispatcher --mutation dispatcher_sleeps_through_idle
1 canary_dispatcher_sleeps_after_acting canary:40 --scenario dispatcher --mutation dispatcher_sleeps_after_acting
1 canary_dispatcher_sleeps_after_brief_block canary:100 --scenario dispatcher --mutation dispatcher_sleeps_after_brief_block
1 canary_dispatcher_never_reaps canary:40 --scenario dispatcher --mutation dispatcher_never_reaps
8 shard_pack pass --scenario shard_pack
2 shard_pack_twice pass --scenario shard_pack --twice
1 canary_shard_pack_pack_skips_compression canary:8 --scenario shard_pack --mutation pack_skips_compression
1 canary_shard_pack_pack_corrupts_gate canary:8 --scenario shard_pack --mutation pack_corrupts_gate
1 canary_shard_pack_live_after_ignores_floor canary:8 --scenario shard_pack --mutation live_after_ignores_floor
1 canary_shard_pack_snapshot_write_dropped canary:8 --scenario shard_pack --mutation snapshot_write_dropped
4 board_shards pass --scenario board_shards
2 board_shards_twice pass --scenario board_shards --twice
1 canary_board_shards_group_skips_seq canary:40 --scenario board_shards --mutation group_skips_seq
1 canary_board_shards_group_verdict_from_plan canary:40 --scenario board_shards --mutation group_verdict_from_plan
1 canary_board_shards_group_splits canary:40 --scenario board_shards --mutation group_splits
1 canary_board_shards_route_ignores_task canary:40 --scenario board_shards --mutation route_ignores_task
1 canary_board_shards_merge_skips_partition canary:40 --scenario board_shards --mutation merge_skips_partition
1 canary_board_shards_merged_index_skips_rows canary:40 --scenario board_shards --mutation merged_index_skips_rows
1 canary_board_shards_merged_index_ignores_rank canary:40 --scenario board_shards --mutation merged_index_ignores_rank
1 canary_board_shards_child_follows_parent canary:40 --scenario board_shards --mutation child_follows_parent
1 canary_board_shards_cross_move_keeps_parent canary:40 --scenario board_shards --mutation cross_move_keeps_parent
1 canary_board_shards_cross_move_skips_unmark canary:40 --scenario board_shards --mutation cross_move_skips_unmark
1 canary_board_shards_cross_move_ingests_first canary:40 --scenario board_shards --mutation cross_move_ingests_first
1 canary_board_shards_epoch_fence_ignored canary:40 --scenario board_shards --mutation epoch_fence_ignored
1 canary_board_shards_claim_cap_ignored canary:40 --scenario board_shards --mutation claim_cap_ignored
1 canary_board_shards_claim_cap_ignores_label canary:40 --scenario board_shards --mutation claim_cap_ignores_label
1 canary_board_shards_finish_forgets_worker canary:40 --scenario board_shards --mutation finish_forgets_worker
1 canary_board_shards_renew_ignores_cap canary:40 --scenario board_shards --mutation renew_ignores_cap
1 canary_capture_skip_trim canary --scenario capture --mutation skip_trim
1 canary_capture_drop_chunk canary --scenario capture --mutation drop_chunk
# snapshot_pointer_stale: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# chain_member_dropped: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# fenced_serves_reads: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# declined_trial_warms: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# estimated_trial_writes: TurnLog-only (--policy turnlog); GateLog is the only durability design.
1 canary_agents_cancel_ignored canary:200 --scenario agents --mutation cancel_ignored
1 canary_agents_shutdown_hangs canary:200 --scenario agents --mutation shutdown_hangs
1 canary_agents_shutdown_keeps_harness canary:200 --scenario agents --mutation shutdown_keeps_harness
1 canary_agents_pool_retire_keeps_agent canary:40 --scenario agents --mutation pool_retire_keeps_agent
1 canary_agents_pool_forgets_intent canary:40 --scenario agents --mutation pool_forgets_intent
1 canary_agents_wait_repeats_ids canary:40 --scenario agents --mutation wait_repeats_ids
1 canary_agents_wait_repeats_unread canary:40 --scenario agents --mutation wait_repeats_unread
1 canary_agents_wait_ignores_carrier_release canary:40 --scenario agents --mutation wait_ignores_carrier_release
1 canary_agents_wait_keeps_origin_turn canary:40 --scenario agents --mutation wait_keeps_origin_turn
1 canary_agents_wait_forgets_discard canary:40 --scenario agents --mutation wait_forgets_discard
1 canary_agents_restore_remembers_waits canary:40 --scenario agents --mutation restore_remembers_waits
1 canary_agents_route_skips_claim canary:40 --scenario agents --mutation route_skips_claim
1 canary_agents_scope_jobs_overlap canary:40 --scenario agents --mutation scope_jobs_overlap
1 canary_agents_restore_shares_claim canary:40 --scenario agents --mutation restore_shares_claim
1 canary_agents_scope_jobs_stop_inline canary:40 --scenario agents --mutation scope_jobs_stop_inline
1 canary_agents_scope_locks_kept canary:40 --scenario agents --mutation scope_locks_kept
1 canary_agents_restore_failure_cached canary:40 --scenario agents --mutation restore_failure_cached
1 canary_agents_capacity_untyped canary:40 --scenario agents --mutation capacity_untyped
1 canary_agents_kept_redelivered canary:40 --scenario agents --mutation kept_redelivered
1 canary_agents_facts_journaled canary:40 --scenario agents --mutation facts_journaled
1 canary_agents_directory_ignores_ids canary:8 --scenario agents --mutation directory_ignores_ids
1 canary_agents_directory_includes_output canary:8 --scenario agents --mutation directory_includes_output
1 canary_agents_directory_observes_status canary:8 --scenario agents --mutation directory_observes_status
1 canary_agents_wait_needs_root_watch canary:40 --scenario agents --mutation wait_needs_root_watch
1 canary_agents_wait_keeps_retired_claim canary:40 --scenario agents --mutation wait_keeps_retired_claim
1 canary_agents_wait_ignores_returned_revision canary:40 --scenario agents --mutation wait_ignores_returned_revision
1 canary_agents_wait_shares_admitted_claim canary:40 --scenario agents --mutation wait_shares_admitted_claim
1 canary_agents_wait_reads_cut_carrier canary:40 --scenario agents --mutation wait_reads_cut_carrier
1 canary_agents_wait_parks_any_cancel canary:40 --scenario agents --mutation wait_parks_any_cancel
1 canary_agents_wait_reads_omitted_carrier canary:40 --scenario agents --mutation wait_reads_omitted_carrier
1 canary_agents_wait_drops_unread canary:40 --scenario agents --mutation wait_drops_unread
1 canary_agents_plain_final_message_rejected canary:8 --scenario agents --mutation plain_final_message_rejected
1 canary_agents_code_mode_binds_post_cell canary:40 --scenario agents --mutation code_mode_binds_post_cell
1 canary_agents_board_pool_forgets_intent canary:40 --scenario agents --subagents-board --mutation pool_forgets_intent
4 agents_subagents_board_delayed pass --scenario agents --subagents-board-delayed
4 agents_subagents_board_lagging pass --scenario agents --subagents-board-lagging
1 agents_board_lagging_pinned_placement pass --scenario agents --subagents-board-lagging --seed 5
4 runtime_subagents_board_delayed pass --scenario runtime --subagents-board-delayed
4 runtime_subagents_board_lagging pass --scenario runtime --subagents-board-lagging
1 runtime_board_lagging_pinned_phase pass --scenario runtime --subagents-board-lagging --seed 1795200000000686281
1 runtime_board_lagging_pinned_cell_head pass --scenario runtime --subagents-board-lagging --seed 1795200000000152282
1 canary_subagents_board_polled_once canary:40 --scenario agents --subagents-board-mutation polled_once
1 canary_subagents_board_append_unflushed canary:40 --scenario agents --subagents-board-mutation append_unflushed
1 canary_subagents_board_reopen_lost canary:100 --scenario runtime --subagents-board-mutation reopen_lost
1 canary_subagents_board_steers_taken_mid_turn canary:40 --scenario agents --subagents-board-mutation steers_taken_mid_turn
1 canary_subagents_board_steers_never_delivered canary:40 --scenario agents --subagents-board-mutation steers_never_delivered
1 canary_subagents_board_refresh_once canary:40 --scenario runtime --subagents-board-mutation refresh_once
1 canary_board_fenced_unsettled canary:40 --scenario board --mutation fenced_unsettled
1 canary_runtime_sql_subagent_journal_keeps_revision canary:100:20 --scenario runtime --store sql --mutation subagent_journal_keeps_revision
1 canary_runtime_sql_cell_journal_keeps_head canary:200:20 --scenario runtime --store sql --mutation cell_journal_keeps_head
1 canary_marker_ordered canary:8 --scenario runtime --store sql --mutation dropped_marker_ordered
1 canary_capture_redact_then_trim canary:4000 --scenario capture --mutation redact_then_trim
8 cell_calls pass --scenario cell_calls
2 cell_calls_twice pass --scenario cell_calls --twice
1 canary_cell_calls_cross_results canary:8 --scenario cell_calls --mutation cross_results
1 canary_cell_calls_root_recovery_unbound canary:8 --scenario cell_calls --mutation root_recovery_unbound
1 canary_cell_calls_admission_held canary:8 --scenario cell_calls --mutation admission_held
1 canary_cell_calls_admits_stale canary:8 --scenario cell_calls --mutation admits_stale
1 canary_cell_calls_observer_save_held canary:8 --scenario cell_calls --mutation observer_save_held
1 canary_cell_calls_nested_ends_first canary:8 --scenario cell_calls --mutation nested_ends_first
1 canary_cell_calls_nested_starts_first canary:8 --scenario cell_calls --mutation nested_starts_first
1 canary_cell_calls_image_not_inflated canary:8 --scenario cell_calls --mutation image_not_inflated
1 canary_cell_calls_failure_drops_delivered canary:8 --scenario cell_calls --mutation failure_drops_delivered
1 canary_cell_calls_finished_keeps_cell canary:8 --scenario cell_calls --mutation finished_keeps_cell
1 canary_cell_calls_turn_keeps_catalog canary:8 --scenario cell_calls --mutation turn_keeps_catalog
1 canary_cell_calls_turn_keeps_metadata canary:8 --scenario cell_calls --mutation turn_keeps_metadata
1 canary_cell_calls_held_skips_tools canary:8 --scenario cell_calls --mutation held_skips_tools
1 canary_cell_calls_unshared_tool_metadata canary:8 --scenario cell_calls --mutation unshared_tool_metadata
1 canary_cell_calls_force_remote_10s_yield canary:8 --scenario cell_calls --mutation force_remote_10s_yield
1 canary_cell_calls_restart_closes_link canary:8 --scenario cell_calls --mutation restart_closes_link
1 canary_cell_calls_unrecorded canary:8 --scenario cell_calls --mutation unrecorded_call_runs
1 canary_cell_calls_failed_save canary:8 --scenario cell_calls --mutation failed_save_forgets
1 canary_cell_calls_overflow canary:8 --scenario cell_calls --mutation overflow_forgets
1 canary_cell_calls_unmarked canary:8 --scenario cell_calls --mutation unmarked_skips_marker
1 canary_cell_calls_abandon canary:8 --scenario cell_calls --mutation abandon_forgets_journal
1 canary_cell_calls_replayable canary:8 --scenario cell_calls --mutation dropped_replayable
1 canary_cell_calls_dropped_kept canary:8 --scenario cell_calls --mutation dropped_kept
1 canary_cell_calls_unlisted canary:8 --scenario cell_calls --mutation write_only_sink_claims_empty
1 canary_cell_calls_folds_suffix canary:8 --scenario cell_calls --mutation dropped_folds_suffix
1 canary_cell_calls_stopped_save canary:8 --scenario cell_calls --mutation stopped_save_allows_call
1 canary_cell_calls_reused_id canary:8 --scenario cell_calls --mutation cancel_reuses_cell_id
1 canary_cell_calls_late_drain canary:8 --scenario cell_calls --mutation begin_turn_drains_late
1 canary_cell_calls_term_offset canary:8 --scenario cell_calls --mutation finished_advances_returned
1 canary_cell_calls_load_wait canary:8 --scenario cell_calls --mutation concurrent_load_skips_wait
1 canary_cell_calls_drop_replayed canary:8 --scenario cell_calls --mutation drop_replayed_calls
4 naming pass --scenario naming
1 naming_twice pass --scenario naming --twice
1 canary_naming_name_with_the_turn canary:16 --scenario naming --mutation name_with_the_turn
1 canary_naming_forget_first_prompt canary:64 --scenario naming --mutation forget_first_prompt
1 canary_naming_miss_settled_turn canary:64 --scenario naming --mutation miss_settled_turn
1 canary_naming_ignore_title_thinking canary:4 --scenario naming --mutation ignore_title_thinking
4 nested_meta pass --scenario nested_meta
1 nested_meta_twice pass --scenario nested_meta --twice
1 canary_nested_meta_forgets_written canary:8 --scenario nested_meta --mutation forgets_written
1 canary_nested_meta_written_on_failure canary:8 --scenario nested_meta --mutation written_on_failure
1 canary_nested_meta_catalog_keeps_escalation canary:8 --scenario nested_meta --mutation catalog_keeps_escalation
1 canary_nested_meta_call_keeps_escalation canary:8 --scenario nested_meta --mutation call_keeps_escalation
1 canary_nested_meta_upstream_prompt_mutated canary:8 --scenario nested_meta --mutation upstream_prompt_mutated
4 gc_unwind pass --scenario gc_unwind
1 gc_unwind_twice pass --scenario gc_unwind --twice
1 canary_gc_unwind_keeps_leftover_bits canary:8 --scenario gc_unwind --mutation keeps_leftover_bits
1 canary_gc_unwind_drop_skips_finalize canary:8 --scenario gc_unwind --mutation drop_skips_finalize
1 canary_gc_unwind_subclasses_keep_dead canary:8 --scenario gc_unwind --mutation subclasses_keep_dead
1 canary_gc_unwind_defs_per_interpreter canary:8 --scenario gc_unwind --mutation defs_per_interpreter
1 canary_gc_unwind_prunes_every_push canary:8 --scenario gc_unwind --mutation prunes_every_push
1 canary_gc_unwind_prunes_at_powers_of_two canary:8 --scenario gc_unwind --mutation prunes_at_powers_of_two
1 canary_gc_unwind_drop_runs_code canary:8 --scenario gc_unwind --mutation drop_runs_code
1 canary_gc_unwind_drop_lets_panic_out canary:8 --scenario gc_unwind --mutation drop_lets_panic_out
1 canary_gc_unwind_drop_finalizes_twice canary:8 --scenario gc_unwind --mutation drop_finalizes_twice
1 canary_gc_unwind_drop_finalizes_while_unwinding canary:8 --scenario gc_unwind --mutation drop_finalizes_while_unwinding
4 interp_drop pass --scenario interp_drop
1 interp_drop_twice pass --scenario interp_drop --twice
1 canary_interp_drop_hides_function_builtins canary:8 --scenario interp_drop --mutation hides_function_builtins
2 credential_pool pass --scenario credential_pool
1 credential_pool_twice pass --scenario credential_pool --twice
1 canary_credential_pool_cool_keeps_active canary:8 --scenario credential_pool --mutation cool_keeps_active
1 canary_credential_pool_cooling_first canary:8 --scenario credential_pool --mutation cooling_first
1 canary_credential_pool_failed_issue_not_cooled canary:8 --scenario credential_pool --mutation failed_issue_not_cooled
1 canary_credential_pool_forgets_issuer canary:8 --scenario credential_pool --mutation forgets_issuer
1 canary_credential_pool_retries_throttled canary:8 --scenario credential_pool --mutation retries_throttled
1 canary_credential_pool_codex_login_symlink_followed canary:8 --scenario credential_pool --mutation codex_login_symlink_followed
1 canary_credential_pool_claude_login_symlink_followed canary:8 --scenario credential_pool --mutation claude_login_symlink_followed
1 canary_credential_pool_claude_code_login_symlink_followed canary:8 --scenario credential_pool --mutation claude_code_login_symlink_followed
1 canary_credential_pool_codex_reload_symlink_followed canary:8 --scenario credential_pool --mutation codex_reload_symlink_followed
1 canary_credential_pool_claude_reload_symlink_followed canary:8 --scenario credential_pool --mutation claude_reload_symlink_followed
4 pg_pool pass --scenario pg_pool
1 pg_pool_twice pass --scenario pg_pool --twice
1 canary_pg_pool_waits_unbounded canary:8 --scenario pg_pool --mutation waits_unbounded
1 canary_pg_pool_call_bound_skips_cancel canary:20 --scenario pg_pool --mutation call_bound_skips_cancel
1 canary_pg_pool_unacquired_read_busy canary:8 --scenario pg_pool --mutation unacquired_read_busy
1 canary_pg_pool_unacquired_write_busy canary:8 --scenario pg_pool --mutation unacquired_write_busy
1 canary_pg_pool_startup_drops_settings canary:8 --scenario pg_pool --mutation startup_drops_settings
1 canary_pg_pool_sql_chunks_ord_int4 canary:16 --scenario pg_pool --mutation sql_chunks_ord_int4
8 slog pass --scenario slog
2 slog_twice pass --scenario slog --twice
1 canary_slog_append_skips_epoch canary:8 --scenario slog --mutation append_skips_epoch
1 canary_slog_writer_never_respawned canary:8 --scenario slog --mutation writer_never_respawned
1 canary_slog_staged_dropped canary:8 --scenario slog --mutation staged_dropped
1 canary_slog_held_after_job canary:8 --scenario slog --mutation held_after_job
1 canary_slog_held_unwritten canary:8 --scenario slog --mutation held_unwritten
1 canary_slog_start_writer_keeps_stopped canary:8 --scenario slog --mutation start_writer_keeps_stopped
1 canary_slog_rewrites_prompt canary:8 --scenario slog --mutation rewrites_prompt
1 canary_slog_rewrites_journal canary:8 --scenario slog --mutation rewrites_journal
1 canary_slog_rewrites_sql_row canary:8 --scenario slog --mutation rewrites_sql_row
4 formats pass:8:1 --scenario formats
1 formats_twice pass:8:1 --scenario formats --twice
1 canary_formats_state_format_forgotten canary:8 --scenario formats --mutation state_format_forgotten
1 canary_formats_migration_reordered canary:8 --scenario formats --mutation migration_reordered
1 canary_formats_gate_version_forgotten canary:8 --scenario formats --mutation gate_version_forgotten
1 canary_formats_claude_archival_image_refused canary:8 --scenario formats --mutation claude_archival_image_refused
1 canary_formats_claude_seeded_history_refused canary:8 --scenario formats --mutation claude_seeded_history_refused
1 canary_formats_archival_pending_forgotten canary:8 --scenario formats --mutation archival_pending_forgotten
1 canary_memory_step_transient_alloc canary:8:8 --scenario memory --mutation step_transient_alloc
1 canary_memory_budget_overrun canary:1:1 --scenario memory --mutation budget_overrun
1 canary_memory_buffer_request_body canary:1:1 --scenario memory --mutation buffer_request_body
1 canary_memory_contents_copied canary:2:2 --scenario memory --mutation contents_copied
1 canary_memory_first_turn_rehydrates canary:2:2 --scenario memory --mutation first_turn_rehydrates
# estimate_per_commit_pages: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# decline_keeps_commit_size: TurnLog-only (--policy turnlog); GateLog is the only durability design.
1 canary_memory_gates_input_copied canary:2:2 --scenario memory --mutation gates_input_copied
1 canary_memory_resumable_reads_history canary:1:1 --scenario memory --mutation resumable_reads_history
1 canary_memory_committed_keys_owned canary:1:1 --scenario memory --mutation committed_keys_owned
1 canary_memory_shared_prefix_cache_key canary:1:1 --scenario memory --mutation shared_prefix_cache_key
1 canary_memory_wire_typed_kept canary:1:1 --scenario memory --mutation wire_typed_kept
4 write_set pass --scenario write_set
1 write_set_twice pass --scenario write_set --twice
1 write_set_do pass --scenario write_set --store do
1 write_set_scale pass:8:1:30 --scenario write_set --scale 1600
1 write_set_core pass --scenario write_set --subject core
1 write_set_core_do pass --scenario write_set --subject core --store do
1 canary_write_set_checksum_skipped canary:16 --scenario write_set --subject core --mutation checksum_skipped
1 canary_write_set_torn_accepted canary:16 --scenario write_set --subject core --mutation torn_accepted
1 canary_write_set_entry_rewritten canary:16 --scenario write_set --subject core --mutation entry_rewritten
1 canary_write_set_closed_thinking_written canary:16 --scenario write_set --subject core --mutation closed_thinking_written
1 write_set_sql pass --scenario write_set --subject sql
1 write_set_runtime pass --scenario write_set --subject runtime
1 canary_write_set_runtime_reply_before_gate canary:16 --scenario write_set --subject runtime --mutation runtime_reply_before_gate
1 canary_write_set_runtime_redispatch_on_resume canary:16 --scenario write_set --subject runtime --mutation runtime_redispatch_on_resume
1 canary_write_set_runtime_recover_skipped canary:16 --scenario write_set --subject runtime --mutation runtime_recover_skipped
1 canary_write_set_runtime_exec_ungated canary:16 --scenario write_set --subject runtime --mutation runtime_exec_ungated
1 canary_write_set_runtime_fold_resume_readmits canary:16 --scenario write_set --subject runtime --mutation runtime_fold_resume_readmits
1 canary_write_set_runtime_compaction_ignored canary:16 --scenario write_set --subject runtime --mutation runtime_compaction_ignored
1 canary_write_set_runtime_compaction_flushed canary:16 --scenario write_set --subject runtime --mutation runtime_compaction_flushed
1 canary_write_set_runtime_seen_unaged canary:16 --scenario write_set --subject runtime --mutation runtime_seen_unaged
1 canary_write_set_runtime_compaction_prompts_dropped canary:16 --scenario write_set --subject runtime --mutation runtime_compaction_prompts_dropped
1 canary_write_set_runtime_ack_skipped canary:16 --scenario write_set --subject runtime --mutation runtime_ack_skipped
1 canary_write_set_runtime_resume_estimates_context canary:16 --scenario write_set --subject runtime --mutation runtime_resume_estimates_context
1 canary_write_set_runtime_resume_forgets_usage canary:16 --scenario write_set --subject runtime --mutation runtime_resume_forgets_usage
1 canary_write_set_runtime_resume_drops_usage canary:16 --scenario write_set --subject runtime --mutation runtime_resume_drops_usage
1 canary_write_set_runtime_resume_drops_revision canary:16 --scenario write_set --subject runtime --mutation runtime_resume_drops_revision
1 canary_write_set_runtime_journal_on_store canary:16 --scenario write_set --subject runtime --mutation runtime_journal_on_store
1 canary_write_set_runtime_reconcile_ignored canary:16 --scenario write_set --subject runtime --mutation runtime_reconcile_ignored
1 canary_write_set_runtime_final_answer_asked canary:16 --scenario write_set --subject runtime --mutation runtime_final_answer_asked
1 canary_write_set_runtime_gemini_prompt_opens canary:16 --scenario write_set --subject runtime --mutation runtime_gemini_prompt_opens
1 canary_write_set_runtime_gemini_prompt_twice canary:16 --scenario write_set --subject runtime --mutation runtime_gemini_prompt_twice
1 canary_write_set_runtime_gemini_undispatched_unknown canary:16 --scenario write_set --subject runtime --mutation runtime_gemini_undispatched_unknown
1 canary_write_set_runtime_gemini_compaction_spliced canary:16 --scenario write_set --subject runtime --mutation runtime_gemini_compaction_spliced
1 canary_write_set_runtime_gemini_result_stamped canary:16 --scenario write_set --subject runtime --mutation runtime_gemini_result_stamped
1 canary_write_set_runtime_gemini_round_spliced canary:16 --scenario write_set --subject runtime --mutation runtime_gemini_round_spliced
1 canary_write_set_runtime_claude_prompt_twice canary:16 --scenario write_set --subject runtime --mutation runtime_claude_prompt_twice
1 write_set_runtime_deferred pass --scenario write_set --subject runtime_deferred
1 canary_write_set_deferred_notice_reopened canary:16 --scenario write_set --subject runtime_deferred --mutation deferred_notice_reopened
1 canary_write_set_deferred_journal_on_store canary:16 --scenario write_set --subject runtime_deferred --mutation deferred_journal_on_store
1 canary_write_set_deferred_round_notice_dropped canary:16 --scenario write_set --subject runtime_deferred --mutation deferred_round_notice_dropped
1 canary_write_set_deferred_anchor_unrestored canary:16 --scenario write_set --subject runtime_deferred --mutation deferred_anchor_unrestored
1 canary_write_set_deferred_codex_journal_on_store canary:16 --scenario write_set --subject runtime_deferred --mutation deferred_codex_journal_on_store
1 canary_write_set_deferred_codex_prompt_twice canary:16 --scenario write_set --subject runtime_deferred --mutation deferred_codex_prompt_twice
1 canary_write_set_deferred_codex_undispatched_unknown canary:16 --scenario write_set --subject runtime_deferred --mutation deferred_codex_undispatched_unknown
1 canary_write_set_deferred_gemini_journal_on_store canary:16 --scenario write_set --subject runtime_deferred --mutation deferred_gemini_journal_on_store
1 write_set_runtime_workspace pass --scenario write_set --subject runtime_workspace
1 canary_write_set_workspace_view_inline canary:16 --scenario write_set --subject runtime_workspace --mutation workspace_view_inline
1 canary_write_set_workspace_view_current canary:16 --scenario write_set --subject runtime_workspace --mutation workspace_view_current
1 canary_write_set_workspace_view_unverified canary:16 --scenario write_set --subject runtime_workspace --mutation workspace_view_unverified
1 canary_write_set_workspace_roots_ignored canary:16 --scenario write_set --subject runtime_workspace --mutation workspace_roots_ignored
1 canary_write_set_workspace_roots_kept canary:16 --scenario write_set --subject runtime_workspace --mutation workspace_roots_kept
1 canary_write_set_sql_fence_unchecked canary:16 --scenario write_set --subject sql --mutation sql_fence_unchecked
1 canary_write_set_sql_gate_split canary:16 --scenario write_set --subject sql --mutation sql_gate_split
1 canary_write_set_sql_log_deferred_base_dropped canary:16 --scenario write_set --subject sql --mutation sql_log_deferred_base_dropped
1 canary_write_set_sql_compaction_rows_kept canary:16 --scenario write_set --subject sql --mutation sql_compaction_rows_kept
1 write_set_sqlite pass --scenario write_set --subject sqlite
1 canary_write_set_sqlite_duplicate_committed canary:16 --scenario write_set --subject sqlite --mutation sqlite_duplicate_committed
1 canary_write_set_sqlite_uncertain_retried canary:16 --scenario write_set --subject sqlite --mutation sqlite_uncertain_retried
1 canary_write_set_sqlite_live_error_masked canary:16 --scenario write_set --subject sqlite --mutation gates_live_error_masked
1 canary_write_set_sqlite_claim_unchecked canary:16 --scenario write_set --subject sqlite --mutation gates_claim_unchecked
1 canary_write_set_sqlite_stale_claimed canary:16 --scenario write_set --subject sqlite --mutation gates_stale_claimed
1 canary_write_set_sqlite_sole_live_tip canary:16 --scenario write_set --subject sqlite --mutation sole_live_tip
1 canary_write_set_sqlite_template_mark_ignored canary:16 --scenario write_set --subject sqlite --mutation template_mark_ignored
2 write_set_sqlite_delta_gates pass --scenario write_set --subject sqlite --delta-gates
1 write_set_do_delta_gates pass --scenario write_set --store do --delta-gates
1 write_set_sql_delta_gates pass --scenario write_set --subject sql --delta-gates
1 pg_pool_delta_gates pass --scenario pg_pool --delta-gates
1 canary_write_set_sqlite_delta_check_skipped canary:16 --scenario write_set --subject sqlite --delta-gates --mutation delta_check_skipped
1 canary_write_set_sqlite_delta_keyframe_skipped canary:64 --scenario write_set --subject sqlite --delta-gates --mutation delta_keyframe_skipped
1 canary_write_set_sqlite_delta_compaction_chained canary:32 --scenario write_set --subject sqlite --delta-gates --mutation delta_compaction_chained
1 canary_write_set_sqlite_delta_unbounded_predecessor canary:1 --scenario write_set --subject sqlite --delta-gates --mutation delta_unbounded_predecessor
1 canary_write_set_sqlite_compaction_rows_kept canary:16 --scenario write_set --subject sqlite --mutation compaction_rows_kept
1 canary_write_set_sqlite_at_risk_rounds_ignored canary:16 --scenario write_set --subject sqlite --mutation at_risk_rounds_ignored
1 canary_write_set_sqlite_at_risk_cancel_drops_cost canary:16 --scenario write_set --subject sqlite --mutation at_risk_cancel_drops_cost
1 write_set_native pass:128 --scenario write_set --subject native
1 canary_write_set_native_ordered_acknowledged canary:64 --scenario write_set --subject native --mutation native_ordered_acknowledged
1 canary_write_set_native_wal_discarded canary:16 --scenario write_set --subject native --mutation native_wal_discarded
1 canary_write_set_native_reply_before_gate canary:16 --scenario write_set --subject native --mutation native_reply_before_gate
1 canary_write_set_native_redispatch_on_resume canary:16 --scenario write_set --subject native --mutation native_redispatch_on_resume
1 canary_write_set_native_entry_rewritten canary:16 --scenario write_set --subject native --mutation native_entry_rewritten
1 canary_write_set_native_finished_rerun canary:16 --scenario write_set --subject native --mutation native_finished_rerun
1 canary_write_set_native_exclusive_locking canary:16 --scenario write_set --subject native --mutation native_exclusive_locking
1 canary_write_set_native_read_switches_sync canary:16 --scenario write_set --subject native --mutation native_read_switches_sync
1 canary_write_set_native_at_risk_rounds_ignored canary:16 --scenario write_set --subject native --mutation native_at_risk_rounds_ignored
1 write_set_sessions pass --scenario write_set --subject sessions
1 canary_write_set_gates_session_unindexed canary:16 --scenario write_set --subject sessions --mutation gates_session_unindexed
1 canary_write_set_gates_preview_forgotten canary:16 --scenario write_set --subject sessions --mutation gates_preview_forgotten
1 canary_write_set_gates_history_replies_dropped canary:16 --scenario write_set --subject sessions --mutation gates_history_replies_dropped
1 canary_write_set_runtime_title_value_stale canary:16 --scenario write_set --subject sessions --mutation runtime_title_value_stale
1 write_set_shard pass --scenario write_set --subject shard
1 canary_write_set_shard_acks_before_flush canary:16 --scenario write_set --subject shard --mutation shard_acks_before_flush
1 canary_write_set_shard_row_per_frame canary:16 --scenario write_set --subject shard --mutation shard_row_per_frame
1 canary_write_set_shard_index_stale canary:16 --scenario write_set --subject shard --mutation shard_index_stale
1 canary_write_set_spill_drops_before_put canary:16 --scenario write_set --subject shard --mutation spill_drops_before_put
1 canary_write_set_pack_index_off_by_one canary:16 --scenario write_set --subject shard --mutation pack_index_off_by_one
1 canary_write_set_spill_deletes_rows canary:16 --scenario write_set --subject shard --mutation spill_deletes_rows
# write_set codex children
1 write_set_codex_children pass --scenario write_set --subject codex_children
1 canary_write_set_codex_children_in_memory canary:16 --scenario write_set --subject codex_children --mutation codex_children_in_memory
1 canary_write_set_codex_children_prompt_twice canary:16 --scenario write_set --subject codex_children --mutation codex_children_prompt_twice
1 canary_write_set_codex_children_batch_in_memory canary:16 --scenario write_set --subject codex_children --mutation codex_children_batch_in_memory
1 canary_write_set_codex_children_model_unrestored canary:16 --scenario write_set --subject codex_children --mutation codex_children_model_unrestored
1 canary_write_set_codex_children_fork_in_memory canary:16 --scenario write_set --subject codex_children --mutation codex_children_fork_in_memory
1 canary_write_set_codex_children_fork_seed_skipped canary:16 --scenario write_set --subject codex_children --mutation codex_children_fork_seed_skipped
1 canary_write_set_codex_children_deferred_in_memory canary:16 --scenario write_set --subject codex_children --mutation codex_children_deferred_in_memory
1 canary_write_set_codex_children_fork_over_history canary:16 --scenario write_set --subject codex_children --mutation codex_children_fork_over_history
1 canary_write_set_codex_children_unrecorded canary:16 --scenario write_set --subject codex_children --mutation codex_children_unrecorded
1 write_set_claude_children pass --scenario write_set --subject claude_children
1 canary_write_set_claude_children_in_memory canary:16 --scenario write_set --subject claude_children --mutation claude_children_in_memory
1 canary_write_set_claude_children_model_unrestored canary:16 --scenario write_set --subject claude_children --mutation claude_children_model_unrestored
1 canary_write_set_claude_children_fork_in_memory canary:16 --scenario write_set --subject claude_children --mutation claude_children_fork_in_memory
1 canary_write_set_claude_children_fork_seed_skipped canary:16 --scenario write_set --subject claude_children --mutation claude_children_fork_seed_skipped
1 canary_write_set_claude_children_deferred_in_memory canary:16 --scenario write_set --subject claude_children --mutation claude_children_deferred_in_memory
1 canary_write_set_claude_children_fork_over_history canary:16 --scenario write_set --subject claude_children --mutation claude_children_fork_over_history
1 canary_write_set_claude_children_unrecorded canary:16 --scenario write_set --subject claude_children --mutation claude_children_unrecorded
1 write_set_antigravity_children pass --scenario write_set --subject antigravity_children
1 canary_write_set_antigravity_children_in_memory canary:16 --scenario write_set --subject antigravity_children --mutation antigravity_children_in_memory
1 canary_write_set_antigravity_children_model_unrestored canary:16 --scenario write_set --subject antigravity_children --mutation antigravity_children_model_unrestored
1 canary_write_set_antigravity_children_fork_in_memory canary:16 --scenario write_set --subject antigravity_children --mutation antigravity_children_fork_in_memory
1 canary_write_set_antigravity_children_fork_seed_skipped canary:16 --scenario write_set --subject antigravity_children --mutation antigravity_children_fork_seed_skipped
1 canary_write_set_antigravity_children_batch_in_memory canary:16 --scenario write_set --subject antigravity_children --mutation antigravity_children_batch_in_memory
1 canary_write_set_antigravity_children_deferred_in_memory canary:16 --scenario write_set --subject antigravity_children --mutation antigravity_children_deferred_in_memory
1 canary_write_set_antigravity_children_fork_based canary:64 --scenario write_set --subject antigravity_children --mutation antigravity_children_fork_based
1 canary_write_set_antigravity_children_fork_over_history canary:16 --scenario write_set --subject antigravity_children --mutation antigravity_children_fork_over_history
1 canary_write_set_antigravity_children_fork_requests_dropped canary:16 --scenario write_set --subject antigravity_children --mutation antigravity_children_fork_requests_dropped
1 canary_write_set_antigravity_children_unrecorded canary:16 --scenario write_set --subject antigravity_children --mutation antigravity_children_unrecorded
# write_set records and disk
1 canary_write_set_ack_before_sync canary:16 --scenario write_set --mutation ack_before_sync
1 canary_write_set_resume_trusts_torn_tail canary:16 --scenario write_set --mutation resume_trusts_torn_tail
1 canary_write_set_head_before_records canary:16 --scenario write_set --store pg --mutation head_before_records

# write_set store shapes
1 write_set_pg pass --scenario write_set --store pg
1 canary_write_set_cas_ignores_epoch canary:16 --scenario write_set --store pg --mutation cas_ignores_epoch
1 canary_write_set_cas_ignores_last canary:16 --scenario write_set --store pg --mutation cas_ignores_last
1 canary_write_set_do_two_instances canary:16 --scenario write_set --store do --mutation do_two_instances
1 canary_write_set_do_content_after_gate canary:16 --scenario write_set --store do --mutation do_content_after_gate
1 canary_write_set_uncertain_retried_blind canary:16 --scenario write_set --mutation uncertain_retried_blind
1 write_set_do_shard pass --scenario write_set --store do_shard
1 canary_write_set_do_shard_acks_before_flush canary:16 --scenario write_set --store do_shard --mutation do_shard_acks_before_flush
1 canary_write_set_do_shard_row_per_gate canary:16 --scenario write_set --store do_shard --mutation do_shard_row_per_gate

# write_set workload, writer and world
1 canary_write_set_effect_before_gate canary:16 --scenario write_set --mutation effect_before_gate
1 canary_write_set_reply_before_gate canary:16 --scenario write_set --mutation reply_before_gate
1 canary_write_set_ack_input_before_gate canary:16 --scenario write_set --mutation ack_input_before_gate
1 canary_write_set_dedupe_in_memory_only canary:16 --scenario write_set --mutation dedupe_in_memory_only
1 canary_write_set_compaction_forgets_ids canary:16 --scenario write_set --mutation compaction_forgets_ids
1 canary_write_set_redispatch_on_resume canary:16 --scenario write_set --mutation redispatch_on_resume
1 canary_write_set_unknown_not_surfaced canary:16 --scenario write_set --mutation unknown_not_surfaced
1 canary_write_set_gate_per_call canary:16 --scenario write_set --mutation gate_per_call
1 canary_write_set_extra_gate_per_read_batch canary:16 --scenario write_set --mutation extra_gate_per_read_batch

# write_set render and resume
1 canary_write_set_render_reorders canary:16 --scenario write_set --mutation render_reorders
1 canary_write_set_reproducible_ref_unverified canary:16 --scenario write_set --mutation reproducible_ref_unverified
1 canary_write_set_thinking_dropped_live_only canary:16 --scenario write_set --mutation thinking_dropped_live_only
1 canary_write_set_resume_collects_all canary:16 --scenario write_set --mutation resume_collects_all
1 canary_write_set_resume_reads_from_start canary:16 --scenario write_set --mutation resume_reads_from_start

# write_set meter and scale
1 canary_write_set_writes_intent canary:16 --scenario write_set --mutation writes_intent
1 canary_write_set_writes_event canary:16 --scenario write_set --mutation writes_event
1 canary_write_set_writes_request canary:16 --scenario write_set --mutation writes_request
1 canary_write_set_writes_snapshot canary:16 --scenario write_set --mutation writes_snapshot
1 canary_write_set_rewrites_tail canary:16 --scenario write_set --mutation rewrites_tail
1 canary_write_set_recovery_rewrites_tail canary:16 --scenario write_set --mutation recovery_rewrites_tail
1 canary_write_set_compaction_never_rolls canary:16 --scenario write_set --mutation compaction_never_rolls
1 canary_write_set_head_holds_ref_list canary:16 --scenario write_set --store pg --mutation head_holds_ref_list

# write_set current layout
1 write_set_current pass --scenario write_set --layout current

# write_set exhaustive gates

# write_set subagents
1 write_set_subagents pass --scenario write_set --subject subagents
1 canary_write_set_subagents_message_unkeyed canary:16 --scenario write_set --subject subagents --mutation subagents_message_unkeyed
1 canary_write_set_subagents_spawn_unprobed canary:16 --scenario write_set --subject subagents --mutation subagents_spawn_unprobed
1 canary_write_set_subagents_tree_from_results canary:16 --scenario write_set --subject subagents --mutation subagents_tree_from_results
1 canary_write_set_subagents_turn_unlogged canary:16 --scenario write_set --subject subagents --mutation subagents_turn_unlogged
1 canary_write_set_subagents_child_unkeyed canary:16 --scenario write_set --subject subagents --mutation subagents_child_unkeyed
1 canary_write_set_subagents_reopen_restarts canary:16 --scenario write_set --subject subagents --mutation subagents_reopen_restarts
1 canary_write_set_subagents_reopen_forgets_sends canary:16 --scenario write_set --subject subagents --mutation subagents_reopen_forgets_sends
1 canary_write_set_subagents_probe_skipped canary:16 --scenario write_set --subject subagents --mutation subagents_probe_skipped
1 canary_write_set_subagents_child_in_memory canary:16 --scenario write_set --subject subagents --mutation subagents_child_in_memory
1 canary_write_set_subagents_settled_unsubmitted canary:16 --scenario write_set --subject subagents --mutation subagents_settled_unsubmitted
1 canary_write_set_subagents_codex_child_in_memory canary:16 --scenario write_set --subject subagents --mutation subagents_codex_child_in_memory
1 canary_write_set_subagents_reopen_pending canary:16 --scenario write_set --subject subagents --mutation subagents_reopen_pending
1 canary_write_set_subagents_message_ids_reused canary:64 --scenario write_set --subject subagents --mutation subagents_message_ids_reused
1 canary_write_set_subagents_model_unrestored canary:16 --scenario write_set --subject subagents --mutation subagents_model_unrestored
1 canary_write_set_subagents_redelivery_renumbered canary:16 --scenario write_set --subject subagents --mutation subagents_redelivery_renumbered
1 canary_write_set_subagents_batch_spawn_unlogged canary:16 --scenario write_set --subject subagents --mutation subagents_batch_spawn_unlogged
1 canary_write_set_subagents_fork_spawn_unlogged canary:16 --scenario write_set --subject subagents --mutation subagents_fork_spawn_unlogged
1 canary_write_set_subagents_batch_ids_random canary:16 --scenario write_set --subject subagents --mutation subagents_batch_ids_random
1 canary_write_set_subagents_spawns_unread canary:16 --scenario write_set --subject subagents --mutation subagents_spawns_unread
1 canary_write_set_subagents_listing_resumes canary:16 --scenario write_set --subject subagents --mutation subagents_listing_resumes
1 canary_write_set_subagents_reopen_by_number canary:16 --scenario write_set --subject subagents --mutation subagents_reopen_by_number
1 canary_write_set_subagents_unlisted_uses_dropped canary:16 --scenario write_set --subject subagents --mutation subagents_unlisted_uses_dropped
1 canary_write_set_subagents_gemini_fork_id_minted canary:16 --scenario write_set --subject subagents --mutation subagents_gemini_fork_id_minted
1 canary_write_set_subagents_gemini_result_formatted canary:16 --scenario write_set --subject subagents --mutation subagents_gemini_result_formatted
1 canary_write_set_subagents_compaction_read_as_model_out canary:16 --scenario write_set --subject subagents --mutation subagents_compaction_read_as_model_out
1 canary_write_set_subagents_children_extract_default canary:16 --scenario write_set --subject subagents --mutation subagents_children_extract_default
1 canary_write_set_subagents_family_resolve_pins_bound canary:16 --scenario write_set --subject subagents --mutation subagents_family_resolve_pins_bound
1 canary_write_set_subagents_family_described_bypasses_replace canary:16 --scenario write_set --subject subagents --mutation subagents_family_described_bypasses_replace
1 canary_write_set_subagents_family_resolve_rereads_live canary:16 --scenario write_set --subject subagents --mutation subagents_family_resolve_rereads_live
1 canary_write_set_subagents_family_resolve_locks_before_open canary:16 --scenario write_set --subject subagents --mutation subagents_family_resolve_locks_before_open
1 canary_write_set_subagents_family_bind_mutates_inside_cas canary:16 --scenario write_set --subject subagents --mutation subagents_family_bind_mutates_inside_cas

4 scope pass --scenario scope
1 scope_twice pass --scenario scope --twice
1 canary_scope_checkpoint_indexes_only canary:16 --scenario scope --mutation checkpoint_indexes_only
1 canary_scope_read_through_writer canary:16 --scenario scope --mutation read_through_writer
1 canary_scope_publish_before_commit canary:16 --scenario scope --mutation publish_before_commit
1 canary_scope_checkpoint_skips_epoch canary:16 --scenario scope --mutation checkpoint_skips_epoch
1 canary_scope_evict_without_checkpoint canary:16 --scenario scope --mutation evict_without_checkpoint
1 canary_scope_checkpoint_rewrites_unchanged_parts canary:16 --scenario scope --mutation checkpoint_rewrites_unchanged_parts
1 canary_scope_forward_waits_unbounded canary:16 --scenario scope --mutation forward_waits_unbounded
1 canary_scope_listing_chain_unbounded canary:16 --scenario scope --mutation listing_chain_unbounded
1 canary_scope_deferred_redecided canary:16 --scenario scope --mutation deferred_redecided
1 canary_scope_staged_published canary:16 --scenario scope --mutation staged_published
1 canary_scope_flush_skips_staged canary:16 --scenario scope --mutation flush_skips_staged
1 canary_scope_rider_split canary:16 --scenario scope --mutation rider_split
1 canary_scope_meter_skips_writer_task canary:16 --scenario scope --mutation meter_skips_writer_task
1 canary_scope_routes_past_expiry canary:16 --scenario scope --mutation routes_past_expiry
1 canary_scope_chain_in_store_order canary:16 --scenario scope --mutation chain_in_store_order
1 canary_scope_release_stops_at_drain canary:16 --scenario scope --mutation release_stops_at_drain
4 wire_parity pass --scenario wire_parity
4 cross_provider_parity pass --scenario cross_provider_parity
1 canary_web_search_incomplete_as_success canary --scenario cross_provider_parity --mutation web_search_incomplete_as_success
4 pi_parity pass --scenario pi_parity
1 canary_pi_compaction_output_published canary --scenario pi_parity --mutation compaction_output_published
1 canary_pi_compaction_usage_dropped canary --scenario pi_parity --mutation compaction_usage_dropped
1 cross_provider_parity_twice pass --scenario cross_provider_parity --twice
1 canary_claude_reported_call_price_ignored canary:8 --scenario cross_provider_parity --mutation claude_reported_call_price_ignored
1 canary_claude_terminal_usage_lost canary:8 --scenario cross_provider_parity --mutation claude_terminal_usage_lost
1 canary_cross_provider_parity_call_billing_lost canary --scenario cross_provider_parity --mutation call_billing_lost
1 canary_cross_provider_parity_unknown_cost_status_refused canary:8 --scenario cross_provider_parity --mutation unknown_cost_status_refused
1 canary_cross_provider_parity_unpriced_as_zero canary --scenario cross_provider_parity --mutation unpriced_as_zero
1 canary_cross_provider_parity_codex_served_tier_ignored canary --scenario cross_provider_parity --mutation codex_served_tier_ignored
1 canary_cross_provider_parity_claude_served_speed_ignored canary --scenario cross_provider_parity --mutation claude_served_speed_ignored
1 canary_cross_provider_parity_claude_openai_effort_drift canary:8 --scenario cross_provider_parity --mutation claude_openai_effort_drift
1 canary_cross_provider_parity_claude_openai_refusal_drift canary:8 --scenario cross_provider_parity --mutation claude_openai_refusal_drift
1 canary_cross_provider_parity_claude_openai_sanitize_drift canary:8 --scenario cross_provider_parity --mutation claude_openai_sanitize_drift
1 canary_cross_provider_parity_claude_openai_first_party_retarget canary:8 --scenario cross_provider_parity --mutation claude_openai_first_party_retarget
1 canary_cross_provider_parity_codex_anthropic_cache_drift canary:8 --scenario cross_provider_parity --mutation codex_anthropic_cache_drift
1 canary_cross_provider_parity_codex_anthropic_freeform_drift canary:8 --scenario cross_provider_parity --mutation codex_anthropic_freeform_drift
1 canary_cross_provider_parity_codex_anthropic_first_party_retarget canary:8 --scenario cross_provider_parity --mutation codex_anthropic_first_party_retarget
1 wire_parity_twice pass --scenario wire_parity --twice
1 canary_wire_parity_mutate_prefix_byte canary:8 --scenario wire_parity --mutation mutate_prefix_byte
1 canary_wire_parity_reorder_tools canary:8 --scenario wire_parity --mutation reorder_tools
1 canary_wire_parity_steal_image_breakpoint canary:8 --scenario wire_parity --mutation steal_image_breakpoint
1 canary_wire_parity_stale_ttl_ordering canary:8 --scenario wire_parity --mutation stale_ttl_ordering
1 canary_wire_parity_drop_top_level_tools canary:8 --scenario wire_parity --mutation drop_top_level_tools
1 canary_wire_parity_empty_incremental_notice canary:8 --scenario wire_parity --mutation empty_incremental_notice
1 canary_wire_parity_orphan_tool_output canary:8 --scenario wire_parity --mutation orphan_tool_output
1 canary_wire_parity_drop_thinking_signature canary:8 --scenario wire_parity --mutation drop_thinking_signature
1 canary_wire_parity_spliced_system_note_stops_at_effort_update canary:8 --scenario wire_parity --mutation spliced_system_note_stops_at_effort_update
1 canary_wire_parity_drop_encrypted_reasoning canary:8 --scenario wire_parity --mutation drop_encrypted_reasoning
1 canary_wire_parity_collide_prefix_key canary:8 --scenario wire_parity --mutation collide_prefix_key
1 canary_wire_parity_compaction_forgets_state canary:8 --scenario wire_parity --mutation compaction_forgets_state
1 canary_wire_parity_sol_default_window_272k canary:8 --scenario wire_parity --mutation sol_default_window_272k
1 canary_wire_parity_drop_transient_transport_retry canary:8 --scenario wire_parity --mutation drop_transient_transport_retry
1 canary_wire_parity_drop_ws_error_status_retry canary:8 --scenario wire_parity --mutation drop_ws_error_status_retry
1 canary_wire_parity_commentary_ends_turn canary:8 --scenario wire_parity --mutation commentary_ends_turn
1 canary_wire_parity_drop_remote_compaction_header canary:8 --scenario wire_parity --mutation drop_remote_compaction_header
1 canary_wire_parity_drop_crlf_and_shell_parity canary:8 --scenario wire_parity --mutation drop_crlf_and_shell_parity
1 canary_wire_parity_headless_summarized_thinking canary:8 --scenario wire_parity --mutation headless_summarized_thinking
1 canary_wire_parity_drop_system_tail_on_floor_release canary:8 --scenario wire_parity --mutation drop_system_tail_on_floor_release
1 canary_wire_parity_reject_float_bash_timeout canary:8 --scenario wire_parity --mutation reject_float_bash_timeout
1 canary_wire_parity_stale_effort_updates_beta canary:8 --scenario wire_parity --mutation stale_effort_updates_beta
1 canary_wire_parity_fable_parity_drift canary:8 --scenario wire_parity --mutation fable_parity_drift
1 canary_wire_parity_truncate_code_mode_below_25k canary:8 --scenario wire_parity --mutation truncate_code_mode_below_25k
1 canary_wire_parity_codex_multi_agent_mode_missing canary:8 --scenario wire_parity --mutation codex_multi_agent_mode_missing
1 canary_wire_parity_unbounded_completion_coalesce canary:8 --scenario wire_parity --mutation unbounded_completion_coalesce
1 canary_wire_parity_unbounded_remote_dispatch_retry canary:8 --scenario wire_parity --mutation unbounded_remote_dispatch_retry
1 canary_wire_parity_folded_effort_dropped canary:8 --scenario wire_parity --mutation folded_effort_dropped
1 canary_wire_parity_headless_keepalive_continues canary:8 --scenario wire_parity --mutation headless_keepalive_continues
1 canary_wire_parity_stringify_multimodal_fact canary:8 --scenario wire_parity --mutation stringify_multimodal_fact
1 canary_wire_parity_dirty_wire_on_every_image canary:8 --scenario wire_parity --mutation dirty_wire_on_every_image
1 canary_wire_parity_strip_headless_image_path_doc canary:8 --scenario wire_parity --mutation strip_headless_image_path_doc
1 canary_wire_parity_short_nested_bash_timeout canary:8 --scenario wire_parity --mutation short_nested_bash_timeout
1 canary_wire_parity_block_sleep_without_bg_jobs canary:8 --scenario wire_parity --mutation block_sleep_without_bg_jobs
1 canary_wire_parity_drop_images_on_frame_cut canary:8 --scenario wire_parity --mutation drop_images_on_frame_cut
1 canary_wire_parity_subagent_inherits_fast_mode canary:8 --scenario wire_parity --mutation subagent_inherits_fast_mode
1 canary_wire_parity_subagent_inherits_one_hour_cache canary:8 --scenario wire_parity --mutation subagent_inherits_one_hour_cache
1 canary_wire_parity_custom_endpoint_path_doubled canary:4 --scenario wire_parity --mutation custom_endpoint_path_doubled
1 canary_wire_parity_custom_endpoint_version_forced canary:4 --scenario wire_parity --mutation custom_endpoint_version_forced
1 canary_wire_parity_custom_chat_vendor_fields canary:4 --scenario wire_parity --mutation custom_chat_vendor_fields
1 canary_wire_parity_custom_claude_beta_dropped canary:4 --scenario wire_parity --mutation custom_claude_beta_dropped
1 canary_wire_parity_custom_endpoint_reads_saved_key canary:4 --scenario wire_parity --mutation custom_endpoint_reads_saved_key
4 harness_bisect pass --scenario harness_bisect
1 harness_bisect_twice pass --scenario harness_bisect --twice
1 canary_harness_bisect_drop_cold_thinking_max canary:8 --scenario harness_bisect --mutation drop_cold_thinking_max
1 canary_harness_bisect_in_place_tool_result_mutation canary:8 --scenario harness_bisect --mutation in_place_tool_result_mutation
1 canary_harness_bisect_stringify_image_as_text canary:8 --scenario harness_bisect --mutation stringify_image_as_text
1 canary_harness_bisect_refusal_surface_drift canary:8 --scenario harness_bisect --mutation refusal_surface_drift
1 canary_harness_bisect_early_stop_without_tool canary:8 --scenario harness_bisect --mutation early_stop_without_tool
1 canary_harness_bisect_reset_persistent_budget canary:8 --scenario harness_bisect --mutation reset_persistent_budget
1 canary_harness_bisect_allow_ultra_for_persistent canary:8 --scenario harness_bisect --mutation allow_ultra_for_persistent
1 canary_harness_bisect_codex_lite_parallel_tool_calls canary:8 --scenario harness_bisect --mutation codex_lite_parallel_tool_calls
1 canary_harness_bisect_codex_direct_web_run_offered canary:8 --scenario harness_bisect --mutation codex_direct_web_run_offered
4 audit_parity pass --scenario audit_parity
1 audit_parity_twice pass --scenario audit_parity --twice
1 canary_audit_parity_schema_order_variance canary:8 --scenario audit_parity --mutation schema_order_variance
1 canary_audit_parity_pi_crlf_sse canary:8 --scenario audit_parity --mutation pi_crlf_sse
1 canary_audit_parity_pi_duplicate_is_error canary:8 --scenario audit_parity --mutation pi_duplicate_is_error
1 canary_audit_parity_pi_cache_breakpoints canary:8 --scenario audit_parity --mutation pi_cache_breakpoints
1 canary_audit_parity_pi_malformed_tool_json canary:8 --scenario audit_parity --mutation pi_malformed_tool_json
1 canary_audit_parity_pi_bad_stop_reason canary:8 --scenario audit_parity --mutation pi_bad_stop_reason
1 canary_audit_parity_pi_subscription_instructions canary:8 --scenario audit_parity --mutation pi_subscription_instructions
1 canary_audit_parity_pi_bash_failed_spill canary:8 --scenario audit_parity --mutation pi_bash_failed_spill
1 canary_audit_parity_code_mode_wait_nulls canary:8 --scenario audit_parity --mutation code_mode_wait_nulls
1 canary_audit_parity_arc_quiet_and_image_detail canary:8 --scenario audit_parity --mutation arc_quiet_and_image_detail
1 canary_audit_parity_agy_gemini2_thinking_budget canary:8 --scenario audit_parity --mutation agy_gemini2_thinking_budget
1 canary_audit_parity_agy_plan_multimodal_and_schema canary:8 --scenario audit_parity --mutation agy_plan_multimodal_and_schema
1 canary_audit_parity_agy_session_id_affinity canary:8 --scenario audit_parity --mutation agy_session_id_affinity
1 canary_audit_parity_agy_signature_only_chunk canary:8 --scenario audit_parity --mutation agy_signature_only_chunk
1 canary_audit_parity_claude_non_object_tool_json_and_ctx_trunc canary:8 --scenario audit_parity --mutation claude_non_object_tool_json_and_ctx_trunc
1 canary_audit_parity_claude_fable55_and_web_trunc canary:8 --scenario audit_parity --mutation claude_fable55_and_web_trunc
1 canary_audit_parity_run_terminal_rejects_null_usage canary:8 --scenario audit_parity --mutation run_terminal_rejects_null_usage
1 canary_audit_parity_run_terminal_drops_duration_ms canary:8 --scenario audit_parity --mutation run_terminal_drops_duration_ms
1 canary_audit_parity_run_notice_as_error canary:8 --scenario audit_parity --mutation run_notice_as_error
1 canary_audit_parity_run_failure_kind_lost canary:8 --scenario audit_parity --mutation run_failure_kind_lost
1 canary_audit_parity_provider_retry_veto_lost canary:8 --scenario audit_parity --mutation provider_retry_veto_lost
1 canary_audit_parity_usage_limit_unclassified canary:8 --scenario audit_parity --mutation usage_limit_unclassified
1 canary_audit_parity_limit_reset_cools_credential canary:8 --scenario audit_parity --mutation limit_reset_cools_credential
1 canary_audit_parity_assistant_text_keeps_stale canary:8 --scenario audit_parity --mutation assistant_text_keeps_stale
1 canary_audit_parity_assistant_text_ignores_run_start canary:8 --scenario audit_parity --mutation assistant_text_ignores_run_start
1 canary_audit_parity_reported_usd_rejects_empty_object canary:8 --scenario audit_parity --mutation reported_usd_rejects_empty_object
1 canary_audit_parity_invalid_payload_echoes_raw_event canary:8 --scenario audit_parity --mutation invalid_payload_echoes_raw_event
1 canary_audit_parity_host_tokens_empty_refresh_rejected canary:8 --scenario audit_parity --mutation host_tokens_empty_refresh_rejected
1 canary_audit_parity_missing_refresh_selects_host_tokens canary:8 --scenario audit_parity --mutation missing_refresh_selects_host_tokens
1 canary_audit_parity_host_token_reload_unchecked canary:8 --scenario audit_parity --mutation host_token_reload_unchecked
1 canary_audit_parity_expired_host_token_selected canary:8 --scenario audit_parity --mutation expired_host_token_selected
1 canary_audit_parity_host_token_account_ignored canary:8 --scenario audit_parity --mutation host_token_account_ignored
4 prompt_cache pass --scenario prompt_cache
2 prompt_cache_codex_input_files pass --scenario prompt_cache --codex-input-files
1 prompt_cache_twice pass --scenario prompt_cache --twice
1 canary_prompt_cache_model_call_context_window_dropped canary:8 --scenario prompt_cache --mutation model_call_context_window_dropped
1 canary_prompt_cache_gates_compaction_context_notice_dropped canary:8 --scenario prompt_cache --mutation gates_compaction_context_notice_dropped
1 canary_prompt_cache_gatelog_reply_cancel_loses_thinking canary:8 --scenario prompt_cache --mutation gatelog_reply_cancel_loses_thinking
1 canary_prompt_cache_tool_host_nested_tools_unsorted canary:8 --scenario prompt_cache --mutation tool_host_nested_tools_unsorted
1 canary_prompt_cache_tool_host_direct_tools_unsorted canary:8 --scenario prompt_cache --mutation tool_host_direct_tools_unsorted
1 canary_prompt_cache_tool_host_code_mode_pins_skipped canary:8 --scenario prompt_cache --mutation tool_host_code_mode_pins_skipped
1 canary_prompt_cache_tool_host_direct_fallback_disabled canary:8 --scenario prompt_cache --mutation tool_host_direct_fallback_disabled
1 canary_prompt_cache_tool_host_prompt_file_omitted canary:8 --scenario prompt_cache --codex-input-files --mutation tool_host_prompt_file_omitted
1 canary_prompt_cache_code_mode_exec_desc_platform_drift canary:8 --scenario prompt_cache --mutation code_mode_exec_desc_platform_drift
1 canary_prompt_cache_code_mode_replay_wall_time_resets canary:8 --scenario prompt_cache --mutation code_mode_replay_wall_time_resets
1 canary_prompt_cache_subagents_id_before_preamble canary:8 --scenario prompt_cache --mutation subagents_id_before_preamble
1 canary_prompt_cache_claude_folded_cache_ttl_dropped canary:8 --scenario prompt_cache --mutation claude_folded_cache_ttl_dropped
1 canary_prompt_cache_claude_folded_requested_at_dropped canary:8 --scenario prompt_cache --mutation claude_folded_requested_at_dropped
1 canary_prompt_cache_claude_folded_prefix_dropped canary:8 --scenario prompt_cache --mutation claude_folded_prefix_dropped
1 canary_prompt_cache_claude_folded_date_strict_ttl_match canary:8 --scenario prompt_cache --mutation claude_folded_date_strict_ttl_match
1 canary_prompt_cache_claude_build_mismatch_drops_prefix canary:8 --scenario prompt_cache --mutation claude_build_mismatch_drops_prefix
1 canary_prompt_cache_claude_dynamic_tools_mutate_template canary:8 --scenario prompt_cache --mutation claude_dynamic_tools_mutate_template
1 canary_prompt_cache_claude_code_only_rebind_mutates_template canary:8 --scenario prompt_cache --mutation claude_code_only_rebind_mutates_template
1 canary_prompt_cache_claude_fork_drops_one_hour_cache canary:8 --scenario prompt_cache --mutation claude_fork_drops_one_hour_cache
1 canary_prompt_cache_claude_message_thread_not_restored canary:8 --scenario prompt_cache --mutation claude_message_thread_not_restored
1 canary_prompt_cache_claude_turn_thinking_stripped_by_mid_turn_user canary:8 --scenario prompt_cache --mutation claude_turn_thinking_stripped_by_mid_turn_user
1 canary_prompt_cache_claude_openai_index_shifted_message_id canary:8 --scenario prompt_cache --mutation claude_openai_index_shifted_message_id
1 canary_prompt_cache_claude_openai_fork_changes_cache_key canary:8 --scenario prompt_cache --mutation claude_openai_fork_changes_cache_key
1 canary_prompt_cache_claude_compaction_drops_effort_updates canary:8 --scenario prompt_cache --mutation claude_compaction_drops_effort_updates
1 canary_prompt_cache_claude_compaction_lowers_top_level_effort canary:8 --scenario prompt_cache --mutation claude_compaction_lowers_top_level_effort
1 canary_prompt_cache_claude_system_note_stops_at_effort_update canary:8 --scenario prompt_cache --mutation claude_system_note_stops_at_effort_update
1 canary_prompt_cache_claude_appended_system_note_stops_at_effort_update canary:8 --scenario prompt_cache --mutation claude_appended_system_note_stops_at_effort_update
1 canary_prompt_cache_claude_compaction_drops_steer canary:8 --scenario prompt_cache --mutation claude_compaction_drops_steer
1 canary_prompt_cache_claude_compaction_rewrites_cached_media canary:8 --scenario prompt_cache --mutation claude_compaction_rewrites_cached_media
1 canary_prompt_cache_claude_compaction_drops_instructions canary:8 --scenario prompt_cache --mutation claude_compaction_drops_instructions
1 canary_prompt_cache_claude_post_compact_context_dropped canary:8 --scenario prompt_cache --mutation claude_post_compact_context_dropped
1 canary_prompt_cache_claude_post_compact_context_before_retained canary:8 --scenario prompt_cache --mutation claude_post_compact_context_before_retained
1 canary_prompt_cache_claude_tool_schema_keys_uncanonicalized canary:8 --scenario prompt_cache --mutation claude_tool_schema_keys_uncanonicalized
1 canary_prompt_cache_claude_blob_image_size_uses_url_len canary:8 --scenario prompt_cache --mutation claude_blob_image_size_uses_url_len
1 canary_prompt_cache_codex_prompt_cache_retention_dropped canary:8 --scenario prompt_cache --mutation codex_prompt_cache_retention_dropped
1 canary_prompt_cache_codex_unsorted_tool_schema_keys canary:8 --scenario prompt_cache --mutation codex_unsorted_tool_schema_keys
1 canary_prompt_cache_codex_resumed_delta_cleared canary:8 --scenario prompt_cache --mutation codex_resumed_delta_cleared
1 canary_prompt_cache_codex_facts_session_id_unrestored canary:8 --scenario prompt_cache --mutation codex_facts_session_id_unrestored
1 canary_prompt_cache_codex_resumed_continuation_policy_unseeded canary:8 --scenario prompt_cache --mutation codex_resumed_continuation_policy_unseeded
1 canary_prompt_cache_codex_continuation_restored_after_image_rewrite canary:8 --scenario prompt_cache --mutation codex_continuation_restored_after_image_rewrite
1 canary_prompt_cache_codex_tail_splice_discontinues canary:8 --scenario prompt_cache --mutation codex_tail_splice_discontinues
1 canary_prompt_cache_codex_legacy_restore_splices_live_tools canary:8 --scenario prompt_cache --mutation codex_legacy_restore_splices_live_tools
1 canary_prompt_cache_codex_chat_compaction_rewrites_system canary:8 --scenario prompt_cache --mutation codex_chat_compaction_rewrites_system
1 canary_prompt_cache_codex_chat_drops_prompt_cache_key canary:8 --scenario prompt_cache --mutation codex_chat_drops_prompt_cache_key
1 canary_prompt_cache_codex_anthropic_single_message_breakpoint canary:8 --scenario prompt_cache --mutation codex_anthropic_single_message_breakpoint
1 canary_prompt_cache_codex_child_inherits_parent_session_cache_key canary:8 --scenario prompt_cache --mutation codex_child_inherits_parent_session_cache_key
1 canary_prompt_cache_codex_stored_ws_renewal_drops_continuation canary:8 --scenario prompt_cache --mutation codex_stored_ws_renewal_drops_continuation
1 canary_prompt_cache_codex_tool_file_omitted canary:8 --scenario prompt_cache --codex-input-files --mutation codex_tool_file_omitted
1 canary_prompt_cache_codex_input_file_ungated canary:8 --scenario prompt_cache --mutation codex_input_file_ungated
1 canary_prompt_cache_codex_anthropic_file_dropped canary:8 --scenario prompt_cache --mutation codex_anthropic_file_dropped
1 canary_prompt_cache_codex_file_estimated_by_length canary:8 --scenario prompt_cache --mutation codex_file_estimated_by_length
1 canary_prompt_cache_codex_retained_file_uncharged canary:8 --scenario prompt_cache --mutation codex_retained_file_uncharged
1 canary_prompt_cache_codex_nested_pdf_hidden canary:8 --scenario prompt_cache --mutation codex_nested_pdf_hidden
1 canary_prompt_cache_codex_reported_model_dropped canary:8 --scenario prompt_cache --mutation codex_reported_model_dropped
1 canary_prompt_cache_codex_compaction_usage_dropped canary:8 --scenario prompt_cache --mutation codex_compaction_usage_dropped
1 canary_prompt_cache_codex_pre_compaction_snapshot_stale canary:8 --scenario prompt_cache --mutation codex_pre_compaction_snapshot_stale
1 canary_prompt_cache_codex_post_compaction_context_dropped canary:8 --scenario prompt_cache --mutation codex_post_compaction_context_dropped
1 canary_prompt_cache_agy_resume_rebuilds_prefix canary:8 --scenario prompt_cache --mutation agy_resume_rebuilds_prefix
1 canary_prompt_cache_agy_fork_prefix_diverges canary:8 --scenario prompt_cache --mutation agy_fork_prefix_diverges
1 canary_prompt_cache_agy_subscription_session_constant canary:8 --scenario prompt_cache --mutation agy_subscription_session_constant
1 canary_prompt_cache_agy_tools_order_shuffled canary:8 --scenario prompt_cache --mutation agy_tools_order_shuffled
1 canary_prompt_cache_agy_clearing_media_estimate_diverges canary:8 --scenario prompt_cache --mutation agy_clearing_media_estimate_diverges
1 canary_prompt_cache_agy_raw_thoughts_echoed canary:8 --scenario prompt_cache --mutation agy_raw_thoughts_echoed
1 canary_prompt_cache_agy_gemini_api_session_id_omitted canary:8 --scenario prompt_cache --mutation agy_gemini_api_session_id_omitted
1 canary_prompt_cache_agy_vertex_conversation_label_omitted canary:8 --scenario prompt_cache --mutation agy_vertex_conversation_label_omitted
1 canary_prompt_cache_agy_gateway_trajectory_source_omitted canary:8 --scenario prompt_cache --mutation agy_gateway_trajectory_source_omitted
1 canary_prompt_cache_pi_resume_rebuilds_prefix canary:8 --scenario prompt_cache --mutation pi_resume_rebuilds_prefix
1 canary_prompt_cache_pi_google_alias_strips_thought_signature canary:8 --scenario prompt_cache --mutation pi_google_alias_strips_thought_signature
1 canary_prompt_cache_pi_resume_drops_one_hour_cache canary:8 --scenario prompt_cache --mutation pi_resume_drops_one_hour_cache
1 canary_prompt_cache_pi_subagent_promotes_one_hour_cache canary:8 --scenario prompt_cache --mutation pi_subagent_promotes_one_hour_cache
1 canary_prompt_cache_pi_openai_retention_missing canary:8 --scenario prompt_cache --mutation pi_openai_retention_missing
1 canary_prompt_cache_pi_openai_assistant_id_shifts canary:8 --scenario prompt_cache --mutation pi_openai_assistant_id_shifts
1 canary_prompt_cache_pi_tool_order_shuffled canary:8 --scenario prompt_cache --mutation pi_tool_order_shuffled
1 canary_prompt_cache_pi_resume_drops_thinking canary:8 --scenario prompt_cache --mutation pi_resume_drops_thinking
1 canary_prompt_cache_pi_resume_drops_developer_message canary:8 --scenario prompt_cache --mutation pi_resume_drops_developer_message
1 canary_prompt_cache_claude_subscription_drops_default_one_hour_cache canary:8 --scenario prompt_cache --mutation claude_subscription_drops_default_one_hour_cache
1 canary_prompt_cache_codex_prompt_cache_ttl_dropped canary:8 --scenario prompt_cache --mutation codex_prompt_cache_ttl_dropped
1 canary_prompt_cache_codex_reasoning_summary_dropped canary:8 --scenario prompt_cache --mutation codex_reasoning_summary_dropped
1 canary_prompt_cache_codex_reasoning_summary_part_id_dropped canary:8 --scenario prompt_cache --mutation codex_reasoning_summary_part_id_dropped
1 canary_prompt_cache_pi_short_retention_emits_long_cache canary:8 --scenario prompt_cache --mutation pi_short_retention_emits_long_cache
1 canary_prompt_cache_pi_subscription_uses_top_level_instructions canary:8 --scenario prompt_cache --mutation pi_subscription_uses_top_level_instructions
1 canary_prompt_cache_pi_openai_function_call_omits_status canary:8 --scenario prompt_cache --mutation pi_openai_function_call_omits_status
2 freehand pass --scenario freehand
1 freehand_twice pass --scenario freehand --twice
1 canary_freehand_transcript_edit_dropped canary:16 --scenario freehand --mutation transcript_edit_dropped
1 canary_freehand_transcript_edit_unrecorded canary:16 --scenario freehand --mutation transcript_edit_unrecorded
1 canary_freehand_rejected_edit_kept canary:16 --scenario freehand --mutation rejected_edit_kept
1 canary_freehand_spend_cap_ignored canary:16 --scenario freehand --mutation spend_cap_ignored
1 canary_freehand_status_line_omitted canary:16 --scenario freehand --mutation status_line_omitted
1 canary_freehand_open_call_unsettled canary:16 --scenario freehand --mutation open_call_unsettled
2 cold_resume_wire pass --scenario cold_resume_wire
1 cold_resume_wire_twice pass --scenario cold_resume_wire --twice
1 canary_cold_resume_wire_gate_initial_thinking_dropped canary:4 --scenario cold_resume_wire --mutation gate_initial_thinking_dropped
1 canary_cold_resume_wire_claude_compaction_without_template canary:4 --scenario cold_resume_wire --mutation claude_compaction_without_template
1 canary_cold_resume_wire_codex_compaction_without_template canary:4 --scenario cold_resume_wire --mutation codex_compaction_without_template
1 canary_cold_resume_wire_claude_folded_cache_one_hour_dropped canary:4 --scenario cold_resume_wire --mutation claude_folded_cache_one_hour_dropped
1 canary_cold_resume_wire_claude_folded_date_refreshed canary:4 --scenario cold_resume_wire --mutation claude_folded_date_refreshed
1 canary_cold_resume_wire_codex_store_false_keeps_continuation canary:4 --scenario cold_resume_wire --mutation codex_store_false_keeps_continuation
1 canary_cold_resume_wire_codex_continuation_unrestored canary:4 --scenario cold_resume_wire --mutation codex_continuation_unrestored
1 canary_cold_resume_wire_codex_resumed_delta_replayed canary:4 --scenario cold_resume_wire --mutation codex_resumed_delta_replayed
1 canary_cold_resume_wire_codex_facts_cache_key_unrestored canary:4 --scenario cold_resume_wire --mutation codex_facts_cache_key_unrestored
1 canary_cold_resume_wire_codex_facts_usage_unrestored canary:4 --scenario cold_resume_wire --mutation codex_facts_usage_unrestored
1 canary_cold_resume_wire_codex_checkpoint_missing_reuses_socket canary:4 --scenario cold_resume_wire --mutation codex_checkpoint_missing_reuses_socket
1 canary_cold_resume_wire_codex_checkpoint_missing_no_fallback canary:4 --scenario cold_resume_wire --mutation codex_checkpoint_missing_no_fallback
1 canary_cold_resume_wire_pi_cache_state_unrestored canary:4 --scenario cold_resume_wire --mutation pi_cache_state_unrestored
1 canary_cold_resume_wire_gates_preloaded_tools_unbound canary:4 --scenario cold_resume_wire --mutation gates_preloaded_tools_unbound
1 canary_prompt_cache_pi_google_raw_thoughts_echoed canary:8 --scenario prompt_cache --mutation pi_google_raw_thoughts_echoed
1 canary_prompt_cache_pi_google_session_id_omitted canary:8 --scenario prompt_cache --mutation pi_google_session_id_omitted
1 canary_prompt_cache_pi_prompt_file_dropped canary:8 --scenario prompt_cache --mutation pi_prompt_file_dropped
1 canary_prompt_cache_pi_tool_file_dropped canary:8 --scenario prompt_cache --mutation pi_tool_file_dropped
1 canary_prompt_cache_pi_gemma_file_sent canary:8 --scenario prompt_cache --mutation pi_gemma_file_sent
1 canary_prompt_cache_pi_gemma_file_estimated canary:8 --scenario prompt_cache --mutation pi_gemma_file_estimated
1 canary_prompt_cache_pi_file_estimated_by_length canary:8 --scenario prompt_cache --mutation pi_file_estimated_by_length
# catalogs_decoded_per_load: OneLog-only: log_common::shared::shared_catalog, reached from OneLog and the OneLog thread scope's ThreadJournals; GateCells keeps no shared catalog.
# model_out_uncounted: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# journal_loads_finished: OneLog-only: the OneLog thread scope's ThreadJournals load; GateCells loads a session's cells row whole.
# unindexed_interiors_unloaded: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# read_keeps_warm: TurnLog-only (--policy turnlog); GateLog is the only durability design.
# interior_unshared: TurnLog-only (--policy turnlog); GateLog is the only durability design.
8 repo_cache pass --scenario repo_cache
2 repo_cache_twice pass --scenario repo_cache --twice
1 canary_repo_cache_shared_head canary:8 --scenario repo_cache --mutation shared_head
1 canary_repo_cache_fetch_moves_heads canary:8 --scenario repo_cache --mutation fetch_moves_heads
1 canary_repo_cache_refs_before_objects canary:8 --scenario repo_cache --mutation refs_before_objects
1 canary_repo_cache_resend_held canary:8 --scenario repo_cache --mutation resend_held
1 canary_repo_cache_shared_lock canary:8 --scenario repo_cache --mutation shared_lock
1 canary_plog_unfenced canary:50 --scenario plog --mutation unfenced
1 canary_plog_partial canary:50 --scenario plog --mutation partial
1 canary_plog_overwrite canary:50 --scenario plog --mutation overwrite
1 canary_plog_batch_duplicates canary:100 --scenario plog --mutation batch_duplicates
1 canary_plog_missed_ring canary:100 --scenario plog --mutation missed_ring
1 canary_plog_snapshot_skipped canary:50 --scenario plog --mutation snapshot_skipped
1 canary_plog_prune_ignores_cursors canary:400 --scenario plog --mutation prune_ignores_cursors
1 canary_plog_lost_ack_rejected canary:100 --scenario plog --mutation lost_ack_rejected
1 canary_plog_drain_refuses_queued canary:50 --scenario plog --mutation drain_refuses_queued
1 canary_plog_gain_waits_unbounded canary:50 --scenario plog --mutation gain_waits_unbounded
1 canary_plog_head_own_transaction canary:8 --scenario plog --mutation head_own_transaction
1 canary_plog_load_from_start canary:8 --scenario plog --mutation load_from_start
8 secrets pass --scenario secrets
2 secrets_twice pass --scenario secrets --twice
1 canary_secrets_paths_ignored canary:20 --scenario secrets --mutation paths_ignored
1 canary_secrets_debug_shows_value canary:20 --scenario secrets --mutation debug_shows_value
1 canary_secrets_ambiguity_ignored canary:100 --scenario secrets --mutation ambiguity_ignored
8 live pass --scenario live
2 live_twice pass --scenario live --twice
1 canary_live_settle_drops_deletes canary:20 --scenario live --mutation settle_drops_deletes
1 canary_live_settle_keeps_start canary:20 --scenario live --mutation settle_keeps_start
1 canary_live_resume_skips_first canary:50 --scenario live --mutation resume_skips_first
1 canary_live_floor_ignored canary:20 --scenario live --mutation floor_ignored
1 canary_live_rebase_skipped canary:20 --scenario live --mutation rebase_skipped
1 canary_live_snapshot_skips_row canary:20 --scenario live --mutation snapshot_skips_row
1 canary_live_snapshot_at_head canary:20 --scenario live --mutation snapshot_at_head
1 canary_live_outline_leaks canary:20 --scenario live --mutation outline_leaks
1 canary_live_encode_every_frame canary:20 --scenario live --mutation encode_every_frame
1 canary_live_rebase_drops_touched canary:100 --scenario live --mutation rebase_drops_touched
1 canary_live_repeats_reapplied canary:20 --scenario live --mutation repeats_reapplied
1 canary_live_ack_before_commit canary:20 --scenario live --mutation ack_before_commit
1 canary_live_drop_on_ack canary:20 --scenario live --mutation drop_on_ack
1 canary_live_unknown_refuses canary:20 --scenario live --mutation unknown_refuses
1 canary_live_ack_early canary:20 --scenario live --mutation ack_early
1 canary_live_instance_per_socket canary:20 --scenario live --mutation instance_per_socket
1 canary_live_overload_keeps_frames canary:20 --scenario live --mutation overload_keeps_frames
1 canary_live_coalesce_drops_frame canary:20 --scenario live --mutation coalesce_drops_frame
1 canary_live_rebuild_skips_first canary:20 --scenario live --mutation rebuild_skips_first
8 controlplane pass --scenario controlplane --ops 2000
2 controlplane_twice pass --scenario controlplane --ops 1500 --twice
1 canary_controlplane_claim_ignores_lease canary:32 --scenario controlplane --ops 300 --mutation claim_ignores_lease
1 canary_controlplane_post_overwrites canary:32 --scenario controlplane --ops 300 --mutation post_overwrites
1 canary_controlplane_next_ignores_rank canary:32 --scenario controlplane --ops 300 --mutation next_ignores_rank
1 canary_controlplane_budget_skips_inflight canary:64 --scenario controlplane --ops 300 --mutation budget_skips_inflight
1 canary_controlplane_wake_dropped canary:32 --scenario controlplane --ops 300 --mutation wake_dropped
1 canary_controlplane_goal_finished_early canary:32 --scenario controlplane --ops 300 --mutation goal_finished_early
1 canary_controlplane_spawn_retry_renames canary:32 --scenario controlplane --ops 300 --mutation spawn_retry_renames
8 partitions pass --scenario partitions
2 partitions_twice pass --scenario partitions --twice
1 canary_partitions_unfenced canary:64 --scenario partitions --mutation unfenced
1 canary_partitions_claim_keeps_epoch canary:64 --scenario partitions --mutation claim_keeps_epoch
1 canary_partitions_waits_for_free canary:64 --scenario partitions --mutation waits_for_free
1 canary_partitions_keeps_moved canary:64 --scenario partitions --mutation keeps_moved
1 canary_partitions_assign_by_index canary:64 --scenario partitions --mutation assign_by_index
1 canary_partitions_replays_in_flight canary:64 --scenario partitions --mutation replays_in_flight
1 canary_partitions_double_claim canary:64 --scenario partitions --mutation double_claim
1 canary_partitions_lost_claim canary:64 --scenario partitions --mutation lost_claim
1 canary_partitions_unbounded_load canary:64 --scenario partitions --mutation unbounded_load
8 lease pass --scenario lease
2 lease_twice pass --scenario lease --twice
1 canary_lease_claim_keeps_epoch canary:64 --scenario lease --mutation claim_keeps_epoch
1 canary_lease_release_drops_cursor canary:400 --scenario lease --mutation release_drops_cursor
1 canary_lease_renew_ignores_epoch canary:400 --scenario lease --mutation renew_ignores_epoch
1 canary_lease_claim_skips_grace canary:64 --scenario lease --mutation claim_skips_grace
1 canary_lease_keyed_reentrant canary:64 --scenario lease --mutation keyed_reentrant
1 canary_lease_keyed_skips_expiry canary:64 --scenario lease --mutation keyed_skips_expiry
1 canary_lease_claim_steals_live canary:64 --scenario lease --mutation claim_steals_live
1 canary_lease_write_skips_head_cas canary:64 --scenario lease --mutation write_skips_head_cas
1 canary_lease_commit_locks_lease canary:64 --scenario lease --mutation commit_locks_lease
4 held_await pass --scenario held_await
1 held_await_twice pass --scenario held_await --twice
1 canary_held_await_held_across_await canary:64 --scenario held_await --mutation held_across_await
1 canary_held_await_waits_unbounded canary:64 --scenario held_await --mutation waits_unbounded
1 canary_held_await_mutex_semaphore canary:64 --scenario held_await --mutation mutex_semaphore
4 durable pass --scenario durable
1 durable_twice pass --scenario durable --twice
1 canary_durable_write_skips_fence canary:64 --scenario durable --mutation write_skips_fence
1 canary_durable_claim_steals_live canary:16 --scenario durable --mutation claim_steals_live
1 canary_durable_claim_skips_grace canary:16 --scenario durable --mutation claim_skips_grace
1 canary_durable_purge_skips_grace canary:2000 --scenario durable --mutation purge_skips_grace
1 canary_durable_commit_skips_revive canary:400 --scenario durable --mutation commit_skips_revive
1 canary_durable_collect_fences_owner canary:16 --scenario durable --mutation collect_fences_owner
1 canary_durable_purge_unbatched canary:16 --scenario durable --mutation purge_unbatched
1 canary_durable_purge_skips_deadline canary:64 --scenario durable --mutation purge_skips_deadline
1 canary_durable_payload_missing_untyped canary:4 --scenario durable --mutation payload_missing_untyped
1 canary_durable_wrapped_source_skipped canary:4 --scenario durable --mutation wrapped_source_skipped
1 canary_durable_purge_finishes_early canary:16 --scenario durable --mutation purge_finishes_early
4 scale pass --scenario scale
1 scale_twice pass --scenario scale --twice
1 canary_scale_global_lock canary:16 --scenario scale --mutation global_lock
1 canary_scale_row_per_record canary:16 --scenario scale --mutation row_per_record
1 canary_scale_one_node canary:16 --scenario scale --mutation one_node
1 canary_scale_double_claim canary:16 --scenario scale --mutation double_claim
1 scale_skewed pass --scenario scale --load skewed
1 scale_skewed_twice pass --scenario scale --load skewed --twice
1 canary_scale_ignore_hot canary:16 --scenario scale --load skewed --mutation ignore_hot
8 mcp_events pass --scenario mcp_events
2 mcp_events_twice pass --scenario mcp_events --twice
1 canary_mcp_events_skip_event_dedupe canary:16 --scenario mcp_events --mutation skip_event_dedupe
1 canary_mcp_events_skip_cursor_advance_on_heartbeat canary:16 --scenario mcp_events --mutation skip_cursor_advance_on_heartbeat
1 canary_mcp_events_skip_webhook_sig_check canary:16 --scenario mcp_events --mutation skip_webhook_sig_check
1 canary_mcp_events_skip_task_input_dedupe canary:16 --scenario mcp_events --mutation skip_task_input_dedupe
1 canary_mcp_events_terminal_task_overwritten canary:16 --scenario mcp_events --mutation terminal_task_overwritten
4 computer_fast pass --scenario computer_fast
1 computer_fast_twice pass --scenario computer_fast --twice
1 canary_computer_fast_accept_stale_frame canary:16 --scenario computer_fast --mutation accept_stale_frame
1 canary_computer_fast_accept_reordered_frame canary:16 --scenario computer_fast --mutation accept_reordered_frame
1 canary_computer_fast_skip_focus_check canary:16 --scenario computer_fast --mutation skip_focus_check
1 canary_computer_fast_replay_uncertain canary:16 --scenario computer_fast --mutation replay_uncertain
1 canary_computer_fast_ignore_interrupt canary:16 --scenario computer_fast --mutation ignore_interrupt
1 canary_computer_fast_allow_sensitive_app canary:16 --scenario computer_fast --mutation allow_sensitive_app
1 canary_computer_fast_skip_confirmation canary:16 --scenario computer_fast --mutation skip_confirmation
1 canary_computer_fast_blind_sleep_only canary:16 --scenario computer_fast --mutation blind_sleep_only
1 canary_computer_fast_stale_process_cache canary:16 --scenario computer_fast --mutation stale_process_cache
1 canary_computer_fast_stale_window_resize canary:16 --scenario computer_fast --mutation stale_window_resize
1 canary_computer_fast_unbounded_frame_queue canary:16 --scenario computer_fast --mutation unbounded_frame_queue
1 canary_computer_fast_drop_steer_event canary:16 --scenario computer_fast --mutation drop_steer_event
1 canary_computer_fast_replay_duplicate_handoff canary:16 --scenario computer_fast --mutation replay_duplicate_handoff
1 canary_computer_fast_admit_after_retire canary:16 --scenario computer_fast --mutation admit_after_retire
'
default_known='
'
discovered_weight=8
discovered_twice_weight=2

usage() {
  echo "usage: cfo.sh run | supervise | install | upload | triage | summary [HOURS] | failures [HOURS]" >&2
  exit 2
}

now() { date +%s; }

json_text() {
  printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e 's/\t/\\t/g' | tr -d '\r' | tr '\n' ' '
}

record() {
  printf '%s\n' "$1" >>"$results"
}

random_seed() {
  local raw
  raw=$(od -An -N8 -tu8 /dev/urandom | tr -d ' ')
  echo $(( raw & seed_mask ))
}

fetch_and_build() {
  mkdir -p "$root/bins"
  if [ ! -d "$root/nanocode/.git" ]; then
    git clone -q "$remote" "$root/nanocode" || return 1
  fi
  git -C "$root/nanocode" fetch -q origin "$branch" || return 1
  local sha
  sha=$(git -C "$root/nanocode" rev-parse FETCH_HEAD) || return 1
  if [ -x "$root/bins/$sha/nanocode-sim" ]; then
    echo "$sha"
    return 0
  fi
  git -C "$root/nanocode" checkout -q --detach "$sha" || return 1
  local started log
  started=$(now)
  log=$root/build.log
  if ! (cd "$root/nanocode" && CARGO_TARGET_DIR=$root/target CARGO_BUILD_JOBS=$build_jobs NANOCODE_SHARE_GENERICS=lib \
    taskset -c "$build_cpus" cargo build --locked --release -p nanocode-sim) >"$log" 2>&1; then
    record "{\"time\":$started,\"commit\":\"$sha\",\"scenario\":\"build\",\"ok\":false,\"wall_secs\":$(( $(now) - started )),\"message\":\"$(json_text "$(tail -20 "$log")")\"}"
    return 1
  fi
  mkdir -p "$root/bins/$sha"
  cp "$root/target/release/nanocode-sim" "$root/bins/$sha/nanocode-sim"
  housekeep
  record "{\"time\":$started,\"commit\":\"$sha\",\"scenario\":\"build\",\"ok\":true,\"wall_secs\":$(( $(now) - started ))}"
  echo "$sha"
}

load_table() {
  local bin=$1 table scenarios scenario
  if [ -f "$root/table" ]; then
    table=$(cat "$root/table")
  else
    table=$default_table
  fi
  scenarios=$("$bin" 2>&1 | grep -o -- '--scenario [a-z_|]*' | head -1 | sed 's/--scenario //')
  for scenario in $(echo "$scenarios" | tr '|' ' '); do
    if ! echo "$table" | grep -q -- "--scenario $scenario\( \|$\)"; then
      table="$table
$discovered_weight $scenario pass --scenario $scenario
$discovered_twice_weight ${scenario}_twice pass --scenario $scenario --twice"
    fi
  done
  local line mutation
  while read -r line scenario mutation; do
    scenario=${scenario#scenario=}
    mutation=${mutation#mutation=}
    [ "$line" = MUTATION ] && [ -n "$mutation" ] && [ "$mutation" != none ] || continue
    if ! echo "$table" | grep -q -- "--scenario $scenario .*--mutation $mutation\( \|$\)"; then
      table="$table
1 canary_${scenario}_$mutation canary --scenario $scenario --mutation $mutation"
    fi
  done < <("$bin" --mutations 2>/dev/null)
  names=() weights=() kinds=() flags=()
  while read -r weight name kind rest; do
    [ -z "$weight" ] && continue
    case $weight in \#*) continue ;; esac
    scenario=$(echo "$rest" | sed -n 's/.*--scenario \([a-z_]*\).*/\1/p')
    if [ -n "$scenario" ] && ! echo "|$scenarios|" | grep -q "|$scenario|"; then
      continue
    fi
    names+=("$name")
    weights+=("$weight")
    kinds+=("$kind")
    flags+=("$rest")
  done <<<"$table"
}

pick() {
  local best=-1 best_cost=0 at cost
  for at in "${!names[@]}"; do
    cost=$(( (spent[at] * 1000) / weights[at] ))
    if [ "$best" -lt 0 ] || [ "$cost" -lt "$best_cost" ]; then
      best=$at
      best_cost=$cost
    fi
  done
  echo "$best"
}

known_failure() {
  local name=$1 line=$2 known prefix pattern
  if [ -f "$root/known" ]; then
    known=$(cat "$root/known")
  else
    known=$default_known
  fi
  while read -r prefix pattern; do
    [ -z "$prefix" ] && continue
    case $prefix in \#*) continue ;; esac
    case $name in "$prefix"*) ;; *) continue ;; esac
    case $line in *"$pattern"*) return 0 ;; esac
  done <<<"$known"
  return 1
}

run_job() {
  local at=$1 sha=$2 bin=$3 seed=$4 count=$5
  local name=${names[$at]} kind=${kinds[$at]} flags=${flags[$at]}
  local end=$(( seed + count )) out started status wall ok passed failed message timed_out caught=0 floor=1
  out=$(mktemp "$root/tmp/job.XXXXXX")
  started=$(now)
  timeout --verbose --signal=KILL "$job_secs_max" taskset -c "$fuzz_cpus" "$bin" --seeds "$seed..$end" $flags >"$out" 2>&1
  status=$?
  wall=$(( $(now) - started ))
  timed_out=false
  if grep -q '^timeout: sending signal KILL to command' "$out"; then
    timed_out=true
  else
    case $status in
      129 | 130 | 137 | 143)
        echo "$name seed $seed: killed from outside (exit $status: a service restart or out of memory), not recorded" >&2
        rm -f "$out"
        echo "$wall skipped"
        return 0
        ;;
    esac
  fi
  passed=$(grep '^RESULT' "$out" | sed -n 's/.* passed=\([0-9]*\).*/\1/p' | tail -1)
  failed=$(grep '^RESULT' "$out" | sed -n 's/.* failed=\([0-9]*\).*/\1/p' | tail -1)
  passed=${passed:-0}
  failed=${failed:-0}
  ok=false
  message=""
  case $kind in
    pass | pass:*) [ "$status" -eq 0 ] && ok=true ;;
    canary*)
      caught=$(sed -n 's/^MUTATION .* caught by \([0-9]*\) seeds.*/\1/p' "$out" | tail -1)
      floor=1
      case $kind in canary:*:*) floor=${kind#canary:*:}; floor=${floor%%:*} ;; esac
      [ "$status" -eq 0 ] && [ "${caught:-0}" -ge "$floor" ] && ok=true
      ;;
  esac
  if [ "$timed_out" = true ]; then
    message="killed: timeout after ${job_secs_max}s"
  elif [ "$ok" = false ] && [ "${caught:-0}" -gt 0 ]; then
    message="MUTATION caught by $caught seeds, below the floor of $floor"
  elif [ "$ok" = false ]; then
    message=$(grep -m1 '^FAIL\|^MUTATION\|panicked\|^error' "$out")
    [ -z "$message" ] && message="exit $status: $(tail -3 "$out")"
  fi
  local replay="$bin --seeds $seed..$end $flags" known=false line log_name=""
  [ "$ok" = false ] && log_name=$started-$name-$seed.log
  if [ "$ok" = false ] && [ "${kind%%:*}" = pass ] && [ "$failed" -gt 0 ] && grep -q '^FAIL' "$out"; then
    known=true
    while read -r line; do
      known_failure "$name" "$line" || { known=false; break; }
    done < <(grep '^FAIL' "$out")
  fi
  record "{\"time\":$started,\"commit\":\"$sha\",\"scenario\":\"$name\",\"kind\":\"$kind\",\"seed\":$seed,\"count\":$count,\"ok\":$ok,\"known\":$known,\"exit\":$status,\"timed_out\":$timed_out,\"passed\":$passed,\"failed\":$failed,\"wall_secs\":$wall,\"log\":\"$log_name\",\"replay\":\"$(json_text "$replay")\",\"message\":\"$(json_text "$message")\"}"
  if [ "${kind%%:*}" = pass ]; then
    grep '^FAIL' "$out" | head -32 | while read -r line; do
      local failing command seen=false
      known_failure "$name" "$line" && seen=true
      failing=$(echo "$line" | sed -n 's/^FAIL seed=\([0-9]*\).*/\1/p')
      command=$(echo "$line" | sed -n 's/.*:: replay: nanocode-sim//p')
      record "{\"time\":$started,\"commit\":\"$sha\",\"scenario\":\"$name\",\"kind\":\"seed\",\"seed\":${failing:-0},\"count\":1,\"ok\":false,\"known\":$seen,\"log\":\"$log_name\",\"replay\":\"$(json_text "$bin$command")\",\"message\":\"$(json_text "$line")\"}"
    done
  fi
  if [ "$ok" = false ]; then
    mkdir -p "$logs"
    cp "$out" "$logs/$started-$name-$seed.log"
  fi
  rm -f "$out"
  echo "$wall"
}

refill() {
  local at
  for at in "${!names[@]}"; do
    spent[at]=${spent[at]:-0}
    batch[at]=$(cat "$root/state/${names[$at]}.batch" 2>/dev/null || echo "$batch_first")
  done
}

run() {
  mkdir -p "$root/tmp" "$root/state"
  local started sha bin last_refresh deadline building="" uploading="" at
  started=$(now)
  deadline=$(( started + budget_secs ))
  sha=$(fetch_and_build) || sha=$(ls -t "$root/bins" 2>/dev/null | head -1)
  [ -z "$sha" ] && { echo "no nanocode-sim binary built" >&2; return 1; }
  bin=$root/bins/$sha/nanocode-sim
  spent=() batch=()
  load_table "$bin"
  refill
  declare -A running=()
  last_refresh=$started
  while :; do
    local t
    t=$(now)
    if [ -z "$building" ] && [ $(( t - last_refresh )) -ge "$refresh_secs" ] && [ "$t" -lt "$deadline" ]; then
      last_refresh=$t
      ( fetch_and_build >"$root/tmp/build.sha" ) &
      building=$!
      if [ -z "$uploading" ]; then
        ( upload; triage ) >"$root/tmp/upload.log" 2>&1 &
        uploading=$!
      fi
    fi
    while [ "${#running[@]}" -lt "$workers" ] && [ "$(now)" -lt "$deadline" ]; do
      at=$(pick)
      local count=${batch[$at]}
      case ${kinds[$at]} in
        canary) count=$canary_seeds ;;
        canary:*) count=${kinds[$at]#canary:}; count=${count%%:*} ;;
      esac
      local seed
      seed=$(random_seed)
      spent[at]=$(( spent[at] + job_secs_target ))
      ( wall=$(run_job "$at" "$sha" "$bin" "$seed" "$count"); echo "$at $count $wall" >"$root/tmp/done.$BASHPID" ) &
      running[$!]=$at
    done
    [ "${#running[@]}" -eq 0 ] && [ -z "$building" ] && [ -z "$uploading" ] && break
    local finished=""
    wait -n -p finished
    if [ -n "$uploading" ] && [ "$finished" = "$uploading" ]; then
      uploading=""
      continue
    fi
    if [ -n "$building" ] && [ "$finished" = "$building" ]; then
      local next
      next=$(cat "$root/tmp/build.sha" 2>/dev/null)
      if [ -n "$next" ] && [ "$next" != "$sha" ] && [ -x "$root/bins/$next/nanocode-sim" ]; then
        sha=$next
        bin=$root/bins/$sha/nanocode-sim
        load_table "$bin"
        refill
      fi
      building=""
      continue
    fi
    if [ -n "$finished" ] && [ -n "${running[$finished]+x}" ]; then
      unset "running[$finished]"
      local done_file=$root/tmp/done.$finished
      if [ -f "$done_file" ]; then
        local job_at job_count job_wall job_skipped scaled
        read -r job_at job_count job_wall job_skipped <"$done_file"
        rm -f "$done_file"
        spent[job_at]=$(( spent[job_at] - job_secs_target + job_wall ))
        [ -n "$job_skipped" ] && continue
        scaled=$(( job_count * job_secs_target / (job_wall > 0 ? job_wall : 1) ))
        [ "$scaled" -gt $(( job_count * 2 )) ] && scaled=$(( job_count * 2 ))
        [ "$scaled" -lt "$seeds_min" ] && scaled=$seeds_min
        [ "$scaled" -gt "$seeds_max" ] && scaled=$seeds_max
        batch[job_at]=$scaled
        echo "$scaled" >"$root/state/${names[$job_at]}.batch"
      fi
    fi
  done
}

supervise() {
  mkdir -p "$root"
  trap 'kill 0' EXIT INT TERM
  while :; do
    if [ -f "$root/nanocode/bin/nanocode-sim/cfo.sh" ]; then
      cp "$root/nanocode/bin/nanocode-sim/cfo.sh" "$root/cfo.run.sh"
    else
      cp "$here/cfo.sh" "$root/cfo.run.sh"
    fi
    bash "$root/cfo.run.sh" run || sleep 10
  done
}

install() {
  mkdir -p "$HOME/.config/systemd/user" "$root"
  cp "$here/cfo.sh" "$root/cfo.sh"
  cat >"$HOME/.config/systemd/user/nanocode-cfo.service" <<EOF
[Unit]
Description=nanocode-sim continuous fuzzing of nanocode $branch

[Service]
Environment=NANOCODE_CFO_ROOT=$root
Environment=PATH=$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=/bin/bash $root/cfo.sh supervise
Restart=always
RestartSec=10
MemoryMax=$memory_max
KillMode=control-group
Nice=10
CPUAffinity=$build_cpus $fuzz_cpus

[Install]
WantedBy=default.target
EOF
  systemctl --user daemon-reload
  systemctl --user enable nanocode-cfo.service
  systemctl --user restart nanocode-cfo.service
}

field_awk='
function field(name,   pattern, value) {
  pattern = "\"" name "\":(\"([^\"\\\\]|\\\\.)*\"|[^,}]*)"
  if (!match($0, pattern)) return ""
  value = substr($0, RSTART + length(name) + 3, RLENGTH - length(name) - 3)
  gsub(/^"|"$/, "", value)
  return value
}'

merge_awk='
function see(commit, time) {
  if (!(commit in seen) || time < seen[commit]) seen[commit] = time
}
function add_failure(key, seed, time, replay, message, known, logname, more,   n) {
  n = kept[key] + 0
  if (n < failures_kept) {
    f_seed[key, n] = seed
    f_time[key, n] = time
    f_replay[key, n] = replay
    f_message[key, n] = message
    f_known[key, n] = known
    f_log[key, n] = logname
    f_more[key, n] = more
    kept[key] = n + 1
  } else {
    f_more[key, failures_kept - 1] += 1 + more
  }
}
function stats(key, kind, runs, count, failed, bad, known, killed, first, last) {
  kinds[key] = kind
  r_runs[key] += runs
  r_seeds[key] += count
  r_failed[key] += failed
  r_bad[key] += bad
  r_known[key] += known
  r_killed[key] += killed
  if (!(key in r_first) || first < r_first[key]) r_first[key] = first
  if (last > r_last[key]) r_last[key] = last
}
{
  type = field("type")
  commit = field("commit")
  if (type == "machine") {
    if (field("host") != host) machines[field("host")] = field("time")
    next
  }
  if (commit == "") next
  time = field("time") + 0
  if (time > 0) see(commit, time)
  if (type == "commit") {
    if (field("build") != "") build[commit] = field("build")
    if (field("build_message") != "") build_message[commit] = field("build_message")
    next
  }
  if (type == "fuzzer") {
    stats(commit SUBSEP field("fuzzer"), field("kind"), field("runs"), field("seeds"), field("failed_seeds"), field("failed_runs"), field("known_runs"), field("killed_runs"), field("first") + 0, field("last") + 0)
    next
  }
  if (type == "failure") {
    key = commit SUBSEP field("fuzzer")
    add_failure(key, field("seed"), time, field("replay"), field("message"), field("known"), field("log"), field("more") + 0)
    if (field("reproduced") != "") triage[key, field("seed")] = "\"reproduced\":" field("reproduced") ",\"first_bad\":\"" field("first_bad") "\",\"last_good\":\"" field("last_good") "\""
    next
  }
  scenario = field("scenario")
  kind = field("kind")
  if (scenario == "build") {
    build[commit] = field("ok") == "true" ? "ok" : "failed"
    if (field("ok") != "true") build_message[commit] = field("message")
    next
  }
  key = commit SUBSEP scenario
  if (kind == "triage") {
    triage[key, field("seed")] = "\"reproduced\":" field("reproduced") ",\"first_bad\":\"" field("first_bad") "\",\"last_good\":\"" field("last_good") "\""
    next
  }
  if (kind == "seed") {
    add_failure(key, field("seed"), time, field("replay"), field("message"), field("known"), field("log"), 0)
    next
  }
  ok = field("ok") == "true"
  known = field("known") == "true"
  stats(key, kind ~ /^canary/ ? "canary" : "pass", 1, field("count"), field("failed"), !ok && !known, !ok && known, field("exit") == "137", time, time)
  if (!ok && (kind ~ /^canary/ || field("failed") + 0 == 0 || field("message") !~ /^FAIL/))
    add_failure(key, field("seed"), time, field("replay"), field("message"), field("known"), field("log"), 0)
}
END {
  n = 0
  for (commit in seen) order[++n] = seen[commit] "\t" commit
  asort(order, order, "@val_str_desc")
  for (i = 1; i <= n && i <= commits_kept; i++) {
    split(order[i], parts, "\t")
    keep[parts[2]] = 1
  }
  printf "{\"type\":\"machine\",\"host\":\"%s\",\"time\":%d}\n", host, now
  for (machine in machines) printf "{\"type\":\"machine\",\"host\":\"%s\",\"time\":%d}\n", machine, machines[machine]
  for (commit in keep) printf "{\"type\":\"commit\",\"commit\":\"%s\",\"time\":%d,\"build\":\"%s\",\"build_message\":\"%s\"}\n", commit, seen[commit], build[commit], build_message[commit]
  for (key in kinds) {
    split(key, parts, SUBSEP)
    if (!(parts[1] in keep)) continue
    printf "{\"type\":\"fuzzer\",\"commit\":\"%s\",\"fuzzer\":\"%s\",\"kind\
[stdout cut after its first 131072 bytes: the command printed 144465 bytes in all, stdout and stderr together, and /tmp/nanocode/01a23ac1-0ea8-7000-bf9e-2f8228fcd8f9/tasks/b839k4yg4.output holds them]
