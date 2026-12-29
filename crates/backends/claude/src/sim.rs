use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    AbandonedCommitPoisons,
    DemandWaitsAnyPrefetch,
    PersistenceOnAdmissionLane,
    PersistIgnoresRevision,
    AbandonedPersistKeepsRevision,
    LendBlocksOwner,
    SteerWaitsConversation,
    SteerWaitsRound,
    AgentReopenReadsHistory,
    FirstTurnRestoresHistory,
    HandEnvironmentIgnored,
    FirstTurnRehydratesConversation,
    BufferRequestBody,
    IndexHoldsPayload,
    CodeOnlyToolsStayStatic,
    IdentifiedRefused,
    HoldSubscribesFirst,
    FoldResumeReadmits,
    CodeCallsDropped,
    KeptToolsStayStatic,
    CompactionStaysHarness,
    UnresolvedReadReportedUnknown,
    RetryReadmits,
    StandingUnrestored,
    ImagesKeptAsBlobs,
    InitialNoticeReopened,
    DeferredJournalOnStore,
    ReceiptsBelowWindow,
    CompactionForgetsLasting,
    ResumeEstimatesContext,
    AdmittedRunsUnjoined,
    SettledRoundUnreplayed,
    TokensAnchorUnrestored,
    ResumeForgetsUsage,
    ResumeDropsUsage,
    ReportedCallPriceIgnored,
    ResumeDropsRevision,
    FactsSteerUnwritten,
    FactsSteerFoldIgnored,
    FactsPlacedSteerCarried,
    FactsSteersUnconsumed,
    EscalationReplaySkipped,
    SummaryRefusalForgotten,
    CompactionPaceUnrestored,
    CompactionBeforeReplay,
    FactsChildInMemory,
    FactsRedispatches,
    FactsReconcileIgnored,
    FinalAnswerAsked,
    FactsStaleFoldKept,
    FoldedDateRefreshed,
    CompactionTasksStale,
    FactsModelUnrestored,
    ResumeUnadmitted,
    SplicedPromptDropped,
    MaxTokensKeepsThinking,
    FactsForkInMemory,
    FactsForkSeedSkipped,
    FactsDeferredChildInMemory,
    FactsAdmittedStale,
    FactsForkOverHistory,
    FactsChildUnrecorded,
    SplicedHarnessDeclined,
    PendingWireDrops,
    ScratchOpenedEagerly,
    ResumeSchemaSorted,
    WordSummaryTailUnread,
    SnapshotRecordStale,
    HistoryMirrorStale,
    SnapshotIndexStale,
    WireTypedKept,
    WireSeedUnverified,
    SnapshotNowUnwritten,
    FoldIndexedMidTurn,
    HistoryMirrorShared,
    SnapshotFrameUnchecked,
    SnapshotSlotsUnchecked,
    SnapshotIndexUnchecked,
    SnapshotColumnsUnchecked,
    WireBodyUnkept,
    SnapshotWireUnchecked,
    FoldedEffortDropped,
    HeadlessKeepaliveContinues,
    SnapshotDropsFold,
    CompactionUnrendered,
    SubagentInheritsFastMode,
    SubagentInheritsOneHourCache,
    FoldedCacheTtlDropped,
    ResumedCacheTtlUpgraded,
    FoldedRequestedAtDropped,
    FoldedPrefixDropped,
    FoldedDateStrictTtlMatch,
    BuildMismatchDropsPrefix,
    DynamicToolsMutateTemplate,
    CodeOnlyRebindMutatesTemplate,
    CompactionWithoutTemplate,
    ForkDropsOneHourCache,
    MessageThreadNotRestored,
    TurnThinkingStrippedByMidTurnUser,
    OpenAiForkChangesCacheKey,
    CompactionDropsEffortUpdates,
    CompactionLowersTopLevelEffort,
    SystemNoteStopsAtEffortUpdate,
    AppendedSystemNoteStopsAtEffortUpdate,
    SplicedSystemNoteStopsAtEffortUpdate,
    CompactionRewritesCachedMedia,
    CompactionDropsInstructions,
    ToolSchemaKeysUncanonicalized,
    BlobImageSizeUsesUrlLen,
    SubscriptionDropsDefaultOneHourCache,
    HostReadPdfDropped,
    CompactionDropsSteer,
    ArchivalImageRefused,
    SeededHistoryRefused,
    HeadlessHandHoldIgnoresSteer,
    CancelLeavesToolUnsettled,
    PromptImageUnbounded,
    CompactionSkippedOnResume,
    StoredNoticesIgnored,
    PostCompactContextDropped,
    PostCompactContextBeforeRetained,
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

#[doc(hidden)]
pub use crate::agent::images::{evict_images_counts_for_sim, evict_images_for_sim};

#[doc(hidden)]
#[doc(hidden)]
pub use crate::durability::fold::check_compaction_fold_for_sim;

#[doc(hidden)]
pub use crate::durability::fold::check_multimodal_tool_output_for_sim;

#[doc(hidden)]
pub use crate::instructions::headless_exec_description_for_sim;

#[cfg(not(target_family = "wasm"))]
#[doc(hidden)]
pub use crate::durability::fold::fold_cold_fixture_for_sim;

#[doc(hidden)]
pub use crate::durability::fold::fold_cold_reading_for_sim;

#[doc(hidden)]
pub fn claude_compacted_decision_for_sim(
    fold: &crate::durability::ClaudeFold,
    messages: Vec<nanocode_backend_claude_client::Message>,
) -> crate::durability::ClaudeDecision {
    crate::durability::ClaudeDecision::Compacted {
        messages,
        container: None,
        lasting: Box::new(fold.lasting(0, Default::default(), None)),
    }
}

#[doc(hidden)]
pub fn claude_compaction_steers_for_sim(
    fold: &crate::durability::ClaudeFold,
    check_steers: &[&str],
) -> (Vec<String>, Vec<String>, usize) {
    let pending = fold.pending_steers();
    let placed = check_steers
        .iter()
        .filter(|id| {
            matches!(
                fold.steer(id),
                Some(crate::durability::fold::SteerReceipt::Placed(_))
            )
        })
        .map(|id| (*id).to_owned())
        .collect();
    (pending, placed, fold.messages_len())
}

pub fn claude_fold_compacted_state_for_sim(
    fold: &crate::durability::ClaudeFold,
) -> (bool, bool, u32) {
    let standing = fold.standing();
    (
        fold.summary().is_some(),
        standing.suppressed,
        standing.rounds_since_compaction.into(),
    )
}

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}

#[cfg(not(nanocode_gates_only))]
pub(crate) fn reopened(builder: crate::ClaudeBuilder, notice: &str) -> crate::ClaudeBuilder {
    if !mutated(Mutation::InitialNoticeReopened) {
        return builder;
    }
    builder.initial_developer_notices(vec![(
        nanocode_platform::uuid_v7().to_string(),
        notice.to_owned(),
    )])
}

std::thread_local! {
    static FORMATS_RELEASED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

std::thread_local! {
    static COLD_SECTION_FORCED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub fn force_cold_section(forced: bool) {
    COLD_SECTION_FORCED.set(forced);
}

pub(crate) fn cold_section_forced() -> bool {
    COLD_SECTION_FORCED.get()
}

pub fn release_formats(released: bool) {
    FORMATS_RELEASED.set(released);
    assert_eq!(
        FORMATS_RELEASED.get(),
        released,
        "a seed's thread holds the Claude formats it released"
    );
}

pub(crate) fn formats_released() -> bool {
    FORMATS_RELEASED.get()
}

std::thread_local! {
    static REQUEST_BODIES_VERIFIED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub fn verify_request_bodies(verified: bool) {
    REQUEST_BODIES_VERIFIED.set(verified);
    assert_eq!(
        REQUEST_BODIES_VERIFIED.get(),
        verified,
        "a seed's thread holds whether it verifies request bodies"
    );
}

pub(crate) fn request_bodies_verified() -> bool {
    REQUEST_BODIES_VERIFIED.get()
}

std::thread_local! {
    static WORD_SUMMARY_MISSES: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

pub fn verify_word_summaries(verified: bool) {
    WORD_SUMMARY_MISSES.set(verified.then_some(0));
    assert_eq!(
        word_summaries_verified(),
        verified,
        "a seed's thread holds whether it verifies word summaries"
    );
}

#[must_use]
pub fn word_summary_misses() -> u64 {
    WORD_SUMMARY_MISSES.get().unwrap_or(0)
}

pub(crate) fn word_summaries_verified() -> bool {
    WORD_SUMMARY_MISSES.get().is_some()
}

pub(crate) fn word_summary_missed() {
    let missed = WORD_SUMMARY_MISSES.get().map(|misses| misses + 1);
    assert!(
        missed.is_some(),
        "only a verifying seed counts word summary misses"
    );
    WORD_SUMMARY_MISSES.set(missed);
}

std::thread_local! {
    static RECORDS_REPARSED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[must_use]
pub fn records_reparsed() -> u64 {
    RECORDS_REPARSED.with(std::cell::Cell::get)
}

#[cfg(not(nanocode_gates_only))]
pub(crate) fn reparsed() {
    RECORDS_REPARSED.with(|reparsed| reparsed.set(reparsed.get() + 1));
}

std::thread_local! {
    static INDEXED_MID_TURN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many times a facts-only fold on this thread was indexed while a turn was open, which
/// drops the messages the turn's next round reads.
#[must_use]
pub fn indexed_mid_turn() -> u64 {
    INDEXED_MID_TURN.with(std::cell::Cell::get)
}

pub(crate) fn indexed_open_turn() {
    INDEXED_MID_TURN.with(|indexed| indexed.set(indexed.get() + 1));
}

std::thread_local! {
    static SCRATCH_OPENED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[must_use]
pub fn scratch_opened() -> u64 {
    SCRATCH_OPENED.with(std::cell::Cell::get)
}

#[cfg(not(nanocode_gates_only))]
pub(crate) fn opened_scratch() {
    SCRATCH_OPENED.with(|opened| opened.set(opened.get() + 1));
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Loaded {
    pub keys: u64,
    pub bytes: u64,
}

std::thread_local! {
    static CONVERSATION_LOADED: std::cell::Cell<Loaded> = const {
        std::cell::Cell::new(Loaded { keys: 0, bytes: 0 })
    };
}

#[must_use]
pub fn conversation_loaded() -> Loaded {
    CONVERSATION_LOADED.with(std::cell::Cell::get)
}

#[cfg(not(nanocode_gates_only))]
pub(crate) fn loaded(keys: u64, bytes: u64) {
    CONVERSATION_LOADED.with(|loaded| {
        let before = loaded.get();
        let after = Loaded {
            keys: before.keys + keys,
            bytes: before.bytes + bytes,
        };
        assert!(after.keys >= before.keys, "loaded keys only grow");
        assert!(after.bytes >= before.bytes, "loaded bytes only grow");
        loaded.set(after);
    });
}

static KEEP_TASKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The prompt-cache keep tasks running in this process: one per live agent at most that keeps a
/// request, and none for an agent that was dropped.
#[must_use]
pub fn keep_tasks() -> u64 {
    KEEP_TASKS.load(Ordering::SeqCst)
}

/// Counts a keep task from its start until it ends.
pub(crate) struct KeepTask;

impl KeepTask {
    pub(crate) fn started() -> Self {
        KEEP_TASKS.fetch_add(1, Ordering::SeqCst);
        Self
    }
}

impl Drop for KeepTask {
    fn drop(&mut self) {
        KEEP_TASKS.fetch_sub(1, Ordering::SeqCst);
    }
}

std::thread_local! {
    static WIRED_BLOCKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub(crate) fn record_wired(blocks: usize) {
    WIRED_BLOCKS.set(WIRED_BLOCKS.get() + blocks as u64);
}

#[must_use]
pub fn wired_blocks() -> u64 {
    WIRED_BLOCKS.get()
}

static SMALL_LOOSE_BLOCKS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn small_loose_blocks(small: bool) {
    SMALL_LOOSE_BLOCKS.store(small, Ordering::Release);
}

#[must_use]
pub fn loose_blocks_small() -> bool {
    SMALL_LOOSE_BLOCKS.load(Ordering::Acquire)
}

static SECTIONS: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];

pub(crate) fn record_sections(parts: [u64; 8]) {
    for (held, part) in SECTIONS.iter().zip(parts) {
        held.store(part, Ordering::Relaxed);
    }
}

#[must_use]
pub fn sections_written() -> [u64; 8] {
    SECTIONS.each_ref().map(|held| held.load(Ordering::Relaxed))
}

std::thread_local! {
    static RESTORED_WITHOUT_WIRE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[must_use]
pub fn restored_without_wire_body() -> u64 {
    RESTORED_WITHOUT_WIRE.get()
}

pub(crate) fn restored_wire_body(present: bool) {
    if !present {
        RESTORED_WITHOUT_WIRE.set(RESTORED_WITHOUT_WIRE.get() + 1);
    }
}

std::thread_local! {
    static REFOLDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[must_use]
pub fn refolds() -> u64 {
    REFOLDS.get()
}

pub(crate) fn refolded() {
    REFOLDS.set(REFOLDS.get() + 1);
}

static WIRE_REBUILDS: AtomicU64 = AtomicU64::new(0);

#[must_use]
pub fn wire_rebuilds() -> u64 {
    WIRE_REBUILDS.load(Ordering::Acquire)
}

pub(crate) fn wire_rebuilt() {
    WIRE_REBUILDS.fetch_add(1, Ordering::AcqRel);
}

static ZSTD_DECOMPRESSED: AtomicU64 = AtomicU64::new(0);

#[must_use]
pub fn zstd_decompressed() -> u64 {
    ZSTD_DECOMPRESSED.load(Ordering::Acquire)
}

pub(crate) fn record_zstd_decompress() {
    ZSTD_DECOMPRESSED.fetch_add(1, Ordering::AcqRel);
}
