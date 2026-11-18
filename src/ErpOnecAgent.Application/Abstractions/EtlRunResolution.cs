namespace ErpOnecAgent.Application.Abstractions;

/// <summary>E6: a batch of a run that ERP has not acknowledged to the agent — what the operator checks at ERP before R1.</summary>
public sealed record EtlUnacknowledgedBatch(Guid BatchId, string EntityName, string Status, string? QuarantineCode, int SendAttempts, string? LastOutcome);

// R1 DARK storage contract: attested manual resolution of failed/blocked ETL runs
// (etl-ownership-upload-design.md §8, migration 010). The store verifies the durable
// preconditions; the exclusive-maintenance procedure (workers stopped AND drained) and
// the remote verification at ERP are operator attestations it records but cannot prove.

/// <summary>What may happen after resolution.</summary>
public enum EtlRunResolutionDecision
{
    /// <summary>Nothing is retried; the work is abandoned.</summary>
    Abandon,
    /// <summary>A new command/job or schedule tick may redo the work from the committed watermarks.</summary>
    Retry,
    /// <summary>The next run for these entities must be a new full baseline.</summary>
    Rebaseline
}

/// <summary>
/// One resolution request. <see cref="WorkersQuiesced"/> must be true: it attests that
/// dispatchers and upload workers were stopped and drained — blocking new admissions is
/// not quiescence. <see cref="RemoteVerification"/> states what was verified at ERP.
/// </summary>
public sealed record EtlRunResolutionRequest(
    Guid RunId,
    string OperatorId,
    EtlRunResolutionDecision Decision,
    string RemoteVerification,
    bool WorkersQuiesced);

/// <summary>The immutable resolution record written in the resolution commit.</summary>
public sealed record EtlRunResolutionRecord(
    Guid RunId,
    Guid ResolutionId,
    DateTimeOffset ResolvedAtUtc,
    string OperatorId,
    EtlRunResolutionDecision Decision,
    string RemoteVerification,
    string PriorStatus,
    string? PriorConflictCode,
    int OwnershipReleased,
    int BatchesFenced);

/// <summary>Why a resolution was refused. Every refusal writes nothing.</summary>
public enum EtlRunResolutionRefusal
{
    /// <summary>No such run.</summary>
    RunNotFound,
    /// <summary>The run is not failed or blocked (active, succeeded or cancelled runs are never resolved).</summary>
    RunNotResolvable,
    /// <summary>A send attempt of the run is still 'admitted' — its outcome is unknown and a sender may still act.</summary>
    AdmittedSendAttempt,
    /// <summary>A batch of the run is still 'uploading'. A legacy ledger-less send whose batch was already dead-lettered by a block is NOT visible here — until cutover it is covered only by the workers-quiesced attestation.</summary>
    BatchInFlight,
    /// <summary>The run still holds an extraction claim fence.</summary>
    LiveExtractionClaim,
    /// <summary>The run still holds a completion claim fence.</summary>
    LiveCompletionClaim,
    /// <summary>The run's job is still pending, deferred or running.</summary>
    LiveJobDispatch
}

/// <summary>
/// Typed outcome of <c>ResolveEtlRunAsync</c>. <c>Resolved</c> committed, in ONE
/// transaction: the resolution record, <c>etl_runs.resolved_at_utc</c>, remaining
/// pre-acknowledgement batches fenced (dead_letter, quarantine_code RUN_BLOCKED,
/// last_error RUN_RESOLVED), and the run's epoch-bound active ownership released
/// ('manual_release'). The job stays blocked (never finished); watermarks are untouched.
/// <c>AlreadyResolved</c> returns the existing record with zero writes; <c>SameRequest</c>
/// tells whether the repeated request carried the same operator, decision and verification.
/// <c>Refused</c> writes nothing.
/// </summary>
public abstract record EtlRunResolutionOutcome
{
    private EtlRunResolutionOutcome() { }
    public sealed record Resolved(EtlRunResolutionRecord Record) : EtlRunResolutionOutcome;
    public sealed record AlreadyResolved(EtlRunResolutionRecord Record, bool SameRequest) : EtlRunResolutionOutcome;
    public sealed record Refused(EtlRunResolutionRefusal Reason) : EtlRunResolutionOutcome;
}

/// <summary>A04: what the startup auto-recovery did with one interrupted run.</summary>
public enum EtlAutoRecoveryResult
{
    /// <summary>Resolved (R1, system operator) and the same work queued as a new run.</summary>
    Requeued,
    /// <summary>A scheduled run: resolved; its schedule key is free for the next scheduled run.</summary>
    ScheduledReleased,
    /// <summary>The chain of recoveries reached the limit; the run waits for a manual R1.</summary>
    LimitReached,
    /// <summary>R1 refused (e.g. an admitted send attempt); nothing was written.</summary>
    Refused
}

/// <summary>A06: a run blocked at completion that the agent may recover once ERP answers again.</summary>
public sealed record EtlCompletionRecoveryCandidate(Guid RunId, string ConflictCode);

/// <summary>A06: what a reopen of a run blocked COMPLETION_ATTEMPTS_EXHAUSTED did.</summary>
public enum EtlCompletionReopenOutcome
{
    /// <summary>Back to 'completing'; the completion worker replays the stored complete.</summary>
    Reopened,
    /// <summary>ERP has not answered since the run was blocked; nothing changed.</summary>
    ErpNotYetReachable,
    /// <summary>Etl:MaxCompletionReopens reached; left for the operator (R1).</summary>
    LimitReached,
    /// <summary>Not (or no longer) a reopenable run; nothing changed.</summary>
    NotEligible
}

/// <summary>One outcome of <c>AutoRecoverInterruptedRunsAsync</c>.</summary>
public sealed record EtlAutoRecovery(Guid RunId, EtlAutoRecoveryResult Result, Guid? NewRunId, int Attempt, EtlRunResolutionRefusal? RefusalReason, bool InterruptionNoticeQueued = false);

/// <summary>A04b: a queued closing complete for an interrupted run (exact bytes to send).</summary>
public sealed record EtlInterruptionNotice(Guid RunId, string PayloadJson, int AttemptCount);

public enum EtlInterruptionNoticeStatus { Pending, Sent, Refused, Exhausted }

/// <summary>1.3.17: when A05 may next verify and retry a blocked run (its block time and recovery attempt).</summary>
public sealed record EtlRunRetryState(Guid RunId, DateTimeOffset BlockedAtUtc, int RecoveryAttempt);

/// <summary>
/// 1.3.17 (user decision 2026-11-18, ERP to-onec/0192): a reset of stuck runs — by the agent after
/// <c>Etl:AutoResetAfterHours</c> or by the ERP command <c>etl_reset</c>.
/// </summary>
/// <param name="RunIds">Only these runs; null = every unresolved run blocked at or before <paramref name="BlockedBeforeUtc"/>.</param>
/// <param name="FullRun">The full run queued after the reset (current configuration); null = none.</param>
public sealed record EtlResetRequest(
    string OperatorId,
    string Reason,
    DateTimeOffset BlockedBeforeUtc,
    IReadOnlyList<Guid>? RunIds,
    EtlJobAcceptanceRequest? FullRun,
    string? CurrentSourceNamespace);

/// <summary>One run of a reset: resolved (abandon) or refused with the reason.</summary>
public sealed record EtlResetRun(Guid RunId, string Status, string? ConflictCode, DateTimeOffset? BlockedAtUtc, EtlRunResolutionRefusal? RefusalReason);

/// <summary>What a reset did. <paramref name="FullRunId"/>: the queued full run, or the pending full run already queued.</summary>
public sealed record EtlResetOutcome(IReadOnlyList<EtlResetRun> Runs, Guid? FullRunId, bool FullRunAlreadyQueued)
{
    public int Resolved => Runs.Count(static run => run.RefusalReason is null);
}
