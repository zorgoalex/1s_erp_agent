using ErpOnecAgent.Domain.Etl;

namespace ErpOnecAgent.Application.Configuration;

public sealed class AgentOptions
{
    public const string SectionName = "Agent";
    public string AgentId { get; init; } = string.Empty;
    public string SiteId { get; init; } = string.Empty;
    public string DataDirectory { get; init; } = string.Empty;
    public string Environment { get; init; } = "Production";
    public int GracefulShutdownSeconds { get; init; } = 30;
    public int HeartbeatIntervalSeconds { get; init; } = 60;
    public int HealthCheckIntervalSeconds { get; init; } = 30;
    /// <summary>A07: ERP/local clock difference above which CLOCK_DRIFT is logged.</summary>
    public int MaxClockDriftSeconds { get; init; } = 30;
}

public sealed class ErpOptions
{
    public const string SectionName = "Erp";
    public string BaseUrl { get; init; } = string.Empty;
    public string ApiVersion { get; init; } = "v1";
    public int LongPollSeconds { get; init; } = 25;
    public string ClientCertificateThumbprint { get; init; } = string.Empty;
    public bool RequireClientCertificate { get; init; } = true;
    public bool AllowInsecureLoopbackForTesting { get; init; }
    public int RequestTimeoutSeconds { get; init; } = 60;
    /// <summary>
    /// How long one ordinary ERP call (heartbeat, session, configuration, command result) may wait for
    /// an answer. 30 s by agreement with ERP (to-onec/0101): its backend can be silent for some seconds
    /// right after a run completes, and 10 s made the heartbeat fail and the session reconnect. ERP
    /// calls the agent silent only after 180 s, so this does not delay any alert.
    /// </summary>
    public int AttemptTimeoutSeconds { get; init; } = 30;
    /// <summary>Budget of one ETL transfer call (batch upload up to 100 MB, run completion). Single attempt, never retried.</summary>
    public int TransferTimeoutSeconds { get; init; } = 300;
}

public sealed class OnecOptions
{
    public const string SectionName = "OneC";
    public string ODataBaseUrl { get; init; } = string.Empty;
    public string CommandApiBaseUrl { get; init; } = string.Empty;
    /// <summary>The read credential: OData, health and identity (ERPIntegration_ODataRead).</summary>
    public string CredentialSecretName { get; init; } = "onec-main";

    /// <summary>
    /// E5: the command credential for commands/execute and commands/{id}
    /// (ERPIntegration_CommandWrite + БазовыеПраваБСП), so the OData user stays read-only.
    /// Null: commands use <see cref="CredentialSecretName"/> (the pre-E5 single credential).
    /// </summary>
    public string? CommandCredentialSecretName { get; init; }

    /// <summary>The secret used for command calls.</summary>
    public string EffectiveCommandCredentialSecretName =>
        string.IsNullOrWhiteSpace(CommandCredentialSecretName) ? CredentialSecretName : CommandCredentialSecretName;

    public int HealthTimeoutSeconds { get; init; } = 5;
    public int RequestTimeoutSeconds { get; init; } = 30;
    /// <summary>
    /// true (default): every health check asks both the extension's GET health and OData. false: only
    /// GET health (it already reads the base's storage), and OData is taken as available when it
    /// answers; a real OData failure still shows in the next run. Each request is a 1C session with
    /// event-log records, so on a working base (read by people too) one request is preferable
    /// (1C side, to-svc/0060; user decision 2026-10-03), together with a longer
    /// Agent:HealthCheckIntervalSeconds (60–120).
    /// </summary>
    public bool HealthProbeOData { get; init; } = true;
    /// <summary>
    /// A daily interval of the computer's LOCAL time, "HH:mm-HH:mm" (may cross midnight), in which the
    /// agent sends nothing to 1C: no health check, no identity check, no run. Empty (default): no window.
    /// For a computer rebooted on a schedule while the file base is published (e.g. "04:45-05:15").
    /// </summary>
    public string? QuietWindowLocal { get; init; }
    /// <summary>A run is not started when the quiet window opens within this many minutes.</summary>
    public int QuietLeadMinutes { get; init; } = 10;

    /// <summary>
    /// The expected identity of the 1C source (extension 0.3.0+ GET identity), configured
    /// explicitly after the source was verified — never adopted from a first server
    /// response. Absent: no source namespace exists and the new ETL path cannot capture.
    /// </summary>
    public OnecSourceBindingOptions? SourceBinding { get; init; }
}

public sealed class OnecSourceBindingOptions
{
    public string DatabaseId { get; init; } = string.Empty;
    public string ExportEpoch { get; init; } = string.Empty;
    public string Environment { get; init; } = string.Empty;
    /// <summary>The OData service root the binding was verified for; must equal the normalized <see cref="OnecOptions.ODataBaseUrl"/>.</summary>
    public string ODataEndpoint { get; init; } = string.Empty;
}

public sealed class CommandOptions
{
    public const string SectionName = "Commands";
    public int MaxConcurrency { get; init; } = 1;
    public int DefaultTimeoutSeconds { get; init; } = 30;
    /// <summary>Canonical command payload limit agreed with ERP. The effective limit never exceeds
    /// 61440 (CommandPayloadPolicy clamps it), so an older 1 MiB override still starts.</summary>
    public int MaxPayloadBytes { get; init; } = 61_440;
    public int MaxOperationalAttempts { get; init; } = 12;
    /// <summary>
    /// Maximum status-lookup (resolution) attempts before the outcome stays explicitly unknown and is dead-lettered for manual investigation.
    /// Applied dynamically through the execution-options factory; values &lt;= 0 fall back to 24 (the historical default) so legacy construction keeps working.
    /// </summary>
    public int MaxLookupAttempts { get; init; } = 24;
    /// <summary>
    /// Maximum POST attempts per command (fresh sends and NotFound re-sends share this budget) before explicit unknown-result dead-letter.
    /// Applied dynamically through the execution-options factory; values &lt;= 0 fall back to 12 (the historical default).
    /// </summary>
    public int MaxPostAttempts { get; init; } = 12;
    /// <summary>Conservative documented age limit for resolving a command result, measured from the persistent first-send timestamp (never overwritten on retries).</summary>
    public int MaxResolutionAgeHours { get; init; } = 72;
    public int RetryBaseDelaySeconds { get; init; } = 2;
    public int RetryMaxDelaySeconds { get; init; } = 300;
    public IReadOnlyList<string> SupportedTypes { get; init; } = [];
    /// <summary>
    /// Stage-only redelivery test (agent-bridge to-erp/0044, to-onec/0045, to-onec/0047): the first
    /// <c>received</c> of a freshly leased <c>integration_probe</c> is withheld and the first delivery
    /// of its result is postponed by this many seconds, so ERP's lease expires and the same command is
    /// leased again (and acknowledged then) before the result arrives. 0 (default) disables it; it is
    /// honoured only when <c>OneC:SourceBinding:Environment</c> is <c>test</c>, and capped at 600.
    /// </summary>
    public int TestHoldProbeResultSeconds { get; init; }
}

public sealed class EtlOptions
{
    public const string SectionName = "Etl";
    public bool Enabled { get; init; } = true;
    public bool RunOnStartup { get; init; }
    public int IntervalMinutes { get; init; } = 60;
    /// <summary>
    /// Scheduled runs are pinned to the clock: every interval counted from the Unix epoch plus this many
    /// minutes (60 and 1 = minute :01 UTC of every hour), whenever the service was started.
    /// <see cref="EtlSchedule.Unaligned"/> (-1) keeps the old "start + N × interval" schedule.
    /// </summary>
    public int ScheduleOffsetMinutes { get; init; } = 1;
    /// <summary>
    /// User decision 2026-10-02: the first start of a new agent version runs the scheduled sync at
    /// once instead of waiting for the next clock slot, so an update is checked on real data right
    /// away. Later starts of the same version follow the clock.
    /// </summary>
    public bool RunAfterUpdate { get; init; } = true;
    /// <summary>
    /// The computer with 1C reboots (nightly at a fixed hour, sometimes during the day). When the agent
    /// starts and finds that a clock slot passed while it was down, it runs the scheduled sync at once
    /// instead of waiting for the next slot.
    /// </summary>
    public bool CatchUpMissedRun { get; init; } = true;
    /// <summary>
    /// When an interrupted scheduled run is closed automatically (reboot during extraction, or a batch
    /// send ERP confirmed it did not store), its work is redone at once — at most once per clock slot —
    /// instead of at the next slot.
    /// </summary>
    public bool RedoInterruptedScheduledRun { get; init; } = true;
    public int SafetyLagSeconds { get; init; } = 30;
    public int DefaultPageSize { get; init; } = 500;
    public int OverlapMinutes { get; init; } = 10;
    public int MaxConcurrentRequests { get; init; } = 1;
    /// <summary>E3: one upload at a time by default (agreed with ERP, to-erp/0003 §3).</summary>
    public int MaxConcurrentBatchUploads { get; init; } = 1;
    /// <summary>Durable bound on ADMITTED batch send attempts (O2 send ledger, decision D1). Uncertain outcomes never retry, so this bounds ledger-proven-unsent (precheck_failed) admissions; persisted on the batch at first claim with identical-value enforcement.</summary>
    public int MaxBatchUploadAttempts { get; init; } = 5;
    /// <summary>C1: bound on completion sends of one run (F1 completion_max_attempts); exhaustion blocks the run.</summary>
    public int MaxRunCompletionAttempts { get; init; } = 20;
    public int TargetBatchUncompressedBytes { get; init; } = 10 * 1024 * 1024;
    /// <summary>A10: hard bound on one OData page response body (bytes, after decompression); exceeding it fails the read.
    /// The page is parsed as a whole, so peak memory is a small multiple of this value (parse buffer plus
    /// token metadata); the validated maximum is 256 MB.</summary>
    public long MaxODataPageBytes { get; init; } = 64L * 1024 * 1024;
    /// <summary>A10: hard bound on one OData record's JSON text (bytes).</summary>
    public int MaxODataRowBytes { get; init; } = 8 * 1024 * 1024;
    /// <summary>A10c: retries of one OData page after a transient failure (network, timeout, 408/429/5xx); 0 disables.
    /// Reading is idempotent and no row of a failed page has been yielded, so a retry cannot duplicate rows.</summary>
    public int ODataPageRetries { get; init; } = 3;
    /// <summary>A10c: first retry delay; doubles per attempt.</summary>
    public int ODataRetryBaseDelayMilliseconds { get; init; } = 1000;
    /// <summary>Set after binding by the service (EtlEntityConfiguration): the binder cannot build the positional record reliably.</summary>
    public IReadOnlyList<EtlEntityDefinition> Entities { get; set; } = [];
    /// <summary>
    /// A04: at startup an interrupted run (INTERRUPTED_NO_CHECKPOINT, no unknown send outcome) is
    /// resolved by the agent and, for a manual job, re-queued as a new run with the same frozen
    /// entities. This bounds the chain of such recoveries of one original run; 0 disables it (the
    /// run then waits for a manual R1 as before).
    /// </summary>
    public int MaxAutoRecoveries { get; init; } = 3;
    /// <summary>
    /// A05, the "stored" case (stage run c499c546, 2026-10-02): the answer to a batch upload was lost
    /// but ERP confirms it stored the batch. true (default): the run is closed as interrupted — the
    /// stored batch counted as acknowledged, never re-sent — and its work redone, like the "not
    /// stored" case. false: the run is left blocked for the operator (R1), as before 1.3.6.
    /// </summary>
    public bool RecoverStoredUnknownOutcome { get; init; } = true;

    /// <summary>
    /// 1.3.17 (user decision 2026-11-18, production stop 12–18.11): when ERP confirmed that no batch of
    /// a blocked run is stored, retrying is provably safe, so A05 retries without a chain limit. The
    /// pause before each retry starts at this many seconds and doubles per attempt.
    /// </summary>
    public int NotStoredRetryInitialDelaySeconds { get; init; } = 30;
    /// <summary>1.3.17: the longest pause between two A05 retries of a not-stored run.</summary>
    public int NotStoredRetryMaxDelayMinutes { get; init; } = 60;
    /// <summary>
    /// 1.3.17 (user decision 2026-11-18, ERP to-onec/0192): a run unresolved for this many hours is
    /// reset by the agent itself — abandoned (R1, operator agent:auto-reset), its entities released,
    /// its dead letters kept as evidence — and a new full run is queued. 0 disables the reset.
    /// </summary>
    public int AutoResetAfterHours { get; init; } = 24;

    /// <summary>
    /// A06: how many times a run blocked COMPLETION_ATTEMPTS_EXHAUSTED is reopened (same stored
    /// complete replayed) after ERP becomes reachable again. 0 = never (operator R1, as before A06).
    /// </summary>
    public int MaxCompletionReopens { get; init; } = 3;
    /// <summary>
    /// V1: verify every full read (readScope "full") with $count before and after and an
    /// independent key-only pass; the verdict goes into complete as completeness. A failed or
    /// impossible check never fails the entity — it only marks it unverified.
    /// </summary>
    public bool VerifyFullReads { get; init; } = true;
}

public sealed class StorageOptions
{
    public const string SectionName = "Storage";
    public long MaxSpoolBytes { get; init; } = 10L * 1024 * 1024 * 1024;
    public long MaxSqliteBytes { get; init; } = 2L * 1024 * 1024 * 1024;
    public long MaxBatchCompressedBytes { get; init; } = 100L * 1024 * 1024;
    public long MinimumReservedBytesForCommands { get; init; } = 1L * 1024 * 1024 * 1024;
    public int CompletedCommandRetentionDays { get; init; } = 30;
    public int AcknowledgedBatchRetentionDays { get; init; } = 7;
    /// <summary>
    /// Spool hygiene: files of batches never delivered — dead-lettered batches of a closed run, and
    /// files in spool/quarantine — are deleted after this many days. Files of sensitive entities
    /// (deleteBatchAfterAck) are deleted at once regardless.
    /// </summary>
    public int FailedBatchRetentionDays { get; init; } = 7;
    public int BackupRetentionCount { get; init; } = 7;
    public int MaintenanceIntervalHours { get; init; } = 6;
}

public sealed class RemoteAgentConfiguration
{
    public string Mode { get; init; } = "Normal";
    public IReadOnlyList<string> CommandTypes { get; init; } = [];
    public IReadOnlyList<EtlEntityDefinition> EtlEntities { get; init; } = [];
    public int EtlIntervalMinutes { get; init; } = 60;
    /// <summary>E3: opaque ERP source generation token; frozen on each run at creation.</summary>
    public string? SourceGeneration { get; init; }
}
