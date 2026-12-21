using System.Text.Json;
using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Domain.Etl;
using Microsoft.Data.Sqlite;

namespace ErpOnecAgent.Infrastructure.Persistence.Sqlite;

// A04 (user decision 2026-09-29, option A): an extraction interrupted by a process stop is not
// resumed mid-entity (1C OData cannot keyset on GUID keys; $skip resumes are unsafe). Instead,
// at startup the agent resolves the interrupted run through R1 as the system operator and, for
// a manual job, re-queues the same work as a new run — resolution and re-queue in ONE commit.
public sealed partial class SqliteAgentStore
{
    internal const string AutoRecoveryOperator = "agent:auto-recovery";
    internal const string AutoRecoveryVerification =
        "none: automatic A04 recovery after a process restart; the run was interrupted during extraction and no batch send outcome was unknown";

    /// <inheritdoc cref="IAgentStore.AutoRecoverInterruptedRunsAsync"/>
    public async Task<IReadOnlyList<EtlAutoRecovery>> AutoRecoverInterruptedRunsAsync(int maxChain, DateTimeOffset nowUtc, CancellationToken cancellationToken, string? currentSourceNamespace = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxChain, 1);
        var candidates = new List<Guid>();
        await using (var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false))
        await using (var select = connection.CreateCommand())
        {
            select.CommandText = "SELECT run_id FROM etl_runs WHERE status='blocked' AND finalize_conflict_code='INTERRUPTED_NO_CHECKPOINT' AND resolved_at_utc IS NULL ORDER BY created_at_utc, run_id;";
            await using var reader = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false)) candidates.Add(Guid.Parse(reader.GetString(0)));
        }

        var outcomes = new List<EtlAutoRecovery>();
        foreach (var runId in candidates)
            outcomes.Add(await AutoRecoverRunAsync(runId, InterruptedCause, maxChain, nowUtc, currentSourceNamespace, cancellationToken).ConfigureAwait(false));
        return outcomes;
    }

    // ---------- A05 (user decision 2026-10-01, to-onec/0066): an unknown send outcome verified at ERP ----------

    internal const string UnknownOutcomeRecoveryOperator = "agent:auto-verify";

    /// <inheritdoc cref="IAgentStore.GetUnknownOutcomeRunsAsync"/>
    public async Task<IReadOnlyList<Guid>> GetUnknownOutcomeRunsAsync(CancellationToken cancellationToken)
    {
        var runs = new List<Guid>();
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText = $"""
            SELECT run_id FROM etl_runs r
            WHERE r.status='blocked' AND r.resolved_at_utc IS NULL
              AND (r.finalize_conflict_code='UPLOAD_OUTCOME_UNKNOWN' OR (r.finalize_conflict_code='UPLOAD_ATTEMPTS_EXHAUSTED' AND {OnlyNotStoredExhaustion}))
            ORDER BY r.created_at_utc, r.run_id;
            """;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false)) runs.Add(Guid.Parse(reader.GetString(0)));
        return runs;
    }

    // 1.3.15 (user decision 2026-10-27): a run blocked UPLOAD_ATTEMPTS_EXHAUSTED only because ERP
    // answered every attempt of the exhausted batch(es) 503 BATCH_NOT_STORED_RETRYABLE — ERP attested
    // each time that it stored nothing — is recovered by A05 like an unknown outcome. Any other cause
    // of exhaustion (a missing spool file, a failing precheck) stays for the operator.
    private const string OnlyNotStoredExhaustion = """
        EXISTS (SELECT 1 FROM etl_batches q WHERE q.run_id=r.run_id AND q.quarantine_code='UPLOAD_ATTEMPTS_EXHAUSTED')
        AND NOT EXISTS (SELECT 1 FROM etl_batches q JOIN etl_batch_send_attempts a ON a.batch_id=q.batch_id
                        WHERE q.run_id=r.run_id AND q.quarantine_code='UPLOAD_ATTEMPTS_EXHAUSTED'
                          AND NOT (a.outcome='precheck_failed' AND a.last_error LIKE 'REMOTE_NOT_STORED%'))
        """;

    /// <inheritdoc cref="IAgentStore.RecoverVerifiedUnknownOutcomeRunAsync"/>
    public async Task<EtlAutoRecovery> RecoverVerifiedUnknownOutcomeRunAsync(Guid runId, string remoteVerification, int maxChain, DateTimeOffset nowUtc, CancellationToken cancellationToken, string? currentSourceNamespace = null, int batchesStoredAtErp = 0)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxChain, 1);
        ArgumentOutOfRangeException.ThrowIfNegative(batchesStoredAtErp);
        ArgumentException.ThrowIfNullOrWhiteSpace(remoteVerification);
        if (await IsNotStoredExhaustionAsync(runId, cancellationToken).ConfigureAwait(false))
            return await AutoRecoverRunAsync(runId, new RecoveryCause(UnknownOutcomeRecoveryOperator, remoteVerification, "UPLOAD_ATTEMPTS_EXHAUSTED",
                "Every send attempt of a batch was answered 503 BATCH_NOT_STORED_RETRYABLE: ERP stored nothing and was busy longer than the attempt limit.",
                batchesStoredAtErp), maxChain, nowUtc, currentSourceNamespace, cancellationToken).ConfigureAwait(false);
        return await AutoRecoverRunAsync(runId, new RecoveryCause(UnknownOutcomeRecoveryOperator, remoteVerification, "UPLOAD_OUTCOME_UNKNOWN",
            batchesStoredAtErp == 0
                ? "A batch send had an unknown outcome; ERP confirmed it did not store the batch."
                : "A batch send had an unknown outcome: the answer was lost, ERP confirmed it stored the batch. The run was cut short and is closed without being completed.",
            batchesStoredAtErp),
            maxChain, nowUtc, currentSourceNamespace, cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> IsNotStoredExhaustionAsync(Guid runId, CancellationToken cancellationToken)
    {
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM etl_runs r WHERE r.run_id=$run AND r.finalize_conflict_code='UPLOAD_ATTEMPTS_EXHAUSTED' AND {OnlyNotStoredExhaustion};";
        Add(command, "$run", runId.ToString("D"));
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), System.Globalization.CultureInfo.InvariantCulture) == 1;
    }

    // Why a run is recovered: the blocking code it must still carry, who resolves it with what
    // verification, the message of its closing complete, and how many of its batches ERP holds
    // although the agent never saw their acknowledgement.
    private sealed record RecoveryCause(string Operator, string Verification, string ConflictCode, string NoticeMessage, int StoredAtErp = 0);

    private static readonly RecoveryCause InterruptedCause = new(AutoRecoveryOperator, AutoRecoveryVerification, "INTERRUPTED_NO_CHECKPOINT", RunInterruptedMessage);

    private async Task<EtlAutoRecovery> AutoRecoverRunAsync(Guid runId, RecoveryCause cause, int maxChain, DateTimeOffset nowUtc, string? currentSourceNamespace, CancellationToken cancellationToken)
    {
        var now = nowUtc.ToUniversalTime().ToString("O");
        var runText = runId.ToString("D");
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        // The cause is re-checked inside the commit: the run may have been resolved (or blocked for
        // another reason) since it was selected.
        if (await ScalarLongAsync(connection, transaction,
                "SELECT COUNT(*) FROM etl_runs WHERE run_id=$run AND status='blocked' AND finalize_conflict_code=$code AND resolved_at_utc IS NULL;",
                cancellationToken, ("$run", runText), ("$code", cause.ConflictCode)).ConfigureAwait(false) != 1)
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return new EtlAutoRecovery(runId, EtlAutoRecoveryResult.Refused, null, 0, EtlRunResolutionRefusal.RunNotResolvable);
        }

        // The job of a manual run; a scheduled run has none (its schedule key is released by R1
        // and the scheduler creates the next run as usual).
        RecoverableJob? job = null;
        await using (var read = connection.CreateCommand())
        {
            read.Transaction = transaction;
            read.CommandText = """
                SELECT j.command_id, j.mode, j.entities_json, j.configuration_version, j.command_payload_hash, j.acceptance_result_json,
                       r.requested_entities_json, r.source_generation
                FROM etl_jobs j JOIN etl_runs r ON r.run_id=j.run_id
                WHERE j.run_id=$run;
                """;
            Add(read, "$run", runText);
            await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                job = new RecoverableJob(reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetInt64(3), reader.GetString(4),
                    reader.GetString(5), NullableString(reader, 6), NullableString(reader, 7));
        }

        var attempt = job is null ? 0 : RecoveryAttempt(job.AcceptanceResultJson) + 1;
        if (job is not null && attempt > maxChain)
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return new EtlAutoRecovery(runId, EtlAutoRecoveryResult.LimitReached, null, attempt - 1, null);
        }

        var resolution = await ResolveInTransactionAsync(connection, transaction,
            new EtlRunResolutionRequest(runId, cause.Operator, EtlRunResolutionDecision.Retry, cause.Verification, WorkersQuiesced: true),
            now, cancellationToken).ConfigureAwait(false);
        if (resolution is not EtlRunResolutionOutcome.Resolved)
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return new EtlAutoRecovery(runId, EtlAutoRecoveryResult.Refused, null, attempt, (resolution as EtlRunResolutionOutcome.Refused)?.Reason);
        }

        // A04b: ERP knows this run — queue the closing complete in the same commit, so ERP closes
        // the run at once instead of abandoning it after 24 h.
        var notice = await EnqueueInterruptionNoticeAsync(connection, transaction, runId, job?.CommandId, currentSourceNamespace, nowUtc, now,
            RunInterruptedCode, cause.NoticeMessage + (job is null ? ScheduledRedoMessage : RequeuedMessage), preferEntityFailure: false, cancellationToken, cause.StoredAtErp).ConfigureAwait(false);

        if (job is null)
        {
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return new EtlAutoRecovery(runId, EtlAutoRecoveryResult.ScheduledReleased, null, 0, null, notice);
        }

        // The same work as a new pending run + job: same mode, frozen entity definitions,
        // configuration version and source generation. The job gets a synthetic command id (no
        // ERP command stands behind it; nothing is ever delivered for it) and its immutable
        // acceptance JSON records the lineage, which bounds the chain.
        var newRunId = Guid.NewGuid();
        var newJobId = Guid.NewGuid();
        var syntheticCommandId = Guid.NewGuid();
        var originCommandId = RecoveryOriginCommand(job.AcceptanceResultJson) ?? job.CommandId;
        var acceptance = JsonSerializer.Serialize(new
        {
            recovery = new { recoveryOf = runId, recoveryAttempt = attempt, originCommandId, reason = cause.ConflictCode },
            data = new { accepted = true, runId = newRunId, mode = job.Mode }
        }, JsonOptions);
        await ExecuteAsync(connection, transaction, """
            INSERT INTO etl_runs(run_id,mode,requested_entities_json,status,started_at_utc,configuration_version,created_at_utc,updated_at_utc,row_version,source_generation)
            VALUES($run,$mode,$entities,'pending',NULL,$configVersion,$now,$now,1,$generation);
            """, cancellationToken,
            ("$run", newRunId.ToString("D")), ("$mode", job.Mode), ("$entities", job.RequestedEntitiesJson), ("$configVersion", job.ConfigurationVersion),
            ("$now", now), ("$generation", job.SourceGeneration)).ConfigureAwait(false);
        await ExecuteAsync(connection, transaction, """
            INSERT INTO etl_jobs(job_id,command_id,run_id,mode,entities_json,configuration_version,status,command_payload_hash,acceptance_result_json,created_at_utc,updated_at_utc,row_version)
            VALUES($job,$command,$run,$mode,$entities,$configVersion,'pending',$hash,$acceptance,$now,$now,1);
            """, cancellationToken,
            ("$job", newJobId.ToString("D")), ("$command", syntheticCommandId.ToString("D")), ("$run", newRunId.ToString("D")), ("$mode", job.Mode),
            ("$entities", job.EntitiesJson), ("$configVersion", job.ConfigurationVersion), ("$hash", job.CommandPayloadHash), ("$acceptance", acceptance), ("$now", now)).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return new EtlAutoRecovery(runId, EtlAutoRecoveryResult.Requeued, newRunId, attempt, null, notice);
    }

    internal const string RunInterruptedCode = "RUN_INTERRUPTED";
    private const string RunInterruptedMessage = "The agent process stopped during extraction.";
    // What happens to the work (ERP to-onec/0091): a manual run is re-queued at once, a scheduled
    // run has no job — nothing is queued, the next scheduled run reads the same changes.
    private const string RequeuedMessage = " The work was re-queued as a new run.";
    private const string ScheduledRedoMessage = " The next scheduled run redoes the work.";

    // complete v2 for an interrupted run (to-onec/0049, 0051): partial_success, EVERY frozen entity
    // of the run failed RUN_INTERRUPTED (so ERP publishes none of them; an entity never begun is
    // listed with zeros), batchesAcknowledged exactly the acknowledged batches. Only when ERP knows
    // the run: it acknowledged a batch, or — for a manual run — it accepted the command result
    // that carries the runId (ERP opens the run from it). Otherwise there is nothing to close.
    // preferEntityFailure: a failed run (to-onec/0063) reports each entity's own failure code
    // (e.g. DOMAIN_CHANGED at Begin) and falls back to the run code; an interrupted run reports
    // RUN_INTERRUPTED for every entity.
    internal static async Task<bool> EnqueueInterruptionNoticeAsync(SqliteConnection connection, SqliteTransaction transaction, Guid runId, string? jobCommandId,
        string? currentSourceNamespace, DateTimeOffset nowUtc, string now, string code, string message, bool preferEntityFailure, CancellationToken cancellationToken, int storedAtErp = 0)
    {
        var runText = runId.ToString("D");
        // storedAtErp: batches ERP confirmed it holds although their acknowledgement never arrived —
        // ERP counts them, so the closing complete must too (and ERP then knows the run).
        var acknowledged = storedAtErp + await ScalarLongAsync(connection, transaction,
            "SELECT COUNT(*) FROM etl_batches WHERE run_id=$run AND status IN ('acknowledged','deleted');",
            cancellationToken, ("$run", runText)).ConfigureAwait(false);
        var resultDelivered = jobCommandId is not null && await ScalarLongAsync(connection, transaction,
            "SELECT COUNT(*) FROM results_outbox WHERE command_id=$command AND status='acknowledged';",
            cancellationToken, ("$command", jobCommandId)).ConfigureAwait(false) > 0;
        if (acknowledged == 0 && !resultDelivered) return false;

        var run = await ReadRunRowAsync(connection, transaction, runId, cancellationToken).ConfigureAwait(false);
        if (run is null || !IsSupportedExtractionMode(run.Mode)) return false;
        // The run records its namespace at the first Begin; a run interrupted before any read has
        // none, and then the current binding is the identity ERP knows the agent by.
        if (!TryReadRunIdentity(run, out var identity) && run.SourceNamespace is not null) return false;
        identity ??= ErpOnecAgent.Application.Etl.OnecSourceBinding.ParseNamespace(currentSourceNamespace);
        if (identity is null) return false;

        var frozenJson = await ScalarStringAsync(connection, transaction,
            "SELECT COALESCE(r.resolved_entities_json, (SELECT j.entities_json FROM etl_jobs j WHERE j.run_id=r.run_id)) FROM etl_runs r WHERE r.run_id=$run;",
            cancellationToken, ("$run", runText)).ConfigureAwait(false);
        if (frozenJson is null) return false;
        var frozen = JsonSerializer.Deserialize<List<EtlEntityDefinition>>(frozenJson, JsonOptions) ?? [];
        var begun = (await ReadEntityRowsAsync(connection, transaction, runId, cancellationToken).ConfigureAwait(false))
            .ToDictionary(static entity => entity.EntityName, StringComparer.Ordinal);
        if (frozen.Count == 0 || begun.Keys.Any(name => frozen.All(definition => definition.EntityCode != name))) return false;
        var items = new List<object>(frozen.Count);
        long rowsRead = 0, batchesCreated = 0;
        foreach (var definition in frozen.OrderBy(static definition => definition.EntityCode, StringComparer.Ordinal))
        {
            begun.TryGetValue(definition.EntityCode, out var entity);
            var scope = entity is null
                ? definition.ReadScopeFor(run.Mode)
                : ReadScope(run.Mode, entity);
            if (scope is null) return false;
            rowsRead += entity?.RowsRead ?? 0;
            batchesCreated += entity?.BatchesCreated ?? 0;
            var entityCode = preferEntityFailure && !string.IsNullOrWhiteSpace(entity?.FailureCode) ? entity!.FailureCode! : code;
            var entityMessage = preferEntityFailure && !string.IsNullOrWhiteSpace(entity?.FailureCode) ? entity!.FailureMessage ?? message : message;
            items.Add(new CompletePayloadEntity(definition.EntityCode, "failed", scope, entity?.RowsRead ?? 0, entity?.BatchesCreated ?? 0, entityCode, entityMessage, entity?.SnapshotAtUtc));
        }
        var payload = JsonSerializer.Serialize(new CompletePayloadV2(
            runId, "partial_success", run.Mode, identity, run.SourceGeneration,
            rowsRead, batchesCreated, acknowledged, nowUtc.ToUniversalTime(), items.Count, items), JsonOptions);
        // One closing complete per run: a failed run already got its notice when it failed, and the
        // later reset of the same run keeps that one (production 2026-12-19/20: the second INSERT hit
        // the primary key and rolled back every reset).
        await ExecuteAsync(connection, transaction, """
            INSERT INTO etl_run_interruption_notices(run_id,payload_json,status,attempt_count,next_attempt_at_utc,last_error,created_at_utc,updated_at_utc)
            VALUES($run,$payload,'pending',0,$now,NULL,$now,$now)
            ON CONFLICT(run_id) DO NOTHING;
            """, cancellationToken, ("$run", runId.ToString("D")), ("$payload", payload), ("$now", now)).ConfigureAwait(false);
        return true;
    }

    /// <inheritdoc cref="IAgentStore.GetDueInterruptionNoticesAsync"/>
    public async Task<IReadOnlyList<EtlInterruptionNotice>> GetDueInterruptionNoticesAsync(int limit, DateTimeOffset nowUtc, CancellationToken cancellationToken)
    {
        var notices = new List<EtlInterruptionNotice>();
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT run_id,payload_json,attempt_count FROM etl_run_interruption_notices WHERE status='pending' AND (next_attempt_at_utc IS NULL OR next_attempt_at_utc <= $now) ORDER BY created_at_utc, run_id LIMIT $limit;";
        Add(command, "$now", nowUtc.ToUniversalTime().ToString("O")); Add(command, "$limit", limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            notices.Add(new EtlInterruptionNotice(Guid.Parse(reader.GetString(0)), reader.GetString(1), (int)reader.GetInt64(2)));
        return notices;
    }

    /// <inheritdoc cref="IAgentStore.RecordInterruptionNoticeAsync"/>
    public async Task RecordInterruptionNoticeAsync(Guid runId, EtlInterruptionNoticeStatus status, string? lastError, DateTimeOffset? nextAttemptAtUtc, CancellationToken cancellationToken)
    {
        var statusText = status switch
        {
            EtlInterruptionNoticeStatus.Pending => "pending",
            EtlInterruptionNoticeStatus.Sent => "sent",
            EtlInterruptionNoticeStatus.Refused => "refused",
            EtlInterruptionNoticeStatus.Exhausted => "exhausted",
            _ => throw new ArgumentOutOfRangeException(nameof(status))
        };
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText = "UPDATE etl_run_interruption_notices SET status=$status, attempt_count=attempt_count+1, next_attempt_at_utc=$next, last_error=$error, updated_at_utc=$now WHERE run_id=$run AND status='pending';";
        Add(command, "$status", statusText); Add(command, "$next", nextAttemptAtUtc?.ToUniversalTime().ToString("O")); Add(command, "$error", lastError);
        Add(command, "$now", UtcNow()); Add(command, "$run", runId.ToString("D"));
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    // The lineage stored in a recovery job's acceptance JSON; an ordinary acceptance has none.
    private static int RecoveryAttempt(string acceptanceJson)
    {
        using var document = JsonDocument.Parse(acceptanceJson);
        return document.RootElement.TryGetProperty("recovery", out var recovery) && recovery.TryGetProperty("recoveryAttempt", out var value) && value.TryGetInt32(out var attempt)
            ? attempt
            : 0;
    }

    private static string? RecoveryOriginCommand(string acceptanceJson)
    {
        using var document = JsonDocument.Parse(acceptanceJson);
        return document.RootElement.TryGetProperty("recovery", out var recovery) && recovery.TryGetProperty("originCommandId", out var value)
            ? value.GetString()
            : null;
    }

    private sealed record RecoverableJob(
        string CommandId, string Mode, string EntitiesJson, long ConfigurationVersion, string CommandPayloadHash,
        string AcceptanceResultJson, string? RequestedEntitiesJson, string? SourceGeneration);
}
