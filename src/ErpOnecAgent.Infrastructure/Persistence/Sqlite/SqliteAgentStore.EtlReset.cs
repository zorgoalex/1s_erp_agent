using System.Globalization;
using System.Text;
using System.Text.Json;
using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Domain.Common;
using Microsoft.Data.Sqlite;

namespace ErpOnecAgent.Infrastructure.Persistence.Sqlite;

// 1.3.17 (user decision 2026-11-18, after the production stop of 12–18.11; ERP to-onec/0192): the
// agent never waits for a person forever. A stuck run is reset — R1 abandon by a system operator,
// entities released, a new full run queued — by the agent after Etl:AutoResetAfterHours, or at once
// by the ERP command etl_reset. Duplicates are no risk: ERP batches are idempotent by batchId, ERP
// never publishes an abandoned run, and the new full run carries new batch ids.
public sealed partial class SqliteAgentStore
{
    /// <inheritdoc cref="IAgentStore.GetRunRetryStateAsync"/>
    public async Task<EtlRunRetryState?> GetRunRetryStateAsync(Guid runId, CancellationToken cancellationToken)
    {
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT COALESCE(r.finished_at_utc, r.updated_at_utc, r.created_at_utc), (SELECT j.acceptance_result_json FROM etl_jobs j WHERE j.run_id=r.run_id)
            FROM etl_runs r WHERE r.run_id=$run;
            """;
        Add(command, "$run", runId.ToString("D"));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false)) return null;
        var acceptance = NullableString(reader, 1);
        return new EtlRunRetryState(runId, ParseDate(reader.GetString(0)), acceptance is null ? 0 : RecoveryAttempt(acceptance));
    }

    /// <inheritdoc cref="IAgentStore.ResetStuckRunsAsync"/>
    public async Task<EtlResetOutcome> ResetStuckRunsAsync(EtlResetRequest request, DateTimeOffset nowUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.OperatorId);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Reason);
        if (request.FullRun is not null) ValidateAcceptanceRequest(request.FullRun);

        var candidates = new List<(Guid RunId, string? Code, DateTimeOffset BlockedAt)>();
        await using (var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false))
        await using (var select = connection.CreateCommand())
        {
            select.CommandText = """
                SELECT r.run_id, r.finalize_conflict_code, COALESCE(r.finished_at_utc, r.updated_at_utc, r.created_at_utc)
                FROM etl_runs r
                WHERE r.status IN ('blocked','failed') AND r.resolved_at_utc IS NULL
                  AND NOT EXISTS (SELECT 1 FROM etl_run_resolutions x WHERE x.run_id=r.run_id)
                ORDER BY r.created_at_utc, r.run_id;
                """;
            await using var reader = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                candidates.Add((Guid.Parse(reader.GetString(0)), NullableString(reader, 1), ParseDate(reader.GetString(2))));
        }

        var selected = request.RunIds is { } ids
            ? candidates.Where(run => ids.Contains(run.RunId)).ToList()
            : candidates.Where(run => run.BlockedAt <= request.BlockedBeforeUtc).ToList();
        var runs = new List<EtlResetRun>();
        // An explicitly named run that is not unresolved is reported, never silently skipped.
        if (request.RunIds is { } named)
            foreach (var missing in named.Where(id => candidates.All(run => run.RunId != id)).Distinct())
                runs.Add(new EtlResetRun(missing, "refused", null, null, EtlRunResolutionRefusal.RunNotResolvable));

        var now = nowUtc.ToUniversalTime().ToString("O");
        foreach (var run in selected)
        {
            var verification = string.Create(CultureInfo.InvariantCulture,
                $"{request.Reason} Run unresolved since {run.BlockedAt:O} ({run.Code ?? "no code"}). Abandoned without re-sending: ERP batches are idempotent by batchId and ERP never publishes an abandoned run (to-onec/0192).");
            await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            var resolution = await ResolveInTransactionAsync(connection, transaction,
                new EtlRunResolutionRequest(run.RunId, request.OperatorId, EtlRunResolutionDecision.Abandon, verification, WorkersQuiesced: true),
                now, cancellationToken).ConfigureAwait(false);
            if (resolution is not EtlRunResolutionOutcome.Resolved)
            {
                await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                runs.Add(new EtlResetRun(run.RunId, "refused", run.Code, run.BlockedAt,
                    (resolution as EtlRunResolutionOutcome.Refused)?.Reason ?? EtlRunResolutionRefusal.RunNotResolvable));
                continue;
            }
            var jobCommand = await ScalarStringAsync(connection, transaction, "SELECT command_id FROM etl_jobs WHERE run_id=$run;",
                cancellationToken, ("$run", run.RunId.ToString("D"))).ConfigureAwait(false);
            // ERP closes its side of the run at once (A04b) when it knows the run.
            await EnqueueInterruptionNoticeAsync(connection, transaction, run.RunId, jobCommand, request.CurrentSourceNamespace, nowUtc, now,
                RunInterruptedCode, ResetNoticeMessage, preferEntityFailure: false, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            runs.Add(new EtlResetRun(run.RunId, "abandoned", run.Code, run.BlockedAt, null));
        }

        if (request.FullRun is null || runs.All(static run => run.RefusalReason is not null))
            return new EtlResetOutcome(runs, null, false);
        var (fullRunId, alreadyQueued) = await QueueResetFullRunAsync(request, runs, nowUtc, cancellationToken).ConfigureAwait(false);
        return new EtlResetOutcome(runs, fullRunId, alreadyQueued);
    }

    private const string ResetNoticeMessage = "The run was stuck and has been reset by the agent; a new full run redoes the work.";

    // One new full run with the current configuration, queued like an A04 re-queue: a synthetic
    // command id (no ERP command stands behind it; nothing is ever delivered for it) and the reset
    // recorded in the job's acceptance JSON. A full run already pending (e.g. ERP's nightly
    // start_full_sync that waited behind the stuck run) does the same work, so none is added.
    private async Task<(Guid RunId, bool AlreadyQueued)> QueueResetFullRunAsync(EtlResetRequest request, IReadOnlyList<EtlResetRun> runs, DateTimeOffset nowUtc, CancellationToken cancellationToken)
    {
        var full = request.FullRun!;
        var now = nowUtc.ToUniversalTime().ToString("O");
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var pending = await ScalarStringAsync(connection, transaction,
            "SELECT run_id FROM etl_jobs WHERE mode=$mode AND status IN ('pending','deferred') ORDER BY created_at_utc LIMIT 1;",
            cancellationToken, ("$mode", full.Mode)).ConfigureAwait(false);
        if (pending is not null)
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return (Guid.Parse(pending), true);
        }

        var runId = Guid.NewGuid();
        var acceptance = JsonSerializer.Serialize(new
        {
            reset = new { by = request.OperatorId, reason = request.Reason, runs = runs.Where(static run => run.RefusalReason is null).Select(static run => run.RunId).ToArray() },
            data = new { accepted = true, runId, mode = full.Mode }
        }, JsonOptions);
        var entitiesJson = JsonSerializer.Serialize(full.Entities, JsonOptions);
        var entityCodesJson = JsonSerializer.Serialize(full.Entities.Select(static entity => entity.EntityCode).ToArray(), JsonOptions);
        await ExecuteAsync(connection, transaction, """
            INSERT INTO etl_runs(run_id,mode,requested_entities_json,status,started_at_utc,configuration_version,created_at_utc,updated_at_utc,row_version,source_generation)
            VALUES($run,$mode,$entities,'pending',NULL,$configVersion,$now,$now,1,$generation);
            """, cancellationToken,
            ("$run", runId.ToString("D")), ("$mode", full.Mode), ("$entities", entityCodesJson), ("$configVersion", full.ConfigurationVersion),
            ("$now", now), ("$generation", full.SourceGeneration)).ConfigureAwait(false);
        await ExecuteAsync(connection, transaction, """
            INSERT INTO etl_jobs(job_id,command_id,run_id,mode,entities_json,configuration_version,status,command_payload_hash,acceptance_result_json,created_at_utc,updated_at_utc,row_version)
            VALUES($job,$command,$run,$mode,$entities,$configVersion,'pending',$hash,$acceptance,$now,$now,1);
            """, cancellationToken,
            ("$job", Guid.NewGuid().ToString("D")), ("$command", Guid.NewGuid().ToString("D")), ("$run", runId.ToString("D")), ("$mode", full.Mode),
            ("$entities", entitiesJson), ("$configVersion", full.ConfigurationVersion),
            ("$hash", PayloadHasher.ComputeBytes(Encoding.UTF8.GetBytes(acceptance))), ("$acceptance", acceptance), ("$now", now)).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return (runId, false);
    }
}
