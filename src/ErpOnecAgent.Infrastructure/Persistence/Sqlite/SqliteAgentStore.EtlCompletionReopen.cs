using ErpOnecAgent.Application.Abstractions;
using Microsoft.Data.Sqlite;

namespace ErpOnecAgent.Infrastructure.Persistence.Sqlite;

// A06 (user decision 2026-10-01; ERP to-onec/0073): a run whose complete could not reach ERP within
// the attempt budget (an ERP outage longer than ~2.5 h) is reopened for completion once ERP is
// reachable again — the SAME stored complete bytes are replayed (ERP answers 204 if it already took
// them). A run ERP has closed itself (409 RUN_GENERATION_CLOSED / RUN_CLOSED / RUN_UNKNOWN at completion or,
// since 1.3.14, at a batch upload) is
// resolved locally without a resend; the next scheduled run redoes the work.
public sealed partial class SqliteAgentStore
{
    internal const string CompletionExhaustedCode = "COMPLETION_ATTEMPTS_EXHAUSTED";
    internal const string ClosedAtErpOperator = "agent:erp-closed";

    /// <inheritdoc cref="IAgentStore.GetCompletionRecoveryCandidatesAsync"/>
    public async Task<IReadOnlyList<EtlCompletionRecoveryCandidate>> GetCompletionRecoveryCandidatesAsync(CancellationToken cancellationToken)
    {
        var runs = new List<EtlCompletionRecoveryCandidate>();
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT run_id, finalize_conflict_code FROM etl_runs
            WHERE status='blocked' AND resolved_at_utc IS NULL
              AND (finalize_conflict_code IN ('RUN_GENERATION_CLOSED','RUN_CLOSED','RUN_UNKNOWN')
                   OR (finalize_conflict_code='COMPLETION_ATTEMPTS_EXHAUSTED' AND complete_payload_json IS NOT NULL))
            ORDER BY created_at_utc, run_id;
            """;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            runs.Add(new EtlCompletionRecoveryCandidate(Guid.Parse(reader.GetString(0)), reader.GetString(1)));
        return runs;
    }

    /// <inheritdoc cref="IAgentStore.ReopenExhaustedCompletionAsync"/>
    public async Task<EtlCompletionReopenOutcome> ReopenExhaustedCompletionAsync(Guid runId, int maxReopens, DateTimeOffset erpReachableAtUtc, DateTimeOffset nowUtc, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxReopens, 1);
        var runText = runId.ToString("D");
        var now = nowUtc.ToUniversalTime().ToString("O");
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        string? finishedAt = null;
        long reopens = 0;
        var eligible = false;
        await using (var read = connection.CreateCommand())
        {
            read.Transaction = transaction;
            read.CommandText = """
                SELECT finished_at_utc, completion_reopen_count FROM etl_runs
                WHERE run_id=$run AND status='blocked' AND finalize_conflict_code='COMPLETION_ATTEMPTS_EXHAUSTED'
                  AND resolved_at_utc IS NULL AND complete_payload_json IS NOT NULL;
                """;
            Add(read, "$run", runText);
            await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                eligible = true;
                finishedAt = NullableString(reader, 0);
                reopens = reader.GetInt64(1);
            }
        }
        // Every batch must be acknowledged: only then is the stored complete the run's whole story.
        if (eligible && await ScalarLongAsync(connection, transaction,
                "SELECT COUNT(*) FROM etl_batches WHERE run_id=$run AND status NOT IN ('acknowledged','deleted');",
                cancellationToken, ("$run", runText)).ConfigureAwait(false) != 0)
            eligible = false;
        if (!eligible)
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return EtlCompletionReopenOutcome.NotEligible;
        }
        // ERP must have answered AFTER the run was blocked; otherwise a reopen would just burn
        // another attempt budget against an ERP that is still away.
        if (finishedAt is null || ParseDate(finishedAt) >= erpReachableAtUtc.ToUniversalTime())
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return EtlCompletionReopenOutcome.ErpNotYetReachable;
        }
        if (reopens >= maxReopens)
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return EtlCompletionReopenOutcome.LimitReached;
        }

        // Back to 'completing' as a run whose immutable body was already minted: attempt count 1
        // (the next claim is a reclaim and replays the stored payload after re-verifying it).
        var reopened = await ExecuteAsync(connection, transaction, """
            UPDATE etl_runs SET status='completing', completion_attempt_count=1, next_completion_attempt_at_utc=NULL,
                completion_claim_id=NULL, completion_claim_owner_id=NULL, completion_claim_acquired_at_utc=NULL,
                finished_at_utc=NULL, finalize_conflict_code=NULL, finalize_conflict_message=NULL,
                last_error='A06: completion reopened after ERP became reachable again', completion_reopen_count=completion_reopen_count+1,
                updated_at_utc=$now, row_version=row_version+1
            WHERE run_id=$run AND status='blocked' AND finalize_conflict_code='COMPLETION_ATTEMPTS_EXHAUSTED' AND resolved_at_utc IS NULL;
            """, cancellationToken, ("$now", now), ("$run", runText)).ConfigureAwait(false);
        if (reopened != 1) throw new InvalidOperationException($"ETL run {runId:D} changed mid-reopen.");
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return EtlCompletionReopenOutcome.Reopened;
    }

    /// <inheritdoc cref="IAgentStore.ResolveClosedAtErpRunAsync"/>
    public async Task<EtlRunResolutionOutcome> ResolveClosedAtErpRunAsync(Guid runId, DateTimeOffset nowUtc, CancellationToken cancellationToken)
    {
        var runText = runId.ToString("D");
        var now = nowUtc.ToUniversalTime().ToString("O");
        await using var connection = await factory.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var code = await ScalarStringAsync(connection, transaction,
            "SELECT finalize_conflict_code FROM etl_runs WHERE run_id=$run AND status='blocked' AND resolved_at_utc IS NULL;",
            cancellationToken, ("$run", runText)).ConfigureAwait(false);
        if (code is not ("RUN_GENERATION_CLOSED" or "RUN_CLOSED" or "RUN_UNKNOWN"))
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return new EtlRunResolutionOutcome.Refused(EtlRunResolutionRefusal.RunNotResolvable);
        }
        // Refused at a batch upload (1.3.14) the run has no stored complete; at completion it has.
        var uploadRefused = await ScalarLongAsync(connection, transaction,
            "SELECT COUNT(*) FROM etl_runs WHERE run_id=$run AND complete_payload_json IS NULL;",
            cancellationToken, ("$run", runText)).ConfigureAwait(false) == 1;
        // Abandon: ERP closed the run and discarded its staging; nothing is resent and nothing is
        // re-queued here — watermarks were never committed, so the next run reads the same changes.
        var outcome = await ResolveInTransactionAsync(connection, transaction,
            new EtlRunResolutionRequest(runId, ClosedAtErpOperator, EtlRunResolutionDecision.Abandon,
                $"ERP answered 409 {code} to the {(uploadRefused ? "batch upload" : "completion")}: the run is closed at ERP (to-onec/0073, to-onec/0169)", WorkersQuiesced: true),
            now, cancellationToken).ConfigureAwait(false);
        if (outcome is EtlRunResolutionOutcome.Resolved) await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        else await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
        return outcome;
    }
}
