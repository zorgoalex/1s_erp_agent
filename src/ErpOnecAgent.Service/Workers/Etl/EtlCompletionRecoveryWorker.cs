using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Service.Runtime;
using Microsoft.Extensions.Options;

namespace ErpOnecAgent.Service.Workers.Etl;

/// <summary>
/// A06 (user decision 2026-10-01; ERP to-onec/0073). Once a minute, for runs blocked at completion:
/// <list type="bullet">
/// <item>COMPLETION_ATTEMPTS_EXHAUSTED (ERP was away longer than the attempt budget, ~2.5 h) — reopened
/// for completion once ERP has answered since the block; the completion worker replays the same stored
/// bytes (ERP: 204 if it already took them). At most Etl:MaxCompletionReopens times.</item>
/// <item>RUN_GENERATION_CLOSED / RUN_CLOSED / RUN_UNKNOWN at completion or a batch upload (ERP closed the run itself, e.g. abandoned after 24 h) —
/// resolved R1 abandon by the system operator; the next scheduled run redoes the work.</item>
/// </list>
/// </summary>
public sealed class EtlCompletionRecoveryWorker(
    IAgentStore store,
    AgentRuntimeState state,
    IOptions<EtlOptions> etlOptions,
    ILogger<EtlCompletionRecoveryWorker> logger) : BackgroundService
{
    internal static TimeSpan Recheck { get; set; } = TimeSpan.FromSeconds(60);
    private readonly HashSet<Guid> _reported = [];

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            if (state.IsReady)
            {
                try
                {
                    await RunOnceAsync(stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
                catch (Exception ex) { logger.LogError(ex, "ETL_COMPLETION_RECOVERY_PASS_FAILED"); }
            }
            await Task.Delay(Recheck, stoppingToken).ConfigureAwait(false);
        }
    }

    /// <summary>One pass; returns the number of runs reopened or resolved.</summary>
    internal async Task<int> RunOnceAsync(CancellationToken cancellationToken)
    {
        var maxReopens = etlOptions.Value.MaxCompletionReopens;
        if (maxReopens <= 0) return 0;
        var handled = 0;
        foreach (var candidate in await store.GetCompletionRecoveryCandidatesAsync(cancellationToken).ConfigureAwait(false))
        {
            if (candidate.ConflictCode is "RUN_GENERATION_CLOSED" or "RUN_CLOSED" or "RUN_UNKNOWN")
            {
                var resolved = await store.ResolveClosedAtErpRunAsync(candidate.RunId, DateTimeOffset.UtcNow, cancellationToken).ConfigureAwait(false);
                if (resolved is EtlRunResolutionOutcome.Resolved)
                {
                    handled++;
                    logger.LogWarning("ETL_RUN_CLOSED_AT_ERP_RESOLVED RunId={RunId} Code={Code} — ERP closed the run; abandoned locally, the next scheduled run redoes the work", candidate.RunId, candidate.ConflictCode);
                }
                else if (_reported.Add(candidate.RunId))
                    logger.LogWarning("ETL_RUN_CLOSED_AT_ERP_REFUSED RunId={RunId} Outcome={Outcome} — manual resolution (R1) required", candidate.RunId, resolved);
                continue;
            }

            if (state.LastErpSuccessAtUtc is not { } erpReachableAt) continue;
            var reopened = await store.ReopenExhaustedCompletionAsync(candidate.RunId, maxReopens, erpReachableAt, DateTimeOffset.UtcNow, cancellationToken).ConfigureAwait(false);
            switch (reopened)
            {
                case EtlCompletionReopenOutcome.Reopened:
                    handled++;
                    logger.LogWarning("ETL_RUN_COMPLETION_REOPENED RunId={RunId} — ERP reachable again; the stored complete is replayed", candidate.RunId);
                    break;
                case EtlCompletionReopenOutcome.LimitReached when _reported.Add(candidate.RunId):
                    logger.LogError("ETL_RUN_COMPLETION_REOPEN_LIMIT RunId={RunId} Max={Max} — manual resolution (R1) required", candidate.RunId, maxReopens);
                    break;
            }
        }
        return handled;
    }
}
