using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Service.Runtime;
using Microsoft.Extensions.Options;

namespace ErpOnecAgent.Service.Workers.Etl;

/// <summary>
/// A05 (user decision 2026-10-01, after stage run d8975893; ERP to-onec/0066): a batch send whose
/// outcome is unknown (e.g. a 502 from ERP's proxy while its backend is redeployed) blocks the run
/// UPLOAD_OUTCOME_UNKNOWN and, by O2, is never resent blindly. This worker does what the operator
/// would: it asks ERP (GET etl/batches) about every batch of the run that was ever sent.
/// <list type="bullet">
/// <item>none stored → the run is resolved R1 retry by the system operator with that verification
/// recorded and its work re-queued exactly like A04 (bounded by Etl:MaxAutoRecoveries);</item>
/// <item>a lookup fails (ERP still unreachable) → nothing changes, the next pass asks again;</item>
/// <item>a batch IS stored → left for the operator (R1): the run is known to ERP in a state the
/// agent cannot finish on its own.</item>
/// </list>
/// </summary>
public sealed class EtlUnknownOutcomeWorker(
    IAgentStore store,
    IErpClient erp,
    AgentRuntimeState state,
    IOptions<EtlOptions> etlOptions,
    IOptions<OnecOptions> onecOptions,
    ILogger<EtlUnknownOutcomeWorker> logger,
    EtlScheduleSignal? scheduleSignal = null) : BackgroundService
{
    internal static TimeSpan Recheck { get; set; } = TimeSpan.FromSeconds(60);
    private readonly HashSet<Guid> _reportedStored = [];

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
                catch (Exception ex) { logger.LogError(ex, "ETL_UNKNOWN_OUTCOME_PASS_FAILED"); }
            }
            await Task.Delay(Recheck, stoppingToken).ConfigureAwait(false);
        }
    }

    /// <summary>One pass; returns the number of runs recovered.</summary>
    internal async Task<int> RunOnceAsync(CancellationToken cancellationToken)
    {
        var maxChain = etlOptions.Value.MaxAutoRecoveries;
        if (maxChain <= 0) return 0;
        var recovered = 0;
        foreach (var runId in await store.GetUnknownOutcomeRunsAsync(cancellationToken).ConfigureAwait(false))
        {
            var sent = (await store.GetUnacknowledgedRunBatchesAsync(runId, cancellationToken).ConfigureAwait(false))
                .Where(static batch => batch.SendAttempts > 0).ToList();
            var stored = new List<Guid>();
            var lookupFailed = false;
            foreach (var batch in sent)
            {
                try
                {
                    if ((await erp.GetBatchStatusAsync(batch.BatchId, cancellationToken).ConfigureAwait(false)).Stored) stored.Add(batch.BatchId);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
                catch (Exception ex)
                {
                    logger.LogInformation("ETL_UNKNOWN_OUTCOME_LOOKUP_DEFERRED RunId={RunId} BatchId={BatchId} Error={Error} — asked again in {Recheck}",
                        runId, batch.BatchId, ex is ErpApiException api ? $"{(int?)api.StatusCode} {api.ApiErrorCode} X-Request-Id={api.RequestId}" : ex.GetType().Name, Recheck);
                    lookupFailed = true;
                    break;
                }
            }
            if (lookupFailed) continue;
            if (stored.Count > 0)
            {
                if (_reportedStored.Add(runId))
                    logger.LogError("ETL_UNKNOWN_OUTCOME_STORED RunId={RunId} Stored={Stored} — ERP stored a batch whose send outcome was unknown; manual resolution (R1) required", runId, string.Join(',', stored));
                continue;
            }

            var verification = $"agent A05 at {DateTimeOffset.UtcNow:O}: GET etl/batches — none of the {sent.Count} sent batch(es) is stored at ERP"
                + (sent.Count > 0 ? $" ({string.Join(',', sent.Select(static batch => batch.BatchId.ToString("D")))})" : string.Empty);
            var currentNamespace = ErpOnecAgent.Application.Etl.OnecSourceBinding.TryCreate(onecOptions.Value.SourceBinding, out _)?.SourceNamespace;
            var outcome = await store.RecoverVerifiedUnknownOutcomeRunAsync(runId, verification, maxChain, DateTimeOffset.UtcNow, cancellationToken, currentNamespace).ConfigureAwait(false);
            switch (outcome.Result)
            {
                case EtlAutoRecoveryResult.Requeued:
                    recovered++;
                    logger.LogWarning("ETL_UNKNOWN_OUTCOME_RECOVERED RunId={RunId} NewRunId={NewRunId} Attempt={Attempt} Max={Max} Batches={Batches} — not stored at ERP; work re-queued", runId, outcome.NewRunId, outcome.Attempt, maxChain, sent.Count);
                    break;
                case EtlAutoRecoveryResult.ScheduledReleased:
                    recovered++;
                    logger.LogWarning("ETL_UNKNOWN_OUTCOME_RESOLVED RunId={RunId} Batches={Batches} — not stored at ERP; the next scheduled run redoes the work", runId, sent.Count);
                    scheduleSignal?.RequestRedo();
                    break;
                case EtlAutoRecoveryResult.LimitReached:
                    if (_reportedStored.Add(runId))
                        logger.LogError("ETL_UNKNOWN_OUTCOME_RECOVERY_LIMIT RunId={RunId} Attempts={Attempts} — manual resolution (R1) required", runId, outcome.Attempt);
                    break;
                default:
                    logger.LogWarning("ETL_UNKNOWN_OUTCOME_RECOVERY_REFUSED RunId={RunId} Reason={Reason}", runId, outcome.RefusalReason);
                    break;
            }
        }
        return recovered;
    }
}
