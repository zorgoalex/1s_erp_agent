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
/// <para>1.3.17 (user decision 2026-11-18, production stop 12–18.11): when ERP confirmed that none of
/// the sent batches is stored, a retry is provably safe, so the chain has no limit; instead each
/// retry waits Etl:NotStoredRetryInitialDelaySeconds, doubling per attempt up to
/// Etl:NotStoredRetryMaxDelayMinutes, and ERP is asked only when a retry is due. A run left for the
/// operator is not asked about again in this process; the 24-hour reset (EtlAutoResetWorker) takes it.</para>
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

    /// <summary>1.3.17: the pause before a not-stored run is verified and retried, by its recovery attempt: none for an original run (A05 as before), then the initial delay doubling per attempt up to the maximum.</summary>
    internal static TimeSpan RetryDelay(int attempt, EtlOptions options)
    {
        if (attempt <= 0) return TimeSpan.Zero;
        var initial = TimeSpan.FromSeconds(Math.Max(1, options.NotStoredRetryInitialDelaySeconds));
        var max = TimeSpan.FromMinutes(Math.Max(1, options.NotStoredRetryMaxDelayMinutes));
        if (max < initial) max = initial;
        var factor = Math.Pow(2, Math.Clamp(attempt - 1, 0, 30));
        var delay = TimeSpan.FromSeconds(Math.Min(initial.TotalSeconds * factor, max.TotalSeconds));
        return delay;
    }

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
            // Left for the operator (stored batch or limit): asking ERP again changes nothing (production
            // 13–18.11: ~2 100 lookups an hour for one run). The 24-hour reset resolves it.
            if (_reportedStored.Contains(runId)) continue;
            var retryState = await store.GetRunRetryStateAsync(runId, cancellationToken).ConfigureAwait(false);
            if (retryState is not null && DateTimeOffset.UtcNow < retryState.BlockedAtUtc + RetryDelay(retryState.RecoveryAttempt, etlOptions.Value))
                continue;
            var sent = (await store.GetUnacknowledgedRunBatchesAsync(runId, cancellationToken).ConfigureAwait(false))
                .Where(static batch => batch.SendAttempts > 0).ToList();
            var stored = new List<Guid>();
            var storedInvalid = new List<Guid>();
            var lookupFailed = false;
            foreach (var batch in sent)
            {
                try
                {
                    var remote = await erp.GetBatchStatusAsync(batch.BatchId, cancellationToken).ConfigureAwait(false);
                    if (!remote.Stored) continue;
                    stored.Add(batch.BatchId);
                    // What ERP holds must be the batch as sent: a failed checksum is not an acknowledgement.
                    if (remote.Acknowledgement is not { ChecksumValid: true }) storedInvalid.Add(batch.BatchId);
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
            if (stored.Count > 0 && (storedInvalid.Count > 0 || !etlOptions.Value.RecoverStoredUnknownOutcome))
            {
                if (_reportedStored.Add(runId))
                    logger.LogError("ETL_UNKNOWN_OUTCOME_STORED RunId={RunId} Stored={Stored} ChecksumInvalid={ChecksumInvalid} — ERP stored a batch whose send outcome was unknown; manual resolution (R1) required",
                        runId, string.Join(',', stored), string.Join(',', storedInvalid));
                continue;
            }

            var ids = string.Join(',', sent.Select(static batch => batch.BatchId.ToString("D")));
            var verification = stored.Count > 0
                ? $"agent A05 at {DateTimeOffset.UtcNow:O}: GET etl/batches — {stored.Count} of the {sent.Count} sent batch(es) is stored at ERP with a valid checksum ({string.Join(',', stored)}); the answer to the upload was lost. Nothing is re-sent; the run is closed as interrupted with the stored batch(es) counted as acknowledged"
                : $"agent A05 at {DateTimeOffset.UtcNow:O}: GET etl/batches — none of the {sent.Count} sent batch(es) is stored at ERP" + (sent.Count > 0 ? $" ({ids})" : string.Empty);
            var currentNamespace = ErpOnecAgent.Application.Etl.OnecSourceBinding.TryCreate(onecOptions.Value.SourceBinding, out _)?.SourceNamespace;
            // Nothing stored at ERP: a retry cannot duplicate anything, so the chain is not limited (1.3.17).
            var chainLimit = stored.Count == 0 ? int.MaxValue : maxChain;
            var outcome = await store.RecoverVerifiedUnknownOutcomeRunAsync(runId, verification, chainLimit, DateTimeOffset.UtcNow, cancellationToken, currentNamespace, stored.Count).ConfigureAwait(false);
            if (stored.Count > 0 && outcome.Result is EtlAutoRecoveryResult.Requeued or EtlAutoRecoveryResult.ScheduledReleased)
                logger.LogWarning("ETL_UNKNOWN_OUTCOME_STORED_RESOLVED RunId={RunId} Stored={Stored} — the upload answer was lost but ERP holds the batch; the run is closed as interrupted and its work redone", runId, string.Join(',', stored));
            switch (outcome.Result)
            {
                case EtlAutoRecoveryResult.Requeued:
                    recovered++;
                    logger.LogWarning("ETL_UNKNOWN_OUTCOME_RECOVERED RunId={RunId} NewRunId={NewRunId} Attempt={Attempt} Max={Max} Batches={Batches} NextRetryIn={NextRetryIn} — verified at ERP; work re-queued", runId, outcome.NewRunId, outcome.Attempt, chainLimit == int.MaxValue ? "unlimited" : chainLimit.ToString(System.Globalization.CultureInfo.InvariantCulture), sent.Count, RetryDelay(outcome.Attempt, etlOptions.Value));
                    break;
                case EtlAutoRecoveryResult.ScheduledReleased:
                    recovered++;
                    logger.LogWarning("ETL_UNKNOWN_OUTCOME_RESOLVED RunId={RunId} Batches={Batches} — verified at ERP; the next scheduled run redoes the work", runId, sent.Count);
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
