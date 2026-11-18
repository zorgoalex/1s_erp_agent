using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Service.Runtime;
using Microsoft.Extensions.Options;

namespace ErpOnecAgent.Service.Workers.Etl;

/// <summary>
/// 1.3.17 (user decision 2026-11-18, ERP to-onec/0192): resets stuck ETL runs — abandons them (R1,
/// system operator), releases their entities and queues one new full run with the current
/// configuration. Used by the 24-hour auto reset and by the ERP command <c>etl_reset</c>.
/// </summary>
public sealed class EtlResetService(
    IAgentStore store,
    DynamicConfigurationState configuration,
    AgentRuntimeState state,
    IOptions<OnecOptions> onecOptions,
    ILogger<EtlResetService> logger,
    EtlScheduleSignal? scheduleSignal = null)
{
    internal const string FullMode = "bootstrap_full";
    public const string AutoResetOperator = "agent:auto-reset";
    public const string RemoteResetOperator = "erp:etl_reset";

    public async Task<EtlResetOutcome> ResetAsync(string operatorId, string reason, DateTimeOffset blockedBeforeUtc, IReadOnlyList<Guid>? runIds, CancellationToken cancellationToken)
    {
        var snapshot = configuration.Snapshot;
        var enabled = snapshot.Entities.Where(static entity => entity.Enabled).ToArray();
        // No enabled entity: the runs are still reset, nothing is queued (like start_full_sync).
        var full = enabled.Length > 0
            ? new EtlJobAcceptanceRequest(FullMode, enabled, snapshot.Version, snapshot.SourceGeneration)
            : null;
        var currentNamespace = ErpOnecAgent.Application.Etl.OnecSourceBinding.TryCreate(onecOptions.Value.SourceBinding, out _)?.SourceNamespace;
        var now = DateTimeOffset.UtcNow;
        var outcome = await store.ResetStuckRunsAsync(new EtlResetRequest(operatorId, reason, blockedBeforeUtc, runIds, full, currentNamespace), now, cancellationToken).ConfigureAwait(false);

        foreach (var run in outcome.Runs)
        {
            if (run.RefusalReason is null)
                logger.LogWarning("ETL_AUTO_RESET RunId={RunId} Code={Code} BlockedSince={BlockedSince} Operator={Operator} — the stuck run was abandoned; its entities are released",
                    run.RunId, run.ConflictCode, run.BlockedAtUtc, operatorId);
            else
                logger.LogWarning("ETL_AUTO_RESET_REFUSED RunId={RunId} Code={Code} Reason={Reason} Operator={Operator}", run.RunId, run.ConflictCode, run.RefusalReason, operatorId);
        }
        if (outcome.Resolved > 0)
        {
            state.RecordEtlReset(now);
            logger.LogWarning("ETL_AUTO_RESET_DONE Operator={Operator} Resolved={Resolved} Refused={Refused} FullRunId={FullRunId} FullRunAlreadyQueued={AlreadyQueued} Resets={Resets}",
                operatorId, outcome.Resolved, outcome.Runs.Count - outcome.Resolved, outcome.FullRunId, outcome.FullRunAlreadyQueued, state.EtlResetCount);
            // A released schedule key: the scheduler may start its run now.
            scheduleSignal?.RequestRedo();
        }
        return outcome;
    }
}

/// <summary>
/// 1.3.17 (user decision 2026-11-18, ERP to-onec/0192: «даже если возникла проблема, это не должно
/// полностью вызывать отказ в процессе»): every few minutes, a run unresolved for
/// Etl:AutoResetAfterHours is reset by <see cref="EtlResetService"/>. If the new run fails too, it is
/// reset again after the same time.
/// </summary>
public sealed class EtlAutoResetWorker(
    EtlResetService reset,
    AgentRuntimeState state,
    IOptions<EtlOptions> etlOptions,
    ILogger<EtlAutoResetWorker> logger) : BackgroundService
{
    internal static TimeSpan Recheck { get; set; } = TimeSpan.FromMinutes(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            if (state.IsReady && etlOptions.Value.AutoResetAfterHours > 0)
            {
                try { await RunOnceAsync(stoppingToken).ConfigureAwait(false); }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
                catch (Exception ex) { logger.LogError(ex, "ETL_AUTO_RESET_PASS_FAILED"); }
            }
            await Task.Delay(Recheck, stoppingToken).ConfigureAwait(false);
        }
    }

    internal Task<EtlResetOutcome> RunOnceAsync(CancellationToken cancellationToken)
    {
        var hours = etlOptions.Value.AutoResetAfterHours;
        return reset.ResetAsync(EtlResetService.AutoResetOperator,
            $"Agent auto reset: the run stayed unresolved for more than {hours} h.",
            DateTimeOffset.UtcNow.AddHours(-hours), null, cancellationToken);
    }
}
