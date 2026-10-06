using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Service.Runtime;
using Microsoft.Extensions.Options;

namespace ErpOnecAgent.Service.Workers;

public sealed class HealthMonitorWorker(
    IOnecHealthClient commandHealth,
    IOnecODataClient odata,
    AgentRuntimeState state,
    IOptions<AgentOptions> options,
    IOptions<OnecOptions> onecOptions,
    ILogger<HealthMonitorWorker> logger,
    OnecQuietGate? quiet = null) : BackgroundService
{
    private readonly bool _announced = Announce(state);

    private static bool Announce(AgentRuntimeState state)
    {
        state.ExpectOnecCheck();
        return true;
    }

    internal static readonly TimeSpan UnavailableRecheck = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The pause before the next check: the configured interval while 1C answers, a short one while it
    /// does not. After a boot the first check often runs before 1C is up; with a 90-second interval the
    /// agent then reported offline_onec for a minute and a half while its runs already read 1C
    /// (production, 2026-10-06, ERP to-onec/0150) — one critical alert every night.
    /// </summary>
    internal TimeSpan NextDelay()
    {
        var interval = TimeSpan.FromSeconds(Math.Max(5, options.Value.HealthCheckIntervalSeconds));
        return state.OnecCommandApiAvailable || interval < UnavailableRecheck ? interval : UnavailableRecheck;
    }

    /// <summary>One health check of 1C: GET health, and OData too unless OneC:HealthProbeOData is false.</summary>
    internal async Task CheckOnceAsync(CancellationToken stoppingToken)
    {
        // Quiet window: nothing is asked and the last known state stands — 1C is not "unavailable",
        // the agent is simply not looking.
        if (quiet?.IsQuiet() == true) return;
        var previousCommand = state.OnecCommandApiAvailable;
        var previousOdata = state.OnecODataAvailable;
        try
        {
            using var healthTimeout = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            healthTimeout.CancelAfter(TimeSpan.FromSeconds(Math.Max(1, onecOptions.Value.HealthTimeoutSeconds)));
            var command = await commandHealth.CheckAsync(healthTimeout.Token).ConfigureAwait(false);
            var odataAvailable = onecOptions.Value.HealthProbeOData
                ? await odata.CheckAsync(healthTimeout.Token).ConfigureAwait(false)
                : command is not null;
            state.OnecCommandApiAvailable = command is not null;
            state.OnecODataAvailable = odataAvailable;
            state.LastOnecError = command is null || !odataAvailable ? "One or more 1C endpoints are unavailable." : null;
            if (command is not null || odataAvailable) state.LastOnecSuccessAtUtc = DateTimeOffset.UtcNow;
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { throw; }
        catch (Exception ex)
        {
            state.OnecCommandApiAvailable = false;
            state.OnecODataAvailable = false;
            state.LastOnecError = ex.Message.Length > 512 ? ex.Message[..512] : ex.Message;
            logger.LogWarning(ex, "1C health check failed");
        }
        state.MarkOnecChecked();
        if (previousCommand != state.OnecCommandApiAvailable || previousOdata != state.OnecODataAvailable)
            logger.LogInformation("1C health changed OData={ODataAvailable} CommandApi={CommandApiAvailable}", state.OnecODataAvailable, state.OnecCommandApiAvailable);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            if (!state.IsReady)
            {
                await Task.Delay(250, stoppingToken).ConfigureAwait(false);
                continue;
            }
            try { await CheckOnceAsync(stoppingToken).ConfigureAwait(false); }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
            await Task.Delay(NextDelay(), stoppingToken).ConfigureAwait(false);
        }
    }
}
