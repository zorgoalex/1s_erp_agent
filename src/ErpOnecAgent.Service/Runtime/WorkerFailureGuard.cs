using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Serilog;

namespace ErpOnecAgent.Service.Runtime;

/// <summary>
/// Under the Windows service manager a worker that throws must end the PROCESS with a failure code.
/// The host's own reaction (stop the host) reports the service as stopped normally, so the service
/// manager's restart-on-failure never fires — stage 2026-10-17: a SQLite fault in one worker left the
/// agent stopped for two days. In service mode the host is told to ignore worker faults and this guard
/// ends the process instead (exit code 3); the service manager then restarts it after 60 s. Outside a
/// service (console, tests) it does nothing and the host keeps its default behaviour.
/// </summary>
public sealed class WorkerFailureGuard(IServiceProvider services, ILogger<WorkerFailureGuard> logger, Action<int>? exit = null) : BackgroundService
{
    internal const int ExitCode = 3;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Registered last: the host has started every other worker before this one runs.
        await Task.Yield();
        var workers = services.GetServices<IHostedService>().OfType<BackgroundService>()
            .Where(worker => !ReferenceEquals(worker, this) && worker.ExecuteTask is not null)
            .ToList();
        var pending = workers.Select(static worker => worker.ExecuteTask!).ToList();
        var stopped = Task.Delay(Timeout.Infinite, stoppingToken);
        while (pending.Count > 0)
        {
            var finished = await Task.WhenAny(pending.Append(stopped)).ConfigureAwait(false);
            if (finished == stopped) return;
            pending.Remove(finished);
            if (!finished.IsFaulted) continue;
            var worker = workers.First(candidate => candidate.ExecuteTask == finished);
            logger.LogCritical(finished.Exception?.GetBaseException(), "AGENT_WORKER_FAILED Worker={Worker} — the process exits with code {ExitCode} so the service manager restarts the agent",
                worker.GetType().Name, ExitCode);
            await Log.CloseAndFlushAsync().ConfigureAwait(false);
            (exit ?? Environment.Exit)(ExitCode);
            return;
        }
    }
}
