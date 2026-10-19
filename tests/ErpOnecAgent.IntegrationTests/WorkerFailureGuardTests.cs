using ErpOnecAgent.Service.Runtime;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace ErpOnecAgent.IntegrationTests;

/// <summary>
/// Stage 2026-10-17: a worker fault stopped the host "normally", so the service manager never restarted
/// the agent. In service mode the guard ends the process with a failure code instead.
/// </summary>
public sealed class WorkerFailureGuardTests
{
    private sealed class FailingWorker : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await Task.Delay(50, stoppingToken);
            throw new ObjectDisposedException("SQLitePCL.sqlite3");
        }
    }

    private sealed class QuietWorker : BackgroundService
    {
        protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private static async Task<int?> RunAsync<TWorker>(TimeSpan wait) where TWorker : BackgroundService
    {
        var exited = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.Configure<HostOptions>(static options => options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore);
        builder.Services.AddHostedService<TWorker>();
        builder.Services.AddHostedService(sp => new WorkerFailureGuard(sp, NullLogger<WorkerFailureGuard>.Instance, code => exited.TrySetResult(code)));
        using var host = builder.Build();
        await host.StartAsync();
        var finished = await Task.WhenAny(exited.Task, Task.Delay(wait));
        await host.StopAsync();
        return finished == exited.Task ? exited.Task.Result : null;
    }

    [Fact]
    public async Task A_faulted_worker_ends_the_process_with_the_failure_code()
    {
        Assert.Equal(WorkerFailureGuard.ExitCode, await RunAsync<FailingWorker>(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task A_normal_stop_does_not_end_the_process()
    {
        Assert.Null(await RunAsync<QuietWorker>(TimeSpan.FromMilliseconds(300)));
    }
}
