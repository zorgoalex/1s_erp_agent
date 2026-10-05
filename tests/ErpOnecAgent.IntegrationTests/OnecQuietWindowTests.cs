using System.Net;
using System.Text.Json;
using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Contracts.OneC;
using ErpOnecAgent.Domain.Etl;
using ErpOnecAgent.Service.Runtime;
using ErpOnecAgent.Service.Workers;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace ErpOnecAgent.IntegrationTests;

/// <summary>
/// OneC:QuietWindowLocal at run time: inside the window nothing is sent to 1C — the health check is
/// skipped, a run is not started, and any other request is stopped by the HTTP handler.
/// </summary>
public sealed class OnecQuietWindowTests
{
    [Fact]
    public async Task Inside_the_window_the_health_check_asks_nothing_and_keeps_the_last_state()
    {
        var time = new TimeSpan(4, 0, 0);
        var gate = Gate("04:45-05:15", () => time);
        var health = new CountingHealth();
        var state = new AgentRuntimeState();
        var worker = new HealthMonitorWorker(health, new NoOData(), state, Options.Create(new AgentOptions()),
            Options.Create(new OnecOptions { HealthProbeOData = false }), NullLogger<HealthMonitorWorker>.Instance, gate);

        await worker.CheckOnceAsync(CancellationToken.None);
        Assert.Equal(1, health.Calls);
        Assert.True(state.OnecCommandApiAvailable);

        time = new TimeSpan(5, 0, 0);
        await worker.CheckOnceAsync(CancellationToken.None);
        Assert.Equal(1, health.Calls);
        // Not looking is not "unavailable".
        Assert.True(state.OnecCommandApiAvailable);
        Assert.True(state.OnecODataAvailable);

        time = new TimeSpan(5, 15, 0);
        await worker.CheckOnceAsync(CancellationToken.None);
        Assert.Equal(2, health.Calls);
    }

    [Fact]
    public async Task The_handler_sends_nothing_inside_the_window_and_everything_outside_it()
    {
        var time = new TimeSpan(5, 0, 0);
        var inner = new CountingHandler();
        using var client = new HttpClient(new OnecQuietWindowHandler(Gate("04:45-05:15", () => time)) { InnerHandler = inner });

        await Assert.ThrowsAsync<OnecQuietWindowException>(() => client.GetAsync(new Uri("http://127.0.0.1/base/hs/x/health")));
        Assert.Equal(0, inner.Calls);

        time = new TimeSpan(5, 20, 0);
        using var response = await client.GetAsync(new Uri("http://127.0.0.1/base/hs/x/health"));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(1, inner.Calls);
    }

    [Fact]
    public void A_run_is_blocked_inside_the_window_and_shortly_before_it_and_never_without_a_window()
    {
        var time = new TimeSpan(4, 30, 0);
        var gate = Gate("04:45-05:15", () => time);
        Assert.False(gate.BlocksNewRun());
        Assert.False(gate.IsQuiet());

        time = new TimeSpan(4, 40, 0);
        Assert.True(gate.BlocksNewRun());
        // Shortly before the window a run does not START, but requests of a running one still pass.
        Assert.False(gate.IsQuiet());

        time = new TimeSpan(5, 0, 0);
        Assert.True(gate.BlocksNewRun());
        Assert.True(gate.IsQuiet());

        var none = Gate(null, () => time);
        Assert.False(none.IsConfigured);
        Assert.False(none.BlocksNewRun());
        Assert.False(none.IsQuiet());
    }

    private static OnecQuietGate Gate(string? window, Func<TimeSpan> clock) =>
        new(Options.Create(new OnecOptions { QuietWindowLocal = window }), NullLogger<OnecQuietGate>.Instance) { LocalTimeOfDay = clock };

    private sealed class CountingHealth : IOnecHealthClient
    {
        public int Calls { get; private set; }

        public Task<OnecHealthResponse?> CheckAsync(CancellationToken cancellationToken)
        {
            Calls++;
            return Task.FromResult<OnecHealthResponse?>(new OnecHealthResponse("ok", "test", null, null, DateTimeOffset.UtcNow));
        }
    }

    private sealed class NoOData : IOnecODataClient
    {
        public Task<bool> CheckAsync(CancellationToken cancellationToken) => throw new InvalidOperationException("OData must not be asked.");

        public IAsyncEnumerable<JsonElement> ReadEntityAsync(EtlEntityDefinition entity, EtlCursor? committedCursor, EtlCursor upperBound, bool full, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }

    private sealed class CountingHandler : HttpMessageHandler
    {
        public int Calls { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Calls++;
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK));
        }
    }
}
