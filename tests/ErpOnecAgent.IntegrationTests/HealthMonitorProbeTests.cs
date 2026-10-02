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
/// OneC:HealthProbeOData (1C side, to-svc/0060; user decision 2026-10-03): on a working base the health
/// check can be one request instead of two — every request is a 1C session with event-log records.
/// </summary>
public sealed class HealthMonitorProbeTests
{
    [Fact]
    public async Task By_default_both_endpoints_are_asked()
    {
        var (worker, health, odata, state) = Create(probeOData: true, healthAnswers: true, odataAnswers: false);

        await worker.CheckOnceAsync(CancellationToken.None);

        Assert.Equal(1, health.Calls);
        Assert.Equal(1, odata.Calls);
        Assert.True(state.OnecCommandApiAvailable);
        Assert.False(state.OnecODataAvailable);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Without_the_odata_probe_one_request_is_made_and_odata_follows_the_health_answer(bool healthAnswers)
    {
        var (worker, health, odata, state) = Create(probeOData: false, healthAnswers: healthAnswers, odataAnswers: false);

        await worker.CheckOnceAsync(CancellationToken.None);

        Assert.Equal(1, health.Calls);
        Assert.Equal(0, odata.Calls);
        Assert.Equal(healthAnswers, state.OnecCommandApiAvailable);
        Assert.Equal(healthAnswers, state.OnecODataAvailable);
    }

    private static (HealthMonitorWorker Worker, FakeHealth Health, FakeOData OData, AgentRuntimeState State) Create(bool probeOData, bool healthAnswers, bool odataAnswers)
    {
        var health = new FakeHealth(healthAnswers);
        var odata = new FakeOData(odataAnswers);
        var state = new AgentRuntimeState();
        var worker = new HealthMonitorWorker(health, odata, state, Options.Create(new AgentOptions()),
            Options.Create(new OnecOptions { HealthProbeOData = probeOData }), NullLogger<HealthMonitorWorker>.Instance);
        return (worker, health, odata, state);
    }

    private sealed class FakeHealth(bool answers) : IOnecHealthClient
    {
        public int Calls { get; private set; }

        public Task<OnecHealthResponse?> CheckAsync(CancellationToken cancellationToken)
        {
            Calls++;
            return Task.FromResult(answers ? new OnecHealthResponse("ok", "test", null, null, DateTimeOffset.UtcNow) : null);
        }
    }

    private sealed class FakeOData(bool answers) : IOnecODataClient
    {
        public int Calls { get; private set; }

        public Task<bool> CheckAsync(CancellationToken cancellationToken)
        {
            Calls++;
            return Task.FromResult(answers);
        }

        public IAsyncEnumerable<JsonElement> ReadEntityAsync(EtlEntityDefinition entity, EtlCursor? committedCursor, EtlCursor upperBound, bool full, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }
}
