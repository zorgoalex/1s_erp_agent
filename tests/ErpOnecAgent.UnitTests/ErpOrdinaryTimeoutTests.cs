using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Infrastructure.ErpApi;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http.Resilience;
using Microsoft.Extensions.Options;
using Xunit;

namespace ErpOnecAgent.UnitTests;

/// <summary>
/// ERP to-onec/0101: the ERP backend can be silent for some seconds right after a run completes; a 10 s
/// attempt timeout made the heartbeat fail and the session reconnect. The timeout of an ordinary ERP call
/// is a setting now (Erp:AttemptTimeoutSeconds, 30 s by default).
/// </summary>
public sealed class ErpOrdinaryTimeoutTests
{
    [Fact]
    public void An_ordinary_call_waits_30_seconds_by_default_within_the_client_budget()
    {
        var options = Pipeline(new ErpOptions { BaseUrl = "https://erp.test", RequireClientCertificate = false });

        Assert.Equal(TimeSpan.FromSeconds(30), options.AttemptTimeout.Timeout);
        Assert.Equal(TimeSpan.FromSeconds(60), options.TotalRequestTimeout.Timeout);
        Assert.Equal(TimeSpan.FromSeconds(60), options.CircuitBreaker.SamplingDuration);
    }

    [Theory]
    [InlineData(5, 60, 5, 60, 10)]
    [InlineData(45, 60, 45, 60, 90)]
    [InlineData(60, 60, 60, 60, 120)]
    public void The_configured_timeout_is_applied_and_the_pipeline_stays_valid(int attempt, int request, int expectedAttempt, int expectedTotal, int expectedSampling)
    {
        // Resolving the options runs the handler's own validation (total >= attempt, sampling >= 2 x attempt).
        var options = Pipeline(new ErpOptions { BaseUrl = "https://erp.test", RequireClientCertificate = false, AttemptTimeoutSeconds = attempt, RequestTimeoutSeconds = request });

        Assert.Equal(TimeSpan.FromSeconds(expectedAttempt), options.AttemptTimeout.Timeout);
        Assert.Equal(TimeSpan.FromSeconds(expectedTotal), options.TotalRequestTimeout.Timeout);
        Assert.Equal(TimeSpan.FromSeconds(expectedSampling), options.CircuitBreaker.SamplingDuration);
    }

    private static HttpStandardResilienceOptions Pipeline(ErpOptions erp)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IOptions<ErpOptions>>(Options.Create(erp));
        services.AddSingleton<IOptions<AgentOptions>>(Options.Create(new AgentOptions { AgentId = "agent-a", SiteId = "site-s" }));
        services.AddErpApi();
        using var provider = services.BuildServiceProvider();
        return provider.GetRequiredService<IOptionsMonitor<HttpStandardResilienceOptions>>().Get(ErpClientRegistration.ErpHttpClientName + "-standard");
    }
}
