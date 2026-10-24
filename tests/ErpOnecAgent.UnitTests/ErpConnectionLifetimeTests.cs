using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Infrastructure.ErpApi;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http;
using Microsoft.Extensions.Options;
using Xunit;

namespace ErpOnecAgent.UnitTests;

/// <summary>
/// Stage 2026-10-24: ERP moved to a new server and the agent kept its open connection to the old address.
/// Every ERP channel renews its connections, so a DNS change is picked up without a restart.
/// </summary>
public sealed class ErpConnectionLifetimeTests
{
    [Theory]
    [InlineData(ErpClientRegistration.ErpHttpClientName)]
    [InlineData(ErpClientRegistration.LongPollHttpClientName)]
    [InlineData(ErpClientRegistration.TransferHttpClientName)]
    public void Every_erp_channel_renews_its_connections(string name)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IOptions<ErpOptions>>(Options.Create(new ErpOptions { BaseUrl = "https://erp.test", ApiVersion = "v1", RequireClientCertificate = false }));
        services.AddSingleton<IOptions<AgentOptions>>(Options.Create(new AgentOptions { AgentId = "agent-a", SiteId = "site-s" }));
        services.AddErpApi();
        using var provider = services.BuildServiceProvider();

        HttpMessageHandler handler = provider.GetRequiredService<IHttpMessageHandlerFactory>().CreateHandler(name);
        while (handler is DelegatingHandler delegating) handler = delegating.InnerHandler!;

        var primary = Assert.IsType<SocketsHttpHandler>(handler);
        Assert.Equal(TimeSpan.FromMinutes(5), primary.PooledConnectionLifetime);
        Assert.Equal(System.Security.Cryptography.X509Certificates.X509RevocationMode.Online, primary.SslOptions.CertificateRevocationCheckMode);
        Assert.False(primary.AllowAutoRedirect);
        Assert.False(primary.UseCookies);
    }
}
