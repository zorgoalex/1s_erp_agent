using ErpOnecAgent.Service.Diagnostics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Serilog.Events;
using Xunit;

namespace ErpOnecAgent.IntegrationTests;

/// <summary>AgentLogging: levels from configuration, run-time level changes from the site file, safe HTTP trace.</summary>
public sealed class AgentLoggingTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("agent-logging-").FullName;

    [Theory]
    [InlineData("Debug", LogEventLevel.Debug)]
    [InlineData("trace", LogEventLevel.Verbose)]
    [InlineData("Information", LogEventLevel.Information)]
    [InlineData("Critical", LogEventLevel.Fatal)]
    [InlineData("nonsense", LogEventLevel.Warning)]
    [InlineData(null, LogEventLevel.Warning)]
    public void Levels_accept_serilog_and_microsoft_names(string? value, LogEventLevel expected) =>
        Assert.Equal(expected, AgentLogging.ParseLevel(value, LogEventLevel.Warning));

    [Fact]
    public void Defaults_are_debug_with_noisy_libraries_at_warning()
    {
        var (logger, levels) = AgentLogging.Create(new ConfigurationBuilder().Build(), _directory);
        using (logger)
        {
            Assert.Equal(LogEventLevel.Debug, levels.MinimumLevel);
            Assert.Equal(LogEventLevel.Warning, levels.OverrideLevels["Microsoft"]);
            Assert.Equal(LogEventLevel.Warning, levels.OverrideLevels["System.Net.Http"]);
        }
    }

    [Fact]
    public void A_level_changed_in_the_site_file_applies_while_running()
    {
        File.WriteAllText(Path.Combine(_directory, "appsettings.json"), """{ "AgentLogging": { "MinimumLevel": "Debug" } }""");
        var site = Path.Combine(_directory, "appsettings.site.json");
        File.WriteAllText(site, """{ "Agent": { "AgentId": "a" } }""");
        var (logger, levels) = AgentLogging.Create(new ConfigurationBuilder().AddJsonFile(Path.Combine(_directory, "appsettings.json")).Build(), Path.Combine(_directory, "logs"));
        using (logger)
        {
            var watcher = new LoggingLevelWatcher(levels, new SiteConfigurationLocation(site, _directory), NullLogger<LoggingLevelWatcher>.Instance);
            Assert.Null(watcher.CheckOnce()); // first look: nothing changed in the levels

            File.WriteAllText(site, """{ "AgentLogging": { "MinimumLevel": "Information", "Overrides": { "Microsoft": "Error" } } }""");
            File.SetLastWriteTimeUtc(site, DateTime.UtcNow.AddSeconds(5));

            var changed = watcher.CheckOnce();
            Assert.NotNull(changed);
            Assert.Equal(LogEventLevel.Information, levels.MinimumLevel);
            Assert.Equal(LogEventLevel.Error, levels.OverrideLevels["Microsoft"]);
            Assert.Null(watcher.CheckOnce()); // unchanged files are not re-read
        }
    }

    [Fact]
    public void The_http_trace_shows_host_path_and_query_but_never_user_info()
    {
        var described = HttpTraceHandler.Describe(new Uri("http://user:secret@127.0.0.1/base/odata/standard.odata/Catalog_X?$top=5&$skip=10"));

        Assert.Equal("127.0.0.1/base/odata/standard.odata/Catalog_X?$top=5&$skip=10", described);
        Assert.DoesNotContain("secret", described, StringComparison.Ordinal);
        Assert.EndsWith("…", HttpTraceHandler.Describe(new Uri("https://erp.example.com/" + new string('a', 400))), StringComparison.Ordinal);
    }

    public void Dispose() => Directory.Delete(_directory, recursive: true);
}
