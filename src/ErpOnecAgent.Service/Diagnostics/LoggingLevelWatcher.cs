using System.Text;
using ErpOnecAgent.Service.Runtime;

namespace ErpOnecAgent.Service.Diagnostics;

/// <summary>Where the configuration came from at start: the site file (or none) and the shipped file's directory.</summary>
public sealed record SiteConfigurationLocation(string? SitePath, string ContentRoot);

/// <summary>
/// Applies <c>AgentLogging</c> level changes made in the site file (or the shipped appsettings.json)
/// while the agent runs: the files are checked every 30 s and re-read only when one changed. The
/// change is logged as LOG_LEVEL_CHANGED. A file that cannot be read keeps the current levels.
/// </summary>
public sealed class LoggingLevelWatcher(AgentLogging levels, SiteConfigurationLocation location, ILogger<LoggingLevelWatcher> logger) : BackgroundService
{
    internal static TimeSpan Interval { get; set; } = TimeSpan.FromSeconds(30);
    private string _stamp = string.Empty;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _stamp = Stamp();
        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(Interval, stoppingToken).ConfigureAwait(false);
            try { CheckOnce(); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException or System.Text.Json.JsonException or FormatException)
            {
                logger.LogWarning(ex, "LOG_LEVEL_RELOAD_FAILED — the current levels are kept");
            }
        }
    }

    /// <summary>Re-reads the levels if a configuration file changed since the last check.</summary>
    internal string? CheckOnce()
    {
        var stamp = Stamp();
        if (string.Equals(stamp, _stamp, StringComparison.Ordinal)) return null;
        _stamp = stamp;
        var shippedPath = Path.Combine(location.ContentRoot, "appsettings.json");
        var shipped = File.Exists(shippedPath) ? File.ReadAllText(shippedPath) : "{}";
        var json = location.SitePath is { } site && File.Exists(site) ? SiteConfiguration.Merge(shipped, File.ReadAllText(site)) : shipped;
        var configuration = new ConfigurationBuilder().AddJsonStream(new MemoryStream(Encoding.UTF8.GetBytes(json))).Build();
        var changed = levels.Apply(configuration);
        if (changed is not null) logger.LogWarning("LOG_LEVEL_CHANGED {Changes}", changed);
        return changed;
    }

    private string Stamp()
    {
        static string Of(string? path) => path is not null && File.Exists(path) ? File.GetLastWriteTimeUtc(path).Ticks.ToString(System.Globalization.CultureInfo.InvariantCulture) : "-";
        return Of(location.SitePath) + "|" + Of(Path.Combine(location.ContentRoot, "appsettings.json"));
    }
}
