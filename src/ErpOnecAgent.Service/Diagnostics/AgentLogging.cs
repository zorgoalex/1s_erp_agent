using System.Globalization;
using Serilog;
using Serilog.Core;
using Serilog.Events;

namespace ErpOnecAgent.Service.Diagnostics;

/// <summary>
/// Agent logging (section <c>AgentLogging</c> of the shipped appsettings.json / site file):
/// <list type="bullet">
/// <item>levels: <c>MinimumLevel</c> (default Debug for the first months of operation) and per-source
/// <c>Overrides</c> (noisy libraries stay at Warning); both can be changed in the site file while the
/// agent runs — <see cref="LoggingLevelWatcher"/> applies them within 30 s, no restart;</item>
/// <item>files: JSON lines in <c>{DataDirectory}\logs\agent-YYYYMMDD.json</c>, a new file every day AND
/// whenever <c>FileSizeLimitMegabytes</c> is reached (<c>agent-YYYYMMDD_001.json</c>, …); at most
/// <c>RetainedFileCountLimit</c> files and <c>RetainedDays</c> days are kept.</item>
/// </list>
/// Sizes and retention apply at start; levels also at run time.
/// </summary>
public sealed class AgentLogging
{
    public const string SectionName = "AgentLogging";

    /// <summary>Sources that get their own switch; a source configured in Overrides at start is added too.</summary>
    private static readonly string[] DefaultOverrideSources = ["Microsoft", "System.Net.Http", "Polly"];

    private readonly LoggingLevelSwitch _minimum = new(LogEventLevel.Debug);
    private readonly Dictionary<string, LoggingLevelSwitch> _overrides = new(StringComparer.OrdinalIgnoreCase);

    public LogEventLevel MinimumLevel => _minimum.MinimumLevel;

    public IReadOnlyDictionary<string, LogEventLevel> OverrideLevels =>
        _overrides.ToDictionary(static pair => pair.Key, static pair => pair.Value.MinimumLevel, StringComparer.OrdinalIgnoreCase);

    /// <summary>Builds the Serilog logger from configuration; the returned instance owns the live level switches.</summary>
    public static (Logger Logger, AgentLogging Levels) Create(IConfiguration configuration, string logDirectory)
    {
        var section = configuration.GetSection(SectionName);
        var levels = new AgentLogging();
        levels._minimum.MinimumLevel = ParseLevel(section["MinimumLevel"], LogEventLevel.Debug);
        foreach (var source in DefaultOverrideSources.Concat(section.GetSection("Overrides").GetChildren().Select(static child => child.Key)).Distinct(StringComparer.OrdinalIgnoreCase))
            levels._overrides[source] = new LoggingLevelSwitch(ParseLevel(section.GetSection("Overrides")[source], LogEventLevel.Warning));

        var sizeMb = Math.Clamp(ReadInt(section["FileSizeLimitMegabytes"], 50), 1, 1024);
        var fileCount = Math.Clamp(ReadInt(section["RetainedFileCountLimit"], 100), 2, 10_000);
        var days = Math.Clamp(ReadInt(section["RetainedDays"], 30), 1, 3650);
        var consoleLevel = ParseLevel(section["ConsoleMinimumLevel"], LogEventLevel.Information);

        var logger = new LoggerConfiguration().MinimumLevel.ControlledBy(levels._minimum);
        foreach (var (source, levelSwitch) in levels._overrides) logger = logger.MinimumLevel.Override(source, levelSwitch);
        var built = logger
            .Enrich.FromLogContext()
            .WriteTo.Console(restrictedToMinimumLevel: consoleLevel, formatProvider: CultureInfo.InvariantCulture)
            .WriteTo.File(new Serilog.Formatting.Json.JsonFormatter(), Path.Combine(logDirectory, "agent-.json"),
                rollingInterval: RollingInterval.Day,
                fileSizeLimitBytes: sizeMb * 1024L * 1024L,
                rollOnFileSizeLimit: true,
                retainedFileCountLimit: fileCount,
                retainedFileTimeLimit: TimeSpan.FromDays(days),
                shared: true)
            .CreateLogger();
        return (built, levels);
    }

    /// <summary>Applies the levels of <paramref name="configuration"/>; returns a description of what changed, or null.</summary>
    public string? Apply(IConfiguration configuration)
    {
        var section = configuration.GetSection(SectionName);
        var changes = new List<string>();
        var minimum = ParseLevel(section["MinimumLevel"], LogEventLevel.Debug);
        if (minimum != _minimum.MinimumLevel)
        {
            changes.Add($"MinimumLevel {_minimum.MinimumLevel} -> {minimum}");
            _minimum.MinimumLevel = minimum;
        }
        foreach (var (source, levelSwitch) in _overrides)
        {
            var level = ParseLevel(section.GetSection("Overrides")[source], LogEventLevel.Warning);
            if (level == levelSwitch.MinimumLevel) continue;
            changes.Add($"{source} {levelSwitch.MinimumLevel} -> {level}");
            levelSwitch.MinimumLevel = level;
        }
        return changes.Count == 0 ? null : string.Join("; ", changes);
    }

    // Serilog names plus the Microsoft ones (Trace, Critical, None) operators may know better.
    internal static LogEventLevel ParseLevel(string? value, LogEventLevel fallback) => value?.Trim().ToUpperInvariant() switch
    {
        null or "" => fallback,
        "VERBOSE" or "TRACE" => LogEventLevel.Verbose,
        "DEBUG" => LogEventLevel.Debug,
        "INFORMATION" or "INFO" => LogEventLevel.Information,
        "WARNING" or "WARN" => LogEventLevel.Warning,
        "ERROR" => LogEventLevel.Error,
        "FATAL" or "CRITICAL" or "NONE" => LogEventLevel.Fatal,
        _ => fallback
    };

    private static int ReadInt(string? value, int fallback) =>
        int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) ? parsed : fallback;
}
