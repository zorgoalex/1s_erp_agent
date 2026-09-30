using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Configuration.Json;

namespace ErpOnecAgent.Service.Runtime;

/// <summary>
/// Release update model: the release ships <c>appsettings.json</c> (defaults, replaced on every
/// update); the site keeps only its own values in <c>appsettings.site.json</c> outside the install
/// directory (default <c>%ProgramData%\ErpOnecAgent\config</c>, overridable with the
/// <c>SiteConfigPath</c> setting from the command line or environment). An update therefore never
/// touches site values, and a setting a new release introduces takes its shipped default.
/// <para>
/// The two files are merged here rather than stacked as configuration sources: stacked sources
/// merge arrays index by index, so a site list shorter than the shipped one would keep the shipped
/// tail. Here objects merge key by key and any other value — arrays included — is replaced whole.
/// </para>
/// </summary>
internal static class SiteConfiguration
{
    public const string PathSetting = "SiteConfigPath";
    public const string FileName = "appsettings.site.json";

    public static string DefaultPath =>
        Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData), "ErpOnecAgent", "config", FileName);

    /// <summary>The site file in use, or null when there is none (the shipped file alone applies).</summary>
    public static string? Apply(IConfigurationManager configuration, string contentRoot, IReadOnlyList<string>? args = null)
    {
        var explicitPath = FromArgs(args) ?? configuration[PathSetting];
        var sitePath = Path.GetFullPath(string.IsNullOrWhiteSpace(explicitPath) ? DefaultPath : explicitPath);
        if (!File.Exists(sitePath))
        {
            // An explicitly named site file must exist: silently running on the shipped defaults
            // would point the agent at the example endpoints.
            if (!string.IsNullOrWhiteSpace(explicitPath)) throw new FileNotFoundException($"Site configuration '{sitePath}' was not found.", sitePath);
            return null;
        }

        var sources = configuration.Sources;
        var index = -1;
        for (var i = 0; i < sources.Count; i++)
        {
            if (sources[i] is JsonConfigurationSource { Path: "appsettings.json" }) { index = i; break; }
        }
        var shippedPath = Path.Combine(contentRoot, "appsettings.json");
        var merged = Merge(File.Exists(shippedPath) ? File.ReadAllText(shippedPath) : "{}", File.ReadAllText(sitePath));
        var source = new JsonStreamConfigurationSource { Stream = new MemoryStream(Encoding.UTF8.GetBytes(merged)) };
        if (index >= 0)
        {
            sources.RemoveAt(index);
            sources.Insert(index, source);
        }
        else
        {
            // No shipped file source (a test host): the merged document goes first, so the
            // environment and the command line still override it.
            sources.Insert(0, source);
        }
        return sitePath;
    }

    // The command-line provider pairs a valueless switch with the next argument, so
    // "--migrate --SiteConfigPath=X" would hand X to --migrate. The path is taken from the
    // arguments directly: --SiteConfigPath=X or --SiteConfigPath X, anywhere.
    private static string? FromArgs(IReadOnlyList<string>? args)
    {
        if (args is null) return null;
        var prefix = "--" + PathSetting;
        for (var i = 0; i < args.Count; i++)
        {
            if (args[i].StartsWith(prefix + "=", StringComparison.OrdinalIgnoreCase)) return args[i][(prefix.Length + 1)..];
            if (string.Equals(args[i], prefix, StringComparison.OrdinalIgnoreCase) && i + 1 < args.Count) return args[i + 1];
        }
        return null;
    }

    /// <summary>Overlays <paramref name="siteJson"/> on <paramref name="shippedJson"/>: objects merge recursively, anything else is replaced.</summary>
    public static string Merge(string shippedJson, string siteJson)
    {
        var options = new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip, AllowTrailingCommas = true };
        var shipped = JsonNode.Parse(shippedJson, documentOptions: options) as JsonObject ?? throw new InvalidDataException("The shipped appsettings.json is not a JSON object.");
        var site = JsonNode.Parse(siteJson, documentOptions: options) as JsonObject ?? throw new InvalidDataException("The site configuration is not a JSON object.");
        Overlay(shipped, site);
        return shipped.ToJsonString();
    }

    private static void Overlay(JsonObject target, JsonObject overlay)
    {
        foreach (var (key, value) in overlay.ToList())
        {
            // Configuration keys are case-insensitive: a site "etl" overrides the shipped "Etl".
            var existing = target.FirstOrDefault(pair => string.Equals(pair.Key, key, StringComparison.OrdinalIgnoreCase));
            if (existing.Key is not null && existing.Value is JsonObject targetChild && value is JsonObject overlayChild)
            {
                Overlay(targetChild, overlayChild);
                continue;
            }
            if (existing.Key is not null) target.Remove(existing.Key);
            overlay.Remove(key);
            target[key] = value;
        }
    }
}
