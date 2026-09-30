using ErpOnecAgent.Service.Runtime;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace ErpOnecAgent.IntegrationTests;

/// <summary>Release update model: shipped appsettings.json + site appsettings.site.json.</summary>
public sealed class SiteConfigurationTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("site-config-").FullName;

    private const string Shipped = """
        {
          // shipped defaults
          "Agent": { "AgentId": "CHANGE-ME", "HeartbeatIntervalSeconds": 60 },
          "Commands": { "SupportedTypes": [ "a", "b", "c" ] },
          "Storage": { "FailedBatchRetentionDays": 7 }
        }
        """;

    [Fact]
    public void Site_values_override_shipped_ones_and_new_shipped_settings_keep_their_defaults()
    {
        var configuration = Build("""{ "agent": { "AgentId": "site-1" } }""");

        Assert.Equal("site-1", configuration["Agent:AgentId"]);
        Assert.Equal("60", configuration["Agent:HeartbeatIntervalSeconds"]);
        Assert.Equal("7", configuration["Storage:FailedBatchRetentionDays"]);
    }

    [Fact]
    public void A_site_array_replaces_the_shipped_array_whole()
    {
        var configuration = Build("""{ "Commands": { "SupportedTypes": [ "x" ] } }""");

        Assert.Equal(["x"], configuration.GetSection("Commands:SupportedTypes").Get<string[]>()!);
    }

    [Fact]
    public void The_environment_and_the_command_line_still_override_the_site_file()
    {
        var configuration = Build("""{ "Agent": { "AgentId": "site-1" } }""", extra: new Dictionary<string, string?> { ["Agent:AgentId"] = "override" });

        Assert.Equal("override", configuration["Agent:AgentId"]);
    }

    [Fact]
    public void A_named_site_file_that_is_missing_stops_the_start()
    {
        var manager = Manager(Path.Combine(_directory, "absent.json"));

        Assert.Throws<FileNotFoundException>(() => SiteConfiguration.Apply(manager, _directory));
    }

    [Theory]
    [InlineData("--migrate", "--SiteConfigPath=PATH")] // after a valueless switch, which the command-line provider would pair with it
    [InlineData("--SiteConfigPath", "PATH")]
    public void The_site_path_is_taken_from_the_arguments_in_either_form(string first, string second)
    {
        var sitePath = Path.Combine(_directory, "custom.json");
        File.WriteAllText(sitePath, """{ "Agent": { "AgentId": "from-args" } }""");
        File.WriteAllText(Path.Combine(_directory, "appsettings.json"), Shipped);
        var manager = new ConfigurationManager();
        manager.SetBasePath(_directory);
        manager.AddJsonFile("appsettings.json", optional: true, reloadOnChange: false);

        Assert.Equal(sitePath, SiteConfiguration.Apply(manager, _directory, [first.Replace("PATH", sitePath, StringComparison.Ordinal), second.Replace("PATH", sitePath, StringComparison.Ordinal)]));
        Assert.Equal("from-args", manager["Agent:AgentId"]);
    }

    [Fact]
    public void A_site_file_that_is_not_an_object_is_refused()
    {
        Assert.Throws<InvalidDataException>(() => SiteConfiguration.Merge(Shipped, "[]"));
    }

    private ConfigurationManager Build(string site, Dictionary<string, string?>? extra = null)
    {
        var sitePath = Path.Combine(_directory, SiteConfiguration.FileName);
        File.WriteAllText(sitePath, site);
        var manager = Manager(sitePath, extra);
        Assert.Equal(sitePath, SiteConfiguration.Apply(manager, _directory));
        return manager;
    }

    private ConfigurationManager Manager(string sitePath, Dictionary<string, string?>? extra = null)
    {
        File.WriteAllText(Path.Combine(_directory, "appsettings.json"), Shipped);
        var manager = new ConfigurationManager();
        manager.SetBasePath(_directory);
        manager.AddJsonFile("appsettings.json", optional: true, reloadOnChange: false);
        manager.AddInMemoryCollection(new Dictionary<string, string?>(extra ?? []) { [SiteConfiguration.PathSetting] = sitePath });
        return manager;
    }

    public void Dispose() => Directory.Delete(_directory, recursive: true);
}
