using System.Net;
using System.Text;
using System.Text.Json;
using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Domain.Etl;
using ErpOnecAgent.Infrastructure.OneC;
using Microsoft.Extensions.Options;
using Xunit;

namespace ErpOnecAgent.UnitTests;

/// <summary>
/// Windowed incremental (user decision 2026-10-02): hourly reads of documents and register movements
/// cover only the last N days; a full read still covers everything.
/// </summary>
public sealed class IncrementalWindowTests
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);
    private static readonly EtlEntityDefinition Plain = new("doc_sales_shipments", "Document_РасходнаяНакладная", "Ref_Key", null, "DeletionMark",
        ["Ref_Key", "Date"], "incremental", 100, 0, Filter: "Date ge datetime'2025-12-01T00:00:00'");
    private static readonly EtlEntityDefinition Windowed = Plain with { WindowField = "Date", IncrementalWindowDays = 60 };
    private static readonly EtlCursor Upper = new(DateTimeOffset.Parse("2026-10-02T10:30:00Z", System.Globalization.CultureInfo.InvariantCulture), null);

    [Fact]
    public async Task An_incremental_read_adds_the_window_to_the_static_filter()
    {
        var handler = new Handler();

        await foreach (var _ in Client(handler).ReadEntityAsync(Windowed, new EtlCursor(null, "x"), Upper, full: false, CancellationToken.None)) { }

        var query = Uri.UnescapeDataString(Assert.Single(handler.Requests).RequestUri!.Query);
        Assert.Contains("$filter=(Date ge datetime'2025-12-01T00:00:00') and Date ge datetime'2026-08-03T00:00:00'", query, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_full_read_ignores_the_window()
    {
        var handler = new Handler();

        await foreach (var _ in Client(handler).ReadEntityAsync(Windowed, null, Upper, full: true, CancellationToken.None)) { }

        var query = Uri.UnescapeDataString(Assert.Single(handler.Requests).RequestUri!.Query);
        Assert.EndsWith("$filter=(Date ge datetime'2025-12-01T00:00:00')", query, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_set_without_a_window_reads_as_before_in_both_modes()
    {
        var handler = new Handler();
        var client = Client(handler);

        await foreach (var _ in client.ReadEntityAsync(Plain, new EtlCursor(null, "x"), Upper, full: false, CancellationToken.None)) { }
        await foreach (var _ in client.ReadEntityAsync(Plain, null, Upper, full: true, CancellationToken.None)) { }

        Assert.Equal(handler.Requests[0].RequestUri, handler.Requests[1].RequestUri);
    }

    [Fact]
    public void The_window_is_serialized_only_when_set_and_never_changes_the_domain()
    {
        var plain = JsonSerializer.Serialize(Plain, Web);
        var windowed = JsonSerializer.Serialize(Windowed, Web);
        var wider = JsonSerializer.Serialize(Windowed with { IncrementalWindowDays = 30 }, Web);

        Assert.DoesNotContain("window", plain, StringComparison.OrdinalIgnoreCase);
        var back = JsonSerializer.Deserialize<EtlEntityDefinition>(windowed, Web)!;
        Assert.Equal("Date", back.WindowField);
        Assert.Equal(60, back.IncrementalWindowDays);
        // How much an hourly read re-reads is not WHICH data the set is: no new baseline is needed.
        var fingerprint = EtlDomainFingerprint.Compute("ns", Plain.EntityCode, plain, "incremental");
        Assert.Equal(fingerprint, EtlDomainFingerprint.Compute("ns", Plain.EntityCode, windowed, "incremental"));
        Assert.Equal(fingerprint, EtlDomainFingerprint.Compute("ns", Plain.EntityCode, wider, "incremental"));
    }

    [Fact]
    public void A_windowed_set_is_a_delta_only_in_an_incremental_run()
    {
        Assert.Equal("delta", Windowed.ReadScopeFor("incremental"));
        Assert.Equal("full", Windowed.ReadScopeFor("bootstrap_full"));
        Assert.Equal("full", Windowed.ReadScopeFor("entity_reload"));
        Assert.Equal("full", Plain.ReadScopeFor("incremental"));
        Assert.Equal("delta", (Plain with { UpdatedAtField = "UpdatedAt" }).ReadScopeFor("incremental"));
    }

    [Theory]
    [InlineData("Date", 0)]       // a field without days
    [InlineData(null, 60)]        // days without a field
    [InlineData("Date", -1)]
    [InlineData("Date", 4000)]
    [InlineData("Date ge 1", 60)] // not an identifier
    public async Task An_incomplete_or_unsafe_window_is_refused_before_any_request(string? field, int days)
    {
        var handler = new Handler();
        var entity = Plain with { WindowField = field, IncrementalWindowDays = days };

        await Assert.ThrowsAsync<InvalidDataException>(async () =>
        {
            await foreach (var _ in Client(handler).ReadEntityAsync(entity, null, Upper, full: false, CancellationToken.None)) { }
        });
        Assert.Empty(handler.Requests);
    }

    [Fact]
    public void A_window_on_a_set_with_a_change_date_is_invalid()
    {
        Assert.False((Windowed with { UpdatedAtField = "UpdatedAt" }).HasValidIncrementalWindow());
        Assert.True(Windowed.HasValidIncrementalWindow());
        Assert.True(Plain.HasValidIncrementalWindow());
    }

    private static OnecODataClient Client(Handler handler) =>
        new(new HttpClient(handler) { BaseAddress = new Uri("http://127.0.0.1/test/odata/standard.odata/") },
            new OnecAuthentication(new StaticSecretStore(), Options.Create(new OnecOptions { CredentialSecretName = "test" })));

    private sealed class Handler : HttpMessageHandler
    {
        public List<HttpRequestMessage> Requests { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Requests.Add(request);
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("{\"value\":[]}", Encoding.UTF8, "application/json") });
        }
    }

    private sealed class StaticSecretStore : ISecretStore
    {
        public Task<string?> ReadAsync(string name, CancellationToken cancellationToken) => Task.FromResult<string?>("user:password");
        public Task SaveAsync(string name, string value, CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
