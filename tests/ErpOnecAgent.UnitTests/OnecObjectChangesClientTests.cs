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

/// <summary>"Who changed a document": the extension's objectchanges method as an ETL entity source.</summary>
public sealed class OnecObjectChangesClientTests
{
    private static readonly string[] Keys = ["atUtc", "eventKind", "objectType", "objectRef", "userId"];

    private static EtlEntityDefinition Entity(string? filter = "from=2025-12-01T00:00:00Z", string path = "ext:objectchanges", string? updatedAt = "atUtc", IReadOnlyList<string>? select = null) =>
        new("object_changes", path, "atUtc", updatedAt, null, select ?? ["atUtc", "eventKind", "objectType", "objectRef", "userId"], "incremental", 2000, 15, KeyFields: Keys, Filter: filter);

    private static DateTimeOffset Utc(string value) => DateTimeOffset.Parse(value, System.Globalization.CultureInfo.InvariantCulture);

    private static string Event(string at, string? userId = "11111111-1111-1111-1111-111111111111", string kind = "updated", string reference = "aaaaaaaa-0000-0000-0000-000000000001") =>
        $$"""{"atUtc":"{{at}}","eventKind":"{{kind}}","objectType":"Document_ЗаказПокупателя","objectRef":"{{reference}}","userId":{{(userId is null ? "null" : "\"" + userId + "\"")}},"userName":"Иванов"}""";

    private static string Page(string events, bool hasMore = false, string? next = null) =>
        $$"""{"protocolVersion":1,"events":[{{events}}],"hasMore":{{(hasMore ? "true" : "false")}}{{(next is null ? "" : ",\"nextCursor\":\"" + next + "\"")}}}""";

    [Fact]
    public async Task An_incremental_read_starts_at_the_watermark_minus_the_overlap_and_ends_at_the_upper_bound()
    {
        var handler = new Handler(_ => Page(Event("2026-10-02T08:50:00Z")));
        var committed = new EtlCursor(Utc("2026-10-02T09:00:00Z"), "x");

        var rows = await ReadAsync(handler, Entity(), committed, Utc("2026-10-02T10:00:07.5Z"), full: false);

        var query = Uri.UnescapeDataString(Assert.Single(handler.Requests).RequestUri!.PathAndQuery);
        Assert.Equal("/unf/hs/erp-integration/v1/objectchanges?from=2026-10-02T08:45:00Z&to=2026-10-02T10:00:07Z&limit=2000", query);
        Assert.Equal("Basic", handler.Requests[0].Headers.Authorization!.Scheme);
        Assert.Single(rows);
    }

    [Fact]
    public async Task A_full_read_starts_at_the_filter_and_walks_day_windows_that_never_overlap()
    {
        var handler = new Handler(_ => Page(string.Empty));

        await ReadAsync(handler, Entity("from=2026-09-30T00:00:00Z"), new EtlCursor(Utc("2026-10-02T09:00:00Z"), "x"), Utc("2026-10-02T06:00:00Z"), full: true);

        Assert.Equal(
        [
            "from=2026-09-30T00:00:00Z&to=2026-09-30T23:59:59Z",
            "from=2026-10-01T00:00:00Z&to=2026-10-01T23:59:59Z",
            "from=2026-10-02T00:00:00Z&to=2026-10-02T06:00:00Z"
        ], handler.Requests.Select(static r => r.RequestUri!.Query.TrimStart('?').Replace("&limit=2000", string.Empty, StringComparison.Ordinal)).ToArray());
    }

    [Fact]
    public async Task Pages_of_a_window_follow_the_server_cursor_in_order()
    {
        var handler = new Handler(request => request.RequestUri!.Query.Contains("cursor=20261002080001-1", StringComparison.Ordinal)
            ? Page(Event("2026-10-02T08:00:02Z"))
            : Page(Event("2026-10-02T08:00:00Z") + "," + Event("2026-10-02T08:00:01Z"), hasMore: true, next: "20261002080001-1"));

        var rows = await ReadAsync(handler, Entity(), new EtlCursor(Utc("2026-10-02T08:10:00Z"), null), Utc("2026-10-02T09:00:00Z"), full: false);

        Assert.Equal(2, handler.Requests.Count);
        Assert.Equal(["2026-10-02T08:00:00Z", "2026-10-02T08:00:01Z", "2026-10-02T08:00:02Z"], rows.Select(static r => r.GetProperty("atUtc").GetString()!).ToArray());
    }

    [Fact]
    public async Task An_empty_page_with_more_to_come_is_followed_by_its_cursor()
    {
        // The server counts uncommitted log records towards its limits but does not return them.
        var handler = new Handler(request => request.RequestUri!.Query.Contains("cursor=", StringComparison.Ordinal)
            ? Page(Event("2026-10-02T08:30:00Z"))
            : Page(string.Empty, hasMore: true, next: "20261002081500-3"));

        var rows = await ReadAsync(handler, Entity("from=2026-10-02T00:00:00Z"), null, Utc("2026-10-02T09:00:00Z"), full: true);

        Assert.Equal(2, handler.Requests.Count);
        Assert.Single(rows);
    }

    [Fact]
    public async Task Rows_carry_only_the_selected_fields_and_a_system_event_keeps_a_stable_key()
    {
        var handler = new Handler(_ => Page(Event("2026-10-02T08:00:00Z", userId: null)));

        var row = Assert.Single(await ReadAsync(handler, Entity("from=2026-10-02T00:00:00Z"), null, Utc("2026-10-02T09:00:00Z"), full: true));

        // userName was not selected: it does not leave the agent.
        Assert.Equal(Keys.Order(StringComparer.Ordinal), row.EnumerateObject().Select(static p => p.Name).Order(StringComparer.Ordinal));
        Assert.Equal(JsonValueKind.Null, row.GetProperty("userId").ValueKind);
        Assert.Equal("""["2026-10-02T08:00:00Z","updated","Document_ЗаказПокупателя","aaaaaaaa-0000-0000-0000-000000000001",null]""", Entity().SourceIdFrom(row));
    }

    [Fact]
    public async Task Nothing_is_requested_when_the_period_is_empty()
    {
        var handler = new Handler(_ => Page(string.Empty));

        Assert.Empty(await ReadAsync(handler, Entity("from=2026-10-02T09:00:00Z"), null, Utc("2026-10-02T09:00:00Z"), full: true));
        Assert.Empty(handler.Requests);
    }

    [Theory]
    [InlineData(HttpStatusCode.Forbidden)]
    [InlineData(HttpStatusCode.ServiceUnavailable)]
    [InlineData(HttpStatusCode.BadRequest)]
    public async Task A_refusal_fails_the_read_with_the_http_status(HttpStatusCode status)
    {
        var handler = new Handler(_ => "{}", status);

        var error = await Assert.ThrowsAsync<HttpRequestException>(() => ReadAsync(handler, Entity(), null, Utc("2026-10-02T09:00:00Z"), full: true));

        Assert.Equal(status, error.StatusCode);
    }

    [Theory]
    [InlineData("""{"protocolVersion":2,"events":[],"hasMore":false}""")]
    [InlineData("""{"protocolVersion":1,"events":[],"hasMore":true}""")] // more pages, no cursor
    [InlineData("""{"protocolVersion":1,"events":[1],"hasMore":false}""")]
    [InlineData("""{"protocolVersion":1,"hasMore":false}""")]
    public async Task A_response_outside_the_contract_is_refused(string body)
    {
        var handler = new Handler(_ => body);

        await Assert.ThrowsAsync<InvalidDataException>(() => ReadAsync(handler, Entity("from=2026-10-02T00:00:00Z"), null, Utc("2026-10-02T09:00:00Z"), full: true));
    }

    [Fact]
    public async Task A_cursor_that_repeats_is_refused_instead_of_looping()
    {
        var handler = new Handler(_ => Page(Event("2026-10-02T08:00:00Z"), hasMore: true, next: "same"));

        await Assert.ThrowsAsync<InvalidDataException>(() => ReadAsync(handler, Entity("from=2026-10-02T00:00:00Z"), null, Utc("2026-10-02T09:00:00Z"), full: true));
        Assert.Equal(2, handler.Requests.Count);
    }

    [Theory]
    [InlineData("ext:other", "from=2025-12-01T00:00:00Z", "atUtc")]
    [InlineData("ext:objectchanges", null, "atUtc")]
    [InlineData("ext:objectchanges", "from=2025-12-01", "atUtc")]
    [InlineData("ext:objectchanges", "Date ge datetime'2025-12-01T00:00:00'", "atUtc")]
    [InlineData("ext:objectchanges", "from=2025-12-01T00:00:00Z", null)]
    public async Task A_definition_the_source_cannot_serve_is_refused_before_any_request(string path, string? filter, string? updatedAt)
    {
        var handler = new Handler(_ => Page(string.Empty));

        await Assert.ThrowsAsync<InvalidDataException>(() => ReadAsync(handler, Entity(filter, path, updatedAt), null, Utc("2026-10-02T09:00:00Z"), full: true));
        Assert.Empty(handler.Requests);
    }

    [Fact]
    public async Task The_entity_source_routes_extension_sets_and_has_no_count_or_key_pass_for_them()
    {
        var changes = new Handler(_ => Page(Event("2026-10-02T08:00:00Z")));
        var odata = new Handler(_ => """{"value":[]}""");
        var auth = new OnecAuthentication(new StaticSecretStore(), Options.Create(new OnecOptions { CredentialSecretName = "test" }));
        var source = new OnecEntitySource(
            new OnecODataClient(new HttpClient(odata) { BaseAddress = new Uri("http://127.0.0.1/unf/odata/standard.odata/") }, auth),
            new OnecObjectChangesClient(new HttpClient(changes) { BaseAddress = new Uri("http://127.0.0.1/unf/hs/erp-integration/v1/") }, auth));

        var rows = new List<JsonElement>();
        await foreach (var row in source.ReadEntityAsync(Entity("from=2026-10-02T00:00:00Z"), null, new EtlCursor(Utc("2026-10-02T09:00:00Z"), null), true, CancellationToken.None)) rows.Add(row);
        var catalog = new EtlEntityDefinition("items", "Catalog_Номенклатура", "Ref_Key", null, "DeletionMark", ["Ref_Key"], "incremental", 100, 0);
        await foreach (var _ in source.ReadEntityAsync(catalog, null, new EtlCursor(DateTimeOffset.UtcNow, null), true, CancellationToken.None)) { }

        Assert.Single(rows);
        Assert.Single(changes.Requests);
        Assert.Single(odata.Requests);
        Assert.True(Entity().IsExtensionSource());
        Assert.False(catalog.IsExtensionSource());
        Assert.Throws<NotSupportedException>(() => { _ = source.CountAsync(Entity(), CancellationToken.None); });
        Assert.Throws<NotSupportedException>(() => source.ReadKeysAsync(Entity(), CancellationToken.None));
    }

    private static async Task<List<JsonElement>> ReadAsync(Handler handler, EtlEntityDefinition entity, EtlCursor? committed, DateTimeOffset upper, bool full)
    {
        var client = new OnecObjectChangesClient(new HttpClient(handler) { BaseAddress = new Uri("http://127.0.0.1/unf/hs/erp-integration/v1/") },
            new OnecAuthentication(new StaticSecretStore(), Options.Create(new OnecOptions { CredentialSecretName = "test" })));
        var rows = new List<JsonElement>();
        await foreach (var row in client.ReadAsync(entity, committed, new EtlCursor(upper, null), full, CancellationToken.None)) rows.Add(row);
        return rows;
    }

    private sealed class Handler(Func<HttpRequestMessage, string> body, HttpStatusCode status = HttpStatusCode.OK) : HttpMessageHandler
    {
        public List<HttpRequestMessage> Requests { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Requests.Add(request);
            return Task.FromResult(new HttpResponseMessage(status) { Content = new StringContent(body(request), Encoding.UTF8, "application/json") });
        }
    }

    private sealed class StaticSecretStore : ISecretStore
    {
        public Task<string?> ReadAsync(string name, CancellationToken cancellationToken) => Task.FromResult<string?>("user:password");
        public Task SaveAsync(string name, string value, CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
