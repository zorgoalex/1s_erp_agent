using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using ErpOnecAgent.Application.Etl;
using ErpOnecAgent.Domain.Etl;

namespace ErpOnecAgent.Infrastructure.OneC;

// "Who changed a document" (user decision 2026-10-02, variant b): the read-only method
// GET {CommandApiBaseUrl}/objectchanges of the ERPIntegration.Core extension (0.4.0+) reads the 1C
// event log. Contract: repo_1c_extension/contracts/objectchanges-v1.md; ERP set: agent-bridge
// to-erp/0098, to-onec/0088.
//   GET objectchanges?from=<UTC>&to=<UTC>&limit=<1..2000>[&cursor=<c>]   (both bounds inclusive, to > from)
//   200 → {protocolVersion:1, events:[{atUtc,eventKind,objectType,objectRef,userId|null,userName}], hasMore, nextCursor}
// One request covers at most 31 days (the agent asks for one day). Only committed changes are returned;
// a change whose transaction was still open when its second was read is picked up by the overlap.
// The entity definition names this source by its path "ext:objectchanges"; its filter is
// "from=yyyy-MM-ddTHH:mm:ssZ" — where a FULL read starts. An incremental read starts at the committed
// watermark minus overlapMinutes (never before the filter's start) and ends at the run's upper bound.
// The period is read in windows of one day, each paged by the server cursor. Rows are projected to
// the definition's select + key fields + updatedAtField, so ERP decides which fields leave 1C.
// The read credential is used (the same user as OData). A non-200 answer fails the entity like an
// OData failure does (HttpRequestException with the status); nothing is retried here — the next
// scheduled run reads the same period again.
public sealed class OnecObjectChangesClient(HttpClient httpClient, OnecAuthentication authentication)
{
    public const string EntityPath = "ext:objectchanges";
    internal const int PageLimit = 2000;
    internal const int MaxPagesPerWindow = 5000;
    internal const int MaxBodyBytes = 32 * 1024 * 1024;
    internal static readonly TimeSpan Window = TimeSpan.FromDays(1);
    private const string TimeFormat = "yyyy-MM-dd'T'HH:mm:ss'Z'";
    private const string FilterPrefix = "from=";

    public async IAsyncEnumerable<JsonElement> ReadAsync(EtlEntityDefinition entity, EtlCursor? committedCursor, EtlCursor upperBound, bool full, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var start = Validate(entity);
        var from = start;
        if (!full && EtlCursorPolicy.QueryFrom(committedCursor, entity.OverlapMinutes).UpdatedAtUtc is { } committed && committed > from) from = committed;
        from = TruncateToSecond(from);
        var to = TruncateToSecond(upperBound.UpdatedAtUtc ?? DateTimeOffset.UtcNow);
        var fields = entity.Select.Concat(entity.EffectiveKeyFields()).Append(entity.UpdatedAtField!).Distinct(StringComparer.Ordinal).ToArray();

        // Windows are disjoint by whole seconds: [from, from+1d-1s], [from+1d, …]. The method requires
        // to > from, so a trailing one-second remainder is left to the next run's overlap.
        for (var windowStart = from; windowStart < to;)
        {
            var windowEnd = windowStart + Window - TimeSpan.FromSeconds(1);
            if (windowEnd > to) windowEnd = to;
            string? cursor = null;
            for (var page = 1; ; page++)
            {
                if (page > MaxPagesPerWindow) throw new InvalidDataException($"objectchanges returned more than {MaxPagesPerWindow} pages for one window.");
                var (events, next) = await ReadPageAsync(windowStart, windowEnd, cursor, cancellationToken).ConfigureAwait(false);
                foreach (var item in events) yield return Project(item, fields);
                if (next is null) break;
                if (string.Equals(next, cursor, StringComparison.Ordinal)) throw new InvalidDataException("objectchanges returned the same cursor twice.");
                cursor = next;
            }
            windowStart = windowEnd + TimeSpan.FromSeconds(1);
        }
    }

    private async Task<(List<JsonElement> Events, string? NextCursor)> ReadPageAsync(DateTimeOffset from, DateTimeOffset to, string? cursor, CancellationToken cancellationToken)
    {
        var query = $"objectchanges?from={Format(from)}&to={Format(to)}&limit={PageLimit.ToString(CultureInfo.InvariantCulture)}";
        if (cursor is not null) query += "&cursor=" + Uri.EscapeDataString(cursor);
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri(query, UriKind.Relative));
        request.Headers.TryAddWithoutValidation("Accept", "application/json");
        await authentication.ApplyAsync(request, cancellationToken).ConfigureAwait(false);

        // ResponseHeadersRead ends HttpClient.Timeout at the headers; the body gets the same deadline.
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (httpClient.Timeout > TimeSpan.Zero && httpClient.Timeout != Timeout.InfiniteTimeSpan) deadline.CancelAfter(httpClient.Timeout);
        using var response = await httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, deadline.Token).ConfigureAwait(false);
        if (response.StatusCode != System.Net.HttpStatusCode.OK)
            throw new HttpRequestException($"objectchanges answered {(int)response.StatusCode}.", null, response.StatusCode);

        await using var body = await response.Content.ReadAsStreamAsync(deadline.Token).ConfigureAwait(false);
        using var buffer = new MemoryStream();
        var chunk = new byte[81920];
        int read;
        while ((read = await body.ReadAsync(chunk, deadline.Token).ConfigureAwait(false)) > 0)
        {
            if (buffer.Length + read > MaxBodyBytes) throw new InvalidDataException("objectchanges response exceeds the size limit.");
            buffer.Write(chunk, 0, read);
        }
        using var document = JsonDocument.Parse(buffer.GetBuffer().AsMemory(0, (int)buffer.Length));
        var root = document.RootElement;
        if (root.ValueKind != JsonValueKind.Object
            || !root.TryGetProperty("protocolVersion", out var version) || version.ValueKind != JsonValueKind.Number || version.GetInt32() != 1
            || !root.TryGetProperty("events", out var events) || events.ValueKind != JsonValueKind.Array
            || !root.TryGetProperty("hasMore", out var hasMore) || hasMore.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
            throw new InvalidDataException("objectchanges response is not protocol version 1.");

        var items = new List<JsonElement>(events.GetArrayLength());
        foreach (var item in events.EnumerateArray())
        {
            if (item.ValueKind != JsonValueKind.Object) throw new InvalidDataException("objectchanges event is not an object.");
            items.Add(item.Clone());
        }
        if (items.Count > PageLimit) throw new InvalidDataException("objectchanges returned more events than the requested limit.");
        if (hasMore.ValueKind == JsonValueKind.False) return (items, null);
        // A page may be short or even empty and still have more: the server counts every log record
        // towards its limits but returns only committed ones (Obmen to-svc/0054). The cursor must move.
        if (!root.TryGetProperty("nextCursor", out var next) || next.ValueKind != JsonValueKind.String || string.IsNullOrWhiteSpace(next.GetString()))
            throw new InvalidDataException("objectchanges reported more pages without a usable cursor.");
        return (items, next.GetString());
    }

    // Only the requested fields leave the agent; a requested field the event lacks is sent as null,
    // so the event key (which includes userId) is built the same way every time. Values keep the
    // exact JSON text 1C sent (the key is built from raw text, as for OData rows).
    private static JsonElement Project(JsonElement item, string[] fields)
    {
        using var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var field in fields)
            {
                writer.WritePropertyName(field);
                if (item.TryGetProperty(field, out var value)) writer.WriteRawValue(value.GetRawText(), skipInputValidation: true);
                else writer.WriteNullValue();
            }
            writer.WriteEndObject();
        }
        using var document = JsonDocument.Parse(buffer.GetBuffer().AsMemory(0, (int)buffer.Length));
        return document.RootElement.Clone();
    }

    /// <summary>Checks the definition and returns the start of a full read (the filter's from=).</summary>
    internal static DateTimeOffset Validate(EtlEntityDefinition entity)
    {
        if (!string.Equals(entity.ODataPath, EntityPath, StringComparison.Ordinal))
            throw new InvalidDataException($"Unknown extension source '{entity.ODataPath}' in entity '{entity.EntityCode}'.");
        if (!string.Equals(entity.UpdatedAtField, "atUtc", StringComparison.Ordinal))
            throw new InvalidDataException($"Entity '{entity.EntityCode}' must use updatedAtField 'atUtc'.");
        if (entity.Filter is null || !entity.Filter.StartsWith(FilterPrefix, StringComparison.Ordinal)
            || !DateTimeOffset.TryParseExact(entity.Filter[FilterPrefix.Length..], TimeFormat, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var start))
            throw new InvalidDataException($"Entity '{entity.EntityCode}' needs the filter 'from=yyyy-MM-ddTHH:mm:ssZ'.");
        return start;
    }

    private static string Format(DateTimeOffset value) => value.UtcDateTime.ToString(TimeFormat, CultureInfo.InvariantCulture);

    private static DateTimeOffset TruncateToSecond(DateTimeOffset value) => new(value.UtcTicks - value.UtcTicks % TimeSpan.TicksPerSecond, TimeSpan.Zero);
}

/// <summary>
/// The entity source the extraction worker reads: OData sets go to <see cref="OnecODataClient"/>, sets
/// whose path starts with "ext:" to the extension method client. An extension set has no $count and no
/// key pass, so its full reads are reported as completeness not_checked.
/// </summary>
public sealed class OnecEntitySource(OnecODataClient odata, OnecObjectChangesClient changes) : Application.Abstractions.IOnecODataClient
{
    public IAsyncEnumerable<JsonElement> ReadEntityAsync(EtlEntityDefinition entity, EtlCursor? committedCursor, EtlCursor upperBound, bool full, CancellationToken cancellationToken) =>
        entity.IsExtensionSource()
            ? changes.ReadAsync(entity, committedCursor, upperBound, full, cancellationToken)
            : odata.ReadEntityAsync(entity, committedCursor, upperBound, full, cancellationToken);

    public IAsyncEnumerable<JsonElement> ReadKeysAsync(EtlEntityDefinition entity, CancellationToken cancellationToken) =>
        entity.IsExtensionSource() ? throw new NotSupportedException("An extension source has no key pass.") : odata.ReadKeysAsync(entity, cancellationToken);

    public Task<long> CountAsync(EtlEntityDefinition entity, CancellationToken cancellationToken) =>
        entity.IsExtensionSource() ? throw new NotSupportedException("An extension source has no count.") : odata.CountAsync(entity, cancellationToken);

    public Task<bool> CheckAsync(CancellationToken cancellationToken) => odata.CheckAsync(cancellationToken);
}
