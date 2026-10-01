using System.Diagnostics;

namespace ErpOnecAgent.Service.Diagnostics;

/// <summary>
/// Debug trace of every outgoing HTTP call (ERP and 1C): method, host, path and query (truncated),
/// status, duration, response size and ERP's X-Request-Id. Never headers or bodies — so never the
/// Authorization header, credentials or data rows. Added to every HttpClient as the outermost
/// handler, so one line describes one logical call (retries inside it included). Costs nothing when
/// Debug is off.
/// </summary>
public sealed class HttpTraceHandler(ILogger<HttpTraceHandler> logger) : DelegatingHandler
{
    private const int MaxPathLength = 300;

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        if (!logger.IsEnabled(LogLevel.Debug)) return await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
        var started = Stopwatch.GetTimestamp();
        var target = Describe(request.RequestUri);
        try
        {
            var response = await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
            var requestId = response.Headers.TryGetValues("X-Request-Id", out var values) ? values.FirstOrDefault() : null;
            logger.LogDebug("HTTP {Method} {Target} -> {Status} in {ElapsedMs} ms, {Bytes} bytes, X-Request-Id={RequestId}",
                request.Method.Method, target, (int)response.StatusCode, (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds,
                response.Content.Headers.ContentLength, requestId);
            return response;
        }
        catch (Exception ex)
        {
            logger.LogDebug("HTTP {Method} {Target} -> {Error} after {ElapsedMs} ms",
                request.Method.Method, target, ex.GetType().Name, (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            throw;
        }
    }

    internal static string Describe(Uri? uri)
    {
        if (uri is null) return "(no uri)";
        // No user info is ever part of the agent's URLs; it is dropped regardless.
        var text = uri.IsAbsoluteUri ? uri.Host + (uri.IsDefaultPort ? string.Empty : ":" + uri.Port.ToString(System.Globalization.CultureInfo.InvariantCulture)) + Uri.UnescapeDataString(uri.PathAndQuery) : uri.OriginalString;
        return text.Length <= MaxPathLength ? text : text[..MaxPathLength] + "…";
    }
}
