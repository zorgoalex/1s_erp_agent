using ErpOnecAgent.Application.Configuration;
using Microsoft.Extensions.Options;

namespace ErpOnecAgent.Service.Runtime;

/// <summary>
/// OneC:QuietWindowLocal at run time: workers ask it before touching 1C, and the HTTP handler below is
/// the hard stop — inside the window no request to 1C leaves the process, whoever asked.
/// </summary>
public sealed class OnecQuietGate(IOptions<OnecOptions> options, ILogger<OnecQuietGate> logger)
{
    private readonly QuietWindow? _window = QuietWindow.TryParse(options.Value.QuietWindowLocal, out var window) ? window : null;
    private readonly TimeSpan _lead = TimeSpan.FromMinutes(Math.Max(0, options.Value.QuietLeadMinutes));
    private int _announced;

    /// <summary>The local time of day; replaceable in tests.</summary>
    internal Func<TimeSpan> LocalTimeOfDay { get; init; } = static () => DateTimeOffset.Now.TimeOfDay;

    public bool IsConfigured => _window is not null;

    /// <summary>No request to 1C may be made now.</summary>
    public bool IsQuiet()
    {
        var quiet = _window?.Contains(LocalTimeOfDay()) == true;
        if (quiet && Interlocked.Exchange(ref _announced, 1) == 0) logger.LogInformation("ONEC_QUIET_WINDOW_ENTERED Window={Window} — no requests to 1C until it ends", _window);
        if (!quiet && Interlocked.Exchange(ref _announced, 0) == 1) logger.LogInformation("ONEC_QUIET_WINDOW_LEFT Window={Window}", _window);
        return quiet;
    }

    /// <summary>A run must not start now: the window is open or opens too soon for the run to finish.</summary>
    public bool BlocksNewRun() => IsQuiet() || _window?.ContainsOrStartsWithin(LocalTimeOfDay(), _lead) == true;
}

/// <summary>Thrown instead of sending a request to 1C inside the quiet window.</summary>
public sealed class OnecQuietWindowException() : HttpRequestException("The 1C quiet window is open (OneC:QuietWindowLocal); the request was not sent.");

/// <summary>The hard stop on every 1C HTTP client.</summary>
public sealed class OnecQuietWindowHandler(OnecQuietGate gate) : DelegatingHandler
{
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
        gate.IsQuiet() ? Task.FromException<HttpResponseMessage>(new OnecQuietWindowException()) : base.SendAsync(request, cancellationToken);
}
