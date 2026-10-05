using System.Globalization;

namespace ErpOnecAgent.Application.Configuration;

/// <summary>
/// A daily interval of LOCAL time in which the agent makes no request to 1C (OneC:QuietWindowLocal,
/// "HH:mm-HH:mm", may cross midnight). Meant for a computer that is rebooted on a schedule while the
/// file base is published: at that moment no 1C session of the agent's is open (production base found
/// with a damaged file, 2026-10-05; user and 1C side, to-svc/0069).
/// </summary>
public sealed class QuietWindow
{
    private readonly TimeSpan _start;
    private readonly TimeSpan _end;

    private QuietWindow(TimeSpan start, TimeSpan end) => (_start, _end) = (start, end);

    /// <summary>null or blank: no window. Anything else must be "HH:mm-HH:mm" with different ends.</summary>
    public static bool TryParse(string? text, out QuietWindow? window)
    {
        window = null;
        if (string.IsNullOrWhiteSpace(text)) return true;
        var parts = text.Split('-', StringSplitOptions.TrimEntries);
        if (parts.Length != 2
            || !TimeSpan.TryParseExact(parts[0], "hh\\:mm", CultureInfo.InvariantCulture, out var start)
            || !TimeSpan.TryParseExact(parts[1], "hh\\:mm", CultureInfo.InvariantCulture, out var end)
            || start == end) return false;
        window = new QuietWindow(start, end);
        return true;
    }

    /// <summary>The window contains this local time of day (start inclusive, end exclusive).</summary>
    public bool Contains(TimeSpan localTimeOfDay) =>
        _start < _end ? localTimeOfDay >= _start && localTimeOfDay < _end : localTimeOfDay >= _start || localTimeOfDay < _end;

    /// <summary>The window is open now, or opens within <paramref name="lead"/> from this local time.</summary>
    public bool ContainsOrStartsWithin(TimeSpan localTimeOfDay, TimeSpan lead)
    {
        if (Contains(localTimeOfDay)) return true;
        var untilStart = _start - localTimeOfDay;
        if (untilStart < TimeSpan.Zero) untilStart += TimeSpan.FromDays(1);
        return untilStart <= lead;
    }

    public override string ToString() => $"{_start:hh\\:mm}-{_end:hh\\:mm}";
}
