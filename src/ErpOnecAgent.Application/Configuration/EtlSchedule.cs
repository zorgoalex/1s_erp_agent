namespace ErpOnecAgent.Application.Configuration;

/// <summary>
/// The clock the scheduled incremental run follows (ERP to-onec/0091): runs are pinned to wall-clock
/// time — every <c>intervalMinutes</c> counted from the Unix epoch, shifted by <c>offsetMinutes</c>
/// (60 and 1 give minute :01 UTC of every hour) — so a service restart does not move them and ERP can
/// keep its deploy window away from the run.
/// </summary>
public static class EtlSchedule
{
    /// <summary>Etl:ScheduleOffsetMinutes value that keeps the old "start + N × interval" schedule.</summary>
    public const int Unaligned = -1;

    /// <summary>The first slot strictly after <paramref name="now"/>.</summary>
    public static DateTimeOffset NextTick(DateTimeOffset now, int intervalMinutes, int offsetMinutes)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(intervalMinutes, 1);
        if (offsetMinutes < 0) return now.AddMinutes(intervalMinutes);
        var interval = TimeSpan.FromMinutes(intervalMinutes).Ticks;
        var offset = TimeSpan.FromMinutes(offsetMinutes % intervalMinutes).Ticks;
        var sinceEpoch = now.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks - offset;
        var slot = Math.DivRem(sinceEpoch, interval, out var remainder);
        if (remainder < 0) slot--;
        return new DateTimeOffset(DateTimeOffset.UnixEpoch.UtcTicks + offset + ((slot + 1) * interval), TimeSpan.Zero);
    }
}
