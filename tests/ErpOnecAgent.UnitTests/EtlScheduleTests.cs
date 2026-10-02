using System.Globalization;
using ErpOnecAgent.Application.Configuration;
using Xunit;

namespace ErpOnecAgent.UnitTests;

/// <summary>Scheduled runs are pinned to the clock, not to the service start (ERP to-onec/0091).</summary>
public sealed class EtlScheduleTests
{
    [Theory]
    // The case from stage: started 07:34, the first run was 08:34; pinned it is 08:01.
    [InlineData("2026-10-02T07:34:12Z", 60, 1, "2026-10-02T08:01:00Z")]
    [InlineData("2026-10-02T08:00:59Z", 60, 1, "2026-10-02T08:01:00Z")]
    // A slot is strictly after "now": the run that fires at :01 schedules the next hour.
    [InlineData("2026-10-02T08:01:00Z", 60, 1, "2026-10-02T09:01:00Z")]
    [InlineData("2026-10-02T08:01:00.5Z", 60, 1, "2026-10-02T09:01:00Z")]
    [InlineData("2026-10-02T23:30:00Z", 60, 1, "2026-10-03T00:01:00Z")]
    [InlineData("2026-10-02T08:07:00Z", 15, 1, "2026-10-02T08:16:00Z")]
    [InlineData("2026-10-02T08:07:00Z", 60, 0, "2026-10-02T09:00:00Z")]
    // An offset beyond the interval wraps: 61 minutes of 60 is :01.
    [InlineData("2026-10-02T08:07:00Z", 60, 61, "2026-10-02T09:01:00Z")]
    [InlineData("2026-10-02T08:07:00Z", 1440, 90, "2026-10-03T01:30:00Z")]
    public void The_next_run_is_the_next_clock_slot(string now, int interval, int offset, string expected)
    {
        Assert.Equal(Parse(expected), EtlSchedule.NextTick(Parse(now), interval, offset));
    }

    [Fact]
    public void A_local_offset_in_now_does_not_move_the_slot()
    {
        var local = new DateTimeOffset(2026, 10, 2, 12, 34, 0, TimeSpan.FromHours(5));

        Assert.Equal(Parse("2026-10-02T08:01:00Z"), EtlSchedule.NextTick(local, 60, 1));
    }

    [Fact]
    public void Unaligned_keeps_the_old_schedule_from_now()
    {
        var now = Parse("2026-10-02T07:34:12Z");

        Assert.Equal(now.AddMinutes(60), EtlSchedule.NextTick(now, 60, EtlSchedule.Unaligned));
    }

    [Fact]
    public void A_zero_interval_is_refused()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => EtlSchedule.NextTick(DateTimeOffset.UtcNow, 0, 1));
    }

    private static DateTimeOffset Parse(string value) => DateTimeOffset.Parse(value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);
}
