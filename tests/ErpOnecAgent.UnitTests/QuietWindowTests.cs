using ErpOnecAgent.Application.Configuration;
using Xunit;

namespace ErpOnecAgent.UnitTests;

/// <summary>OneC:QuietWindowLocal — a daily interval of local time in which the agent sends nothing to 1C.</summary>
public sealed class QuietWindowTests
{
    [Theory]
    [InlineData("04:44", false)]
    [InlineData("04:45", true)]
    [InlineData("05:00", true)]
    [InlineData("05:14", true)]
    [InlineData("05:15", false)]
    [InlineData("17:00", false)]
    public void A_window_contains_its_start_and_not_its_end(string time, bool expected)
    {
        Assert.True(QuietWindow.TryParse("04:45-05:15", out var window));

        Assert.Equal(expected, window!.Contains(TimeSpan.Parse(time, System.Globalization.CultureInfo.InvariantCulture)));
    }

    [Theory]
    [InlineData("23:49", false)]
    [InlineData("23:50", true)]
    [InlineData("00:00", true)]
    [InlineData("00:09", true)]
    [InlineData("00:10", false)]
    public void A_window_may_cross_midnight(string time, bool expected)
    {
        Assert.True(QuietWindow.TryParse("23:50-00:10", out var window));

        Assert.Equal(expected, window!.Contains(TimeSpan.Parse(time, System.Globalization.CultureInfo.InvariantCulture)));
    }

    [Theory]
    [InlineData("04:34", false)]  // 11 minutes before
    [InlineData("04:35", true)]   // exactly the lead
    [InlineData("04:44", true)]
    [InlineData("05:00", true)]   // inside
    [InlineData("05:15", false)]  // just after: the next start is a day away
    public void A_run_is_held_when_the_window_opens_within_the_lead(string time, bool expected)
    {
        Assert.True(QuietWindow.TryParse("04:45-05:15", out var window));

        Assert.Equal(expected, window!.ContainsOrStartsWithin(TimeSpan.Parse(time, System.Globalization.CultureInfo.InvariantCulture), TimeSpan.FromMinutes(10)));
    }

    [Fact]
    public void The_lead_is_counted_across_midnight()
    {
        Assert.True(QuietWindow.TryParse("00:05-00:20", out var window));

        Assert.True(window!.ContainsOrStartsWithin(new TimeSpan(23, 58, 0), TimeSpan.FromMinutes(10)));
        Assert.False(window.ContainsOrStartsWithin(new TimeSpan(23, 50, 0), TimeSpan.FromMinutes(10)));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void No_text_means_no_window(string? text)
    {
        Assert.True(QuietWindow.TryParse(text, out var window));
        Assert.Null(window);
    }

    [Theory]
    [InlineData("04:45")]
    [InlineData("4:45-5:15")]
    [InlineData("04:45-04:45")]
    [InlineData("04:45-25:00")]
    [InlineData("04:45-05:15-06:00")]
    [InlineData("night")]
    public void A_malformed_window_is_refused(string text)
    {
        Assert.False(QuietWindow.TryParse(text, out var window));
        Assert.Null(window);
    }
}
