using ErpOnecAgent.Service.Runtime;
using Xunit;

namespace ErpOnecAgent.IntegrationTests;

/// <summary>
/// A command that names an unknown entity makes the configuration worker fetch now (ERP to-onec/0092, 0093)
/// and waits for a fetch that started after its request.
/// </summary>
public sealed class ConfigurationRefreshGateTests
{
    private static readonly TimeSpan Long = TimeSpan.FromMinutes(5);

    [Fact]
    public async Task A_request_ends_the_poll_delay_and_is_answered_by_the_pass_that_follows()
    {
        var gate = new ConfigurationRefreshGate();
        gate.EndPass(gate.BeginPass());
        var delay = gate.WaitForNextPassAsync(Long, CancellationToken.None);
        Assert.False(delay.IsCompleted);

        var refresh = gate.RefreshAsync(CancellationToken.None);
        await delay.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.False(refresh.IsCompleted);

        gate.EndPass(gate.BeginPass());
        Assert.True(await refresh.WaitAsync(TimeSpan.FromSeconds(10)));
        // The request is consumed: the next delay is a full one again.
        Assert.False(gate.WaitForNextPassAsync(Long, CancellationToken.None).IsCompleted);
    }

    [Fact]
    public async Task A_pass_already_in_flight_does_not_answer_the_request()
    {
        var gate = new ConfigurationRefreshGate();
        var inFlight = gate.BeginPass();

        var refresh = gate.RefreshAsync(CancellationToken.None);
        gate.EndPass(inFlight);
        await Task.Delay(100);
        Assert.False(refresh.IsCompleted);
        // The request made during the pass ends the delay after it at once.
        await gate.WaitForNextPassAsync(Long, CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));

        gate.EndPass(gate.BeginPass());
        Assert.True(await refresh.WaitAsync(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task Without_a_pass_the_request_gives_up_after_the_wait()
    {
        var saved = ConfigurationRefreshGate.RefreshWait;
        ConfigurationRefreshGate.RefreshWait = TimeSpan.FromMilliseconds(200);
        try
        {
            Assert.False(await new ConfigurationRefreshGate().RefreshAsync(CancellationToken.None));
        }
        finally { ConfigurationRefreshGate.RefreshWait = saved; }
    }

    [Fact]
    public async Task A_cancelled_request_is_cancelled_not_reported_as_a_timeout()
    {
        using var cancellation = new CancellationTokenSource();
        var refresh = new ConfigurationRefreshGate().RefreshAsync(cancellation.Token);

        await cancellation.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => refresh);
    }

    [Fact]
    public async Task Without_a_request_the_delay_lasts_its_time()
    {
        var gate = new ConfigurationRefreshGate();

        await gate.WaitForNextPassAsync(TimeSpan.FromMilliseconds(50), CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
    }
}
