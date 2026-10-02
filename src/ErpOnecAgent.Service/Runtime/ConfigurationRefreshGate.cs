namespace ErpOnecAgent.Service.Runtime;

/// <summary>Asks for the remote configuration to be fetched now instead of at the next poll.</summary>
public interface IConfigurationRefresher
{
    /// <summary>
    /// Returns true when a configuration fetch that STARTED after this call has finished (whether or
    /// not it brought a new version), false when none finished within the wait.
    /// </summary>
    Task<bool> RefreshAsync(CancellationToken cancellationToken);
}

/// <summary>
/// Connects a command that names an entity the agent does not know yet (ERP to-onec/0092, 0093: the
/// command arrived 10 s before the configuration that defines the entity) to the configuration
/// worker: the worker's poll delay is cut short and the caller waits for a whole fetch pass.
/// </summary>
public sealed class ConfigurationRefreshGate : IConfigurationRefresher
{
    internal static TimeSpan RefreshWait = TimeSpan.FromSeconds(15);
    private readonly object _gate = new();
    private long _started;
    private long _completed;
    private TaskCompletionSource _requested = New();
    private TaskCompletionSource _passCompleted = New();

    public async Task<bool> RefreshAsync(CancellationToken cancellationToken)
    {
        long needed;
        lock (_gate)
        {
            // A pass already in flight may have asked ERP before the new version existed: only a
            // pass that starts from now on counts.
            needed = _started + 1;
            _requested.TrySetResult();
        }
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(RefreshWait);
        try
        {
            while (true)
            {
                Task completed;
                lock (_gate)
                {
                    if (_completed >= needed) return true;
                    completed = _passCompleted.Task;
                }
                await completed.WaitAsync(timeout.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested) { return false; }
    }

    /// <summary>The worker's delay between passes: ends early when a refresh was requested.</summary>
    internal async Task WaitForNextPassAsync(TimeSpan delay, CancellationToken cancellationToken)
    {
        Task requested;
        lock (_gate) requested = _requested.Task;
        try { await requested.WaitAsync(delay, cancellationToken).ConfigureAwait(false); }
        catch (TimeoutException) { }
    }

    internal long BeginPass()
    {
        lock (_gate)
        {
            // A request made during this pass must start another one.
            if (_requested.Task.IsCompleted) _requested = New();
            return ++_started;
        }
    }

    internal void EndPass(long pass)
    {
        TaskCompletionSource completed;
        lock (_gate)
        {
            _completed = Math.Max(_completed, pass);
            completed = _passCompleted;
            _passCompleted = New();
        }
        completed.TrySetResult();
    }

    private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
