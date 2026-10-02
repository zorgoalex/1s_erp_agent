namespace ErpOnecAgent.Service.Runtime;

/// <summary>
/// Tells the extraction worker that an interrupted SCHEDULED run was closed (a reboot or service stop
/// during extraction, or a batch send ERP confirmed it did not store) and its work should be redone
/// now instead of at the next clock slot. In-memory: the interruption is found and closed by this
/// same process, at startup or while running.
/// </summary>
public sealed class EtlScheduleSignal
{
    private int _redoRequested;

    public void RequestRedo() => Interlocked.Exchange(ref _redoRequested, 1);

    public bool IsRedoRequested => Volatile.Read(ref _redoRequested) == 1;

    public bool TryConsumeRedo() => Interlocked.Exchange(ref _redoRequested, 0) == 1;
}
