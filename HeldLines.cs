namespace HomeCore.PluginSdk;

/// <summary>
/// The newest log lines made while there is no connection, for homeCore's live
/// log: <see cref="MaxLines"/> of the last 30 seconds. They are kept apart, take
/// no place from anything, and go last. Nothing is logged from here: that line
/// would be forwarded too.
/// </summary>
internal sealed class HeldLines
{
    public const int MaxLines = 200;

    private readonly Queue<(long Made, byte[] Line)> _lines = new();

    public void Add(byte[] line, long now)
    {
        lock (_lines)
        {
            _lines.Enqueue((now, line));
            if (_lines.Count > MaxLines) _lines.Dequeue();
        }
    }

    /// <summary>What still counts, oldest first. Nothing is held afterward.</summary>
    public List<byte[]> Take(long now)
    {
        lock (_lines)
        {
            var lines = _lines.Where(l => now - l.Made <= Settling.Moment.TotalMilliseconds)
                .Select(l => l.Line).ToList();
            _lines.Clear();
            return lines;
        }
    }
}
