// The broker connection's own health: who this process is, how often it has
// connected, whether something keeps knocking it off, and whether its login
// is refused.
//
// Two MQTT clients with one id push each other off the broker every couple of
// seconds, and each one, seen from inside, merely "reconnects". A connection
// that ends within ReplacedWithin of being accepted counts as *replaced*; more
// than ReplacedNoticeAfter of those within ReplacedWindow raises the
// `connection_replaced` error notice, and QuietClear without one clears it.
// All of it goes out on the heartbeat (instance_id, pid, connects, replaced),
// so homeCore can tell two copies of a plugin apart without a shell on the
// host.

namespace HomeCore.PluginSdk;

/// <summary>
/// This process already has a connection with this plugin id. A second client
/// with the same id would knock the first off the broker over and over.
/// </summary>
public sealed class DuplicatePluginException : InvalidOperationException
{
    public DuplicatePluginException(string pluginId)
        : base($"{pluginId} is already connected from this process; a second connection " +
               "with the same id would knock the first off the broker over and over. " +
               "Run one copy per id.")
    {
        PluginId = pluginId;
    }

    /// <summary>The id that is already connected.</summary>
    public string PluginId { get; }
}

/// <summary>Plugin ids with a live connection in this process.</summary>
internal static class LiveIds
{
    private static readonly HashSet<string> Ids = new(StringComparer.Ordinal);

    /// <summary>Claim <paramref name="pluginId"/>, or throw <see cref="DuplicatePluginException"/>.</summary>
    public static void Claim(string pluginId)
    {
        lock (Ids)
        {
            if (!Ids.Add(pluginId)) throw new DuplicatePluginException(pluginId);
        }
    }

    /// <summary>Give <paramref name="pluginId"/> back once its connection has ended.</summary>
    public static void Release(string pluginId)
    {
        lock (Ids) Ids.Remove(pluginId);
    }

    public static bool IsLive(string pluginId)
    {
        lock (Ids) return Ids.Contains(pluginId);
    }
}

/// <summary>
/// Counts connects and replaced connections, and raises and clears the
/// connection notices. Thread-safe; the clock is for tests.
/// </summary>
internal sealed class ConnectionHealth
{
    /// <summary>
    /// Chosen once per process start, not per reconnect: two different values
    /// for one plugin id means two processes are running it.
    /// </summary>
    public static readonly string InstanceId = Guid.NewGuid().ToString("N");

    public static readonly TimeSpan ReplacedWithin = TimeSpan.FromSeconds(5);
    public static readonly TimeSpan ReplacedWindow = TimeSpan.FromMinutes(5);
    public const int ReplacedNoticeAfter = 3;
    public static readonly TimeSpan QuietClear = TimeSpan.FromMinutes(5);

    public const string ReplacedCode = "connection_replaced";
    public const string LoginRefusedCode = "login_refused";

    private readonly PluginNotices _notices;
    private readonly Func<TimeSpan> _now;
    private readonly object _lock = new();
    private readonly Queue<TimeSpan> _recent = new();
    private TimeSpan? _connectedAt;
    private TimeSpan? _lastReplaced;
    private long _connects;
    private long _replaced;

    public ConnectionHealth(PluginNotices notices, Func<TimeSpan>? now = null)
    {
        _notices = notices;
        _now = now ?? (() => TimeSpan.FromMilliseconds(Environment.TickCount64));
    }

    public long Connects => Interlocked.Read(ref _connects);
    public long Replaced => Interlocked.Read(ref _replaced);

    /// <summary>A CONNACK accepted the connection.</summary>
    public void Connected()
    {
        lock (_lock)
        {
            Interlocked.Increment(ref _connects);
            _connectedAt = _now();
        }
        _notices.Clear(LoginRefusedCode);
        Tick();
    }

    /// <summary>The connection ended. Returns true when it counts as replaced.</summary>
    public bool Disconnected()
    {
        bool replaced;
        int recent;
        lock (_lock)
        {
            var now = _now();
            var at = _connectedAt;
            _connectedAt = null;
            replaced = at is { } t && now - t <= ReplacedWithin;
            if (replaced)
            {
                Interlocked.Increment(ref _replaced);
                _lastReplaced = now;
                _recent.Enqueue(now);
            }
            while (_recent.Count > 0 && now - _recent.Peek() > ReplacedWindow)
                _recent.Dequeue();
            recent = _recent.Count;
        }
        if (recent > ReplacedNoticeAfter)
        {
            _notices.Raise(PluginNotice.Error(
                ReplacedCode,
                "Another connection keeps taking this plugin's place on the broker " +
                $"({recent} times in the last 5 minutes), so commands can reach the " +
                "wrong copy and be lost.",
                "Look for a second copy of this plugin running with the same id " +
                "(homeCore's broker connections list shows both), and stop the extra one."));
        }
        else
        {
            Tick();
        }
        return replaced;
    }

    /// <summary>The broker refused the login. Raised until a connect succeeds.</summary>
    public void LoginRefused(string reason) =>
        _notices.Raise(PluginNotice.Error(
            LoginRefusedCode,
            $"homeCore's broker refused this plugin's login ({reason}). It keeps trying, more slowly.",
            "Check the plugin's password in homeCore's plugin config, and that its id " +
            "or address is not on the broker's deny list."));

    /// <summary>
    /// Clear the replaced notice after a quiet spell. Called on every
    /// heartbeat and connection change.
    /// </summary>
    public void Tick()
    {
        bool quiet;
        lock (_lock)
            quiet = _lastReplaced is not { } last || _now() - last >= QuietClear;
        if (quiet && _notices.Has(ReplacedCode))
            _notices.Clear(ReplacedCode);
    }
}
