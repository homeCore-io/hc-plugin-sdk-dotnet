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

using MQTTnet.Adapter;
using MQTTnet.Client;

namespace HomeCore.PluginSdk;

/// <summary>
/// This process already has a connection with this plugin id to this broker.
/// A second client with the same id would knock the first off the broker over
/// and over.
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

    public DuplicatePluginException(string pluginId, string host, int port)
        : base($"{pluginId} is already connected to the broker at {host}:{port} from this " +
               "process; a second connection with the same id would knock the first off " +
               "the broker over and over. Run one copy per id.")
    {
        PluginId = pluginId;
        Broker = $"{host}:{port}";
    }

    /// <summary>The id that is already connected.</summary>
    public string PluginId { get; }

    /// <summary>The broker it is connected to, as <c>host:port</c>, when known.</summary>
    public string? Broker { get; }
}

/// <summary>
/// Live connections in this process, keyed <c>id@host:port</c>. Keyed by
/// broker as well as id, as the Rust SDK does: two clients with one id only
/// fight when they share a broker, and tests that each run a broker of their
/// own can reuse an id in parallel.
/// </summary>
internal static class LiveIds
{
    private static readonly HashSet<string> Ids = new(StringComparer.Ordinal);

    /// <summary>The key a connection is claimed under.</summary>
    public static string Key(string pluginId, string host, int port) => $"{pluginId}@{host}:{port}";

    /// <summary>
    /// Claim <paramref name="pluginId"/> on <paramref name="host"/>:<paramref name="port"/>,
    /// or throw <see cref="DuplicatePluginException"/>. Returns the key to release.
    /// </summary>
    public static string Claim(string pluginId, string host, int port)
    {
        var key = Key(pluginId, host, port);
        lock (Ids)
        {
            if (!Ids.Add(key)) throw new DuplicatePluginException(pluginId, host, port);
        }
        return key;
    }

    /// <summary>Give a claim back once its connection has ended.</summary>
    public static void Release(string key)
    {
        lock (Ids) Ids.Remove(key);
    }

    public static bool IsLive(string pluginId, string host, int port)
    {
        lock (Ids) return Ids.Contains(Key(pluginId, host, port));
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

    /// <summary>
    /// The first wait after a refused login. It doubles with each refusal in a
    /// row up to <see cref="RefusedBackoffMax"/>, and starts again here once a
    /// login is accepted, as the Rust SDK does.
    /// </summary>
    public static readonly TimeSpan RefusedBackoffStart = TimeSpan.FromSeconds(2);
    public static readonly TimeSpan RefusedBackoffMax = TimeSpan.FromSeconds(60);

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
    // The connection_replaced notice is up: raised once while the condition
    // holds, not again on every replaced connection.
    private bool _noticeRaised;
    // Logins refused in a row; drives the slower retry.
    private int _refusedStreak;

    public ConnectionHealth(PluginNotices notices, Func<TimeSpan>? now = null)
    {
        _notices = notices;
        _now = now ?? (() => TimeSpan.FromMilliseconds(Environment.TickCount64));
    }

    public long Connects => Interlocked.Read(ref _connects);
    public long Replaced => Interlocked.Read(ref _replaced);

    /// <summary>
    /// Whether <paramref name="ex"/> is the broker refusing this plugin's
    /// login. MQTTnet also throws <see cref="MqttConnectingFailedException"/>
    /// when the CONNECT/CONNACK exchange itself fails (no result, or
    /// <c>UnspecifiedError</c>); that is an ordinary failed attempt.
    /// </summary>
    public static bool IsLoginRefused(MqttConnectingFailedException ex) =>
        ex.Result is { } result && IsLoginRefused(result.ResultCode);

    /// <summary>The CONNACK codes that mean the login itself was refused.</summary>
    public static bool IsLoginRefused(MqttClientConnectResultCode code) =>
        code is MqttClientConnectResultCode.BadUserNameOrPassword
            or MqttClientConnectResultCode.NotAuthorized
            or MqttClientConnectResultCode.ClientIdentifierNotValid;

    /// <summary>
    /// The wait after the <paramref name="streak"/>-th refused login in a row:
    /// 2, 4, 8, 16, 32, then 60 seconds.
    /// </summary>
    public static TimeSpan RefusedBackoff(int streak)
    {
        var doublings = Math.Clamp(streak, 1, 7) - 1;
        var wait = TimeSpan.FromTicks(RefusedBackoffStart.Ticks << doublings);
        return wait < RefusedBackoffMax ? wait : RefusedBackoffMax;
    }

    /// <summary>A CONNACK accepted the connection.</summary>
    public void Connected()
    {
        lock (_lock)
        {
            Interlocked.Increment(ref _connects);
            _connectedAt = _now();
            _refusedStreak = 0;
        }
        _notices.Clear(LoginRefusedCode);
        Tick();
    }

    /// <summary>The connection ended. Returns true when it counts as replaced.</summary>
    public bool Disconnected()
    {
        bool replaced;
        bool raise = false;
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
            if (!_noticeRaised && recent > ReplacedNoticeAfter)
            {
                _noticeRaised = true;
                raise = true;
            }
        }
        if (raise)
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

    /// <summary>
    /// The broker refused the login. Raises <c>login_refused</c> (cleared by
    /// the next accepted connect) and returns how long to wait before the next
    /// try: see <see cref="RefusedBackoff"/>.
    /// </summary>
    public TimeSpan LoginRefused(string reason)
    {
        int streak;
        lock (_lock)
        {
            if (_refusedStreak < int.MaxValue) _refusedStreak++;
            streak = _refusedStreak;
        }
        _notices.Raise(PluginNotice.Error(
            LoginRefusedCode,
            $"homeCore's broker refused this plugin's login ({reason}). It keeps trying, more slowly.",
            "Check the plugin's password in homeCore's plugin config, and that its id " +
            "or address is not on the broker's deny list."));
        return RefusedBackoff(streak);
    }

    /// <summary>
    /// Clear the replaced notice after a quiet spell. Called on every
    /// heartbeat and connection change.
    /// </summary>
    public void Tick()
    {
        bool clear;
        lock (_lock)
        {
            var quiet = _lastReplaced is not { } last || _now() - last >= QuietClear;
            clear = quiet && _noticeRaised;
            if (clear) _noticeRaised = false;
        }
        if (clear)
            _notices.Clear(ReplacedCode);
    }
}
