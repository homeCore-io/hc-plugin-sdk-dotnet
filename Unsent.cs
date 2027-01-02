// Messages a failed connection took with it, sent again on the next one.
//
// MQTTnet's client keeps nothing across connections: a publish made while it
// is not connected throws, and one sent and not yet acknowledged when the
// connection fails throws too. Neither is sent again when the plugin has
// reconnected, and a plugin's session is a new one each time, so the broker
// has nothing to resume either. All of it was lost: a device's state, a
// command's result, an alert. Through a plugin runtime on another machine,
// every network hiccup cost some.
//
// Unsent holds those publishes and sends them once the broker has accepted
// the next connection. The rules are the Rust SDK's (core/sdk/rust/src/unsent.rs
// and outbox.rs):
//
// - Order is kept. Every publish gets a number as it is made, held ones are
//   sent lowest first, and while any are held a new publish joins the line
//   behind them instead of going out ahead.
// - A retained topic keeps its latest message only: the older ones would be
//   replaced the moment they arrived.
// - Partial states of a device add up to one with the newest value of each
//   attribute, and a whole state takes the place of the partials before it. So
//   does the plugin's learned state, and a device is registered once.
// - What is for the moment (a command's result, an event, an answer) is not
//   sent once it is 30 s old: a button press from ten minutes ago would run
//   its rule now.
// - Nothing is retried for ever. A publish that was on the wire MaxSends
//   times when sending it failed is dropped as the likely cause, and no more
//   than MaxHeld are held. Each of these is logged.
//
// Subscriptions are not held: the plugin subscribes again on every connect.

using Microsoft.Extensions.Logging;

namespace HomeCore.PluginSdk;

internal sealed class Unsent
{
    /// <summary>
    /// How many times a publish may fail while on the wire before it is given
    /// up: a message the broker hangs up on would otherwise cost every
    /// connection from then on.
    /// </summary>
    public const int MaxSends = 3;

    /// <summary>
    /// The most publishes held between connections. More only pile up when
    /// the plugin stays disconnected for a long time.
    /// </summary>
    public const int MaxHeld = 1024;

    /// <summary>One publish, as it was made.</summary>
    internal sealed class Held
    {
        public Held(long seq, string topic, byte[] payload, bool retain)
        {
            Seq = seq;
            Topic = topic;
            Payload = payload;
            Retain = retain;
            Kind = HeldRules.Of(topic, retain);
        }

        /// <summary>The order it was made in.</summary>
        public long Seq { get; }
        public string Topic { get; }
        public byte[] Payload { get; private set; }
        public bool Retain { get; }
        public HeldRules.Kind Kind { get; }

        /// <summary>When it was made (<see cref="Environment.TickCount64"/>).</summary>
        public long Made { get; init; } = Environment.TickCount64;

        /// <summary>
        /// On its way to the broker now: what it says is not changed, nor
        /// added to another.
        /// </summary>
        public bool Sending { get; set; }

        public void Say(byte[] payload) => Payload = payload;

        /// <summary>How often sending it failed while it was on the wire.</summary>
        public int Sent { get; set; }
    }

    private readonly string _pluginId;
    private readonly ILogger _logger;
    private readonly object _lock = new();
    // To send, lowest Seq first.
    private readonly List<Held> _waiting = new();
    private long _seq;
    // A flush is running, and whether it was asked for again meanwhile.
    private bool _flushing;
    private bool _again;
    // Whether this outage has been said in the log yet.
    private bool _said;

    public Unsent(string pluginId, ILogger logger)
    {
        _pluginId = pluginId;
        _logger = logger;
    }

    /// <summary>The next publish's place in line.</summary>
    public long NextSeq() => Interlocked.Increment(ref _seq);

    /// <summary>How many are held.</summary>
    public int Count
    {
        get { lock (_lock) return _waiting.Count; }
    }

    /// <summary>The held publishes, oldest first, for tests.</summary>
    internal IReadOnlyList<Held> Snapshot()
    {
        lock (_lock) return _waiting.ToList();
    }

    /// <summary>
    /// Hold <paramref name="held"/> if anything older is still held, so it is
    /// not sent ahead of it. False when nothing is: the caller sends it now.
    /// </summary>
    public bool AddIfHolding(Held held)
    {
        lock (_lock)
        {
            if (_waiting.Count == 0 && !_flushing) return false;
        }
        Add(held);
        return true;
    }

    /// <summary>Hold <paramref name="held"/> for the next connection.</summary>
    public void Add(Held held)
    {
        bool first;
        var replaced = false;
        int dropped;
        int count;
        lock (_lock)
        {
            if (held.Kind != HeldRules.Kind.Kept)
            {
                replaced = !SettleIn(held);
            }
            else
            {
                if (held.Topic.StartsWith("homecore/devices/", StringComparison.Ordinal)
                    && held.Topic.EndsWith("/state", StringComparison.Ordinal))
                    // The whole state: what the partials before it said is in it.
                    _waiting.RemoveAll(h => h.Seq < held.Seq && !h.Sending && h.Topic == held.Topic + "/partial");
                // The latest message of a retained topic; the earlier ones go.
                if (_waiting.Any(h => h.Retain && h.Topic == held.Topic && h.Seq > held.Seq))
                    replaced = true;
                else
                    _waiting.RemoveAll(h => h.Retain && h.Topic == held.Topic);
            }
            if (!replaced)
            {
                var at = _waiting.FindIndex(h => h.Seq > held.Seq);
                _waiting.Insert(at < 0 ? _waiting.Count : at, held);
            }
            dropped = Trim();
            count = _waiting.Count;
            first = !_said;
            _said = true;
        }
        if (dropped > 0)
            _logger.LogError(
                "Plugin {PluginId} dropped the {Dropped} oldest messages it was holding for its next connection: more than {Limit} have piled up while it is not connected. Reports that are not kept by the broker went first; homeCore does not get them",
                _pluginId, dropped, MaxHeld);
        if (replaced)
            _logger.LogDebug(
                "Plugin {PluginId} is not holding its message on {Topic}: a newer one for the same kept topic is already held, and replaces it",
                _pluginId, held.Topic);
        else if (first)
            _logger.LogWarning(
                "Plugin {PluginId} could not send its message on {Topic}: it has no connection to homeCore's broker. This message and those that follow are held and sent, oldest first, once it has connected again",
                _pluginId, held.Topic);
        else
            _logger.LogDebug(
                "Plugin {PluginId} holds its message on {Topic} for its next connection ({Count} held)",
                _pluginId, held.Topic, count);
    }

    /// <summary>
    /// Add a partial state to the one it follows, or that follows it, and keep
    /// one registration of each device. False when it is in another now, and
    /// need not be held itself. With the lock held.
    /// </summary>
    private bool SettleIn(Held held)
    {
        if (held.Kind == HeldRules.Kind.Adds)
        {
            if (held.Topic.EndsWith(HeldRules.Partial, StringComparison.Ordinal))
            {
                var state = held.Topic[..^"/partial".Length];
                // It comes late: a whole state made after it says it all.
                if (_waiting.Any(h => h.Retain && h.Topic == state && h.Seq > held.Seq)) return false;
            }
            var other = _waiting.FindLast(h => h.Topic == held.Topic && !h.Sending);
            if (other is null) return true;
            var (before, after) = other.Seq < held.Seq ? (other, held) : (held, other);
            var whole = HeldRules.AddUp(before.Payload, after.Payload);
            if (whole is null || !PluginClient.Fits(held.Topic, whole.Length)) return true;
            after.Say(whole);
            after.Sent = Math.Max(before.Sent, after.Sent);
            if (after == other) return false;
            _waiting.Remove(other);
            return true;
        }
        if (held.Kind is not (HeldRules.Kind.Register or HeldRules.Kind.Unregister)
            || HeldRules.DeviceOf(held.Payload) is not { } device) return true;
        var registered = _waiting.FindLast(h =>
            h.Kind == HeldRules.Kind.Register && !h.Sending && h.Seq < held.Seq
            && HeldRules.DeviceOf(h.Payload) == device);
        if (registered is null) return true;
        if (held.Kind == HeldRules.Kind.Unregister)
        {
            _waiting.Remove(registered);
            return true;
        }
        // In the place of the first: before what the device says.
        registered.Say(held.Payload);
        return false;
    }

    /// <summary>
    /// Bring the line down to <see cref="MaxHeld"/>: the oldest that the
    /// broker does not keep first, then the oldest. How many went.
    /// </summary>
    private int Trim()
    {
        var over = _waiting.Count - MaxHeld;
        if (over <= 0) return 0;
        var dropped = over;
        for (var i = 0; i < _waiting.Count && over > 0;)
        {
            if (_waiting[i].Retain) { i++; continue; }
            _waiting.RemoveAt(i);
            over--;
        }
        if (over > 0) _waiting.RemoveRange(0, over);
        return dropped;
    }

    /// <summary>
    /// Send what is held, oldest first, with <paramref name="send"/>, while
    /// <paramref name="connected"/> says there is a connection. One flush runs
    /// at a time; a call during one makes it look again before it ends. Never
    /// throws: what cannot be sent stays held for the next call, or is dropped
    /// and logged after <see cref="MaxSends"/> failures.
    /// </summary>
    public async Task FlushAsync(Func<Held, Task> send, Func<bool> connected)
    {
        int count;
        lock (_lock)
        {
            if (_flushing)
            {
                _again = true;
                return;
            }
            if (_waiting.Count == 0) return;
            _flushing = true;
            _again = false;
            count = _waiting.Count;
        }
        _logger.LogInformation(
            "Plugin {PluginId} is connected again and sends the {Count} messages it could not send before, oldest first, before anything newer",
            _pluginId, count);

        var sent = 0;
        var late = 0;
        while (true)
        {
            Held next;
            var up = connected();
            lock (_lock)
            {
                if (_waiting.Count == 0)
                {
                    _flushing = false;
                    _said = false;
                    break;
                }
                if (!up)
                {
                    if (_again)
                    {
                        // Asked for again while this ran: a new connection
                        // may be up by now.
                        _again = false;
                        continue;
                    }
                    _flushing = false;
                    count = _waiting.Count;
                    goto lost;
                }
                next = _waiting[0];
                if (next.Kind == HeldRules.Kind.Moment
                    && Environment.TickCount64 - next.Made > HeldRules.Moment.TotalMilliseconds)
                {
                    _waiting.RemoveAt(0);
                    late++;
                    continue;
                }
                next.Sending = true;
            }
            try
            {
                await send(next);
            }
            catch (Exception ex)
            {
                bool drop;
                lock (_lock)
                {
                    next.Sending = false;
                    next.Sent++;
                    drop = next.Sent >= MaxSends;
                    if (drop) _waiting.Remove(next);
                }
                if (drop)
                    _logger.LogError(
                        "Plugin {PluginId} dropped its message on {Topic} ({Size} bytes): sending it failed {Tries} times, the last with: {Error}. It is taken as what the broker hangs up on and is not sent again; check the broker's log and its permissions for this plugin",
                        _pluginId, next.Topic, next.Payload.Length, next.Sent, ex.Message);
                else
                    _logger.LogWarning(
                        "Plugin {PluginId} could not send the message on {Topic} it was holding ({Error}). It stays held and is sent again, on the next connection if this one is gone",
                        _pluginId, next.Topic, ex.Message);
                continue;
            }
            lock (_lock) _waiting.Remove(next);
            sent++;
        }
        if (late > 0)
            _logger.LogDebug(
                "Plugin {PluginId} did not send {Late} command results, events or answers it was holding: they were for the moment, and were over {Seconds} s old",
                _pluginId, late, HeldRules.Moment.TotalSeconds);
        _logger.LogInformation(
            "Plugin {PluginId} has sent the {Sent} messages it was holding; newer ones go out as they are made again",
            _pluginId, sent);
        return;

    lost:
        _logger.LogWarning(
            "Plugin {PluginId} stopped sending the messages it was holding, because its connection is gone or it is stopping: {Sent} sent, {Count} still held for the next connection",
            _pluginId, sent, count);
    }
}
