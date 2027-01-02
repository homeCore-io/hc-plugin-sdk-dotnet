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
// the next connection. The rules are the Rust SDK's (core/sdk/rust/src/outbox.rs):
//
// - Order is kept. Every publish gets a number as it is made, held ones are
//   sent lowest first, and while any are held a new publish joins the line
//   behind them instead of going out ahead.
// - What a device said in the last 30 seconds is sent as it was said, step by
//   step, and what is older as what it comes to: see Settling.cs. The age
//   counts from when the plugin said it.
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
            Kind = Settling.KindOf(topic, retain);
        }

        /// <summary>The order it was made in.</summary>
        public long Seq { get; set; }
        public string Topic { get; }
        public byte[] Payload { get; private set; }
        public bool Retain { get; }
        public Settling.Kind Kind { get; }

        /// <summary>When it was made (<see cref="Environment.TickCount64"/>).</summary>
        public long Made { get; set; } = Environment.TickCount64;

        /// <summary>On its way to the broker now: it is left alone.</summary>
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
    private long _settledAt;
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
        int dropped;
        int count;
        lock (_lock)
        {
            var at = _waiting.FindLastIndex(h => h.Seq < held.Seq);
            _waiting.Insert(at + 1, held);
            dropped = _waiting.Count > MaxHeld ? Settle() : 0;
            count = _waiting.Count;
            first = !_said;
            _said = true;
        }
        if (dropped > 0)
            _logger.LogError(
                "Plugin {PluginId} dropped the {Dropped} oldest messages it was holding for its next connection, events and command results first: more than {Limit} have piled up while it is not connected. homeCore does not get them",
                _pluginId, dropped, MaxHeld);
        if (first)
            _logger.LogWarning(
                "Plugin {PluginId} could not send its message on {Topic}: it has no connection to homeCore's broker. This message and those that follow are held and sent, oldest first, once it has connected again",
                _pluginId, held.Topic);
        else
            _logger.LogDebug(
                "Plugin {PluginId} holds its message on {Topic} for its next connection ({Count} held)",
                _pluginId, held.Topic, count);
    }

    /// <summary>
    /// Make what is held what is to be sent (<see cref="Settling.Settle"/>),
    /// and no more than <see cref="MaxHeld"/>: steps are made one before their
    /// time first, and then what is for the moment is dropped, and the oldest.
    /// How many were dropped. With the lock held.
    /// </summary>
    private int Settle()
    {
        var now = Environment.TickCount64;
        _settledAt = now;
        // One on its way to the broker is the oldest, and stays as it is.
        var going = _waiting.Where(h => h.Sending).ToList();
        var held = _waiting.Where(h => !h.Sending).ToList();
        var kept = Settling.Settle(held, now, 0, out var late);
        for (var past = 0; kept.Count > MaxHeld && past < held.Count;)
        {
            // Some more than needed, or the next message needs it again.
            past = Math.Max(past * 2, kept.Count - MaxHeld * 7 / 8);
            kept = Settling.Settle(held, now, past, out late);
        }
        if (late > 0)
            _logger.LogDebug(
                "Plugin {PluginId} does not send {Late} command results, events or answers it was holding: they were for the moment, and are over {Seconds} s old",
                _pluginId, late, Settling.Moment.TotalSeconds);

        var over = kept.Count - MaxHeld;
        var dropped = Math.Max(over, 0);
        if (over > 0)
        {
            kept.RemoveAll(i => i.Held.Kind == Settling.Kind.ForTheMoment && over-- > 0);
            if (over > 0) kept.RemoveRange(0, over);
        }
        _waiting.Clear();
        _waiting.AddRange(going);
        foreach (var item in kept)
        {
            item.Held.Say(item.Payload);
            item.Held.Sent = item.Sent;
            item.Held.Made = item.Made;
            item.Held.Seq = item.Seq;
            _waiting.Add(item.Held);
        }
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
                var now = Environment.TickCount64;
                if (sent == 0
                    || (now - _waiting[0].Made > Settling.Moment.TotalMilliseconds && now - _settledAt > 1000))
                {
                    Settle();
                    if (_waiting.Count == 0) continue;
                }
                next = _waiting[0];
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
