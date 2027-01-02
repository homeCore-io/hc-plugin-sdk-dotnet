using System.ComponentModel;
using System.Globalization;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading.Channels;

namespace HomeCore.PluginSdk;

/// <summary>Thrown when emitting after a terminal stage has already been sent.</summary>
public sealed class StreamTerminatedException : InvalidOperationException
{
    public StreamTerminatedException(string message) : base(message) { }
}

/// <summary>
/// Handle passed to a streaming action handler. One per invocation.
/// </summary>
/// <remarks>
/// <para>
/// An immediate action returns an object and is done. A streaming action
/// publishes events while it works, which is what lets hc-web show a live
/// progress bar, devices appearing one by one, and a prompt like "press the
/// button on the device now".
/// </para>
/// <para>
/// Events go to <c>homecore/plugins/{pluginId}/commands/{requestId}/events</c>.
/// Six stages: <c>progress</c>, <c>item</c>, <c>warning</c> (non-terminal),
/// <c>awaiting_user</c>, <c>complete</c> and <c>error</c> (terminal). Plus
/// <c>canceled</c>, which you emit yourself after noticing
/// <see cref="IsCanceled"/> — only your code knows what needs rolling back
/// first.
/// </para>
/// <para>
/// <b>Terminal stages are latched.</b> The first wins; a second throws. If your
/// handler returns or throws without emitting one, the SDK synthesises an
/// <c>error</c>, so the UI is never left waiting on a stream that quietly
/// stopped.
/// </para>
/// </remarks>
public sealed class StreamContext
{
    private readonly PluginClient _plugin;
    private readonly Channel<JsonObject> _responses =
        Channel.CreateUnbounded<JsonObject>();
    // Whether the stream has ended. _sendLock is held from looking at it until the event is
    // on its way: a handler may report from several tasks, and a progress that
    // had passed the look and was sent after the end stayed behind as the
    // stream's retained frame, with nothing to clear it.
    private bool _terminal;
    private readonly object _sendLock = new();
    private volatile bool _canceled;
    private DateTime? _lastTs;
    private readonly object _tsLock = new();

    internal StreamContext(
        PluginClient plugin, string requestId, string actionId, Caller? caller = null)
    {
        _plugin = plugin;
        RequestId = requestId;
        ActionId = actionId;
        Caller = caller;
        Topic = $"homecore/plugins/{plugin.PluginId}/commands/{requestId}/events";
    }

    public string RequestId { get; }
    public string ActionId { get; }
    public string Topic { get; }

    /// <summary>
    /// Who started this action, as homeCore verified them. Null when the
    /// homeCore that sent it is too old to say.
    /// </summary>
    public Caller? Caller { get; }

    // ── non-terminal stages ──────────────────────────────────────────────

    /// <summary>Report progress. Every field is optional; send whichever you have.</summary>
    /// <param name="percent">How far along, 0 to 100.</param>
    /// <param name="label">A short phase name.</param>
    /// <param name="message">A line for the operator.</param>
    /// <param name="data">
    /// Anything a plugin's own screen reads from the stream (a chat's text as
    /// it is written, say). Sent as <c>data</c>; the generic UI ignores it.
    /// </param>
    public Task ProgressAsync(
        int? percent = null, string? label = null, string? message = null, JsonObject? data = null) =>
        Progress(percent, label, message, data);

    // 0.4.4's signature, kept so a plugin built against 0.4.4 still runs with
    // this DLL. A call that passes every argument but data compiles to it.
    [EditorBrowsable(EditorBrowsableState.Never)]
    public Task ProgressAsync(int? percent, string? label, string? message) =>
        Progress(percent, label, message, null);

    private Task Progress(int? percent, string? label, string? message, JsonObject? data)
    {
        var ev = new JsonObject { ["stage"] = "progress" };
        if (percent is not null) ev["percent"] = percent;
        if (label is not null) ev["label"] = label;
        if (message is not null) ev["message"] = message;
        if (data is not null) ev["data"] = data.DeepClone();
        return EmitAsync(ev, terminal: false);
    }

    /// <summary>
    /// One thing was found. Include the manifest's <c>ItemKey</c> field so the
    /// UI can tell rows apart.
    /// </summary>
    public Task ItemAddAsync(JsonObject data) =>
        EmitAsync(new JsonObject { ["stage"] = "item", ["op"] = "add", ["data"] = data }, false);

    /// <summary>
    /// Something already reported has changed — same <c>ItemKey</c>, so the UI
    /// updates that row instead of appending another.
    /// </summary>
    public Task ItemUpdateAsync(JsonObject data) =>
        EmitAsync(new JsonObject { ["stage"] = "item", ["op"] = "update", ["data"] = data }, false);

    public Task ItemRemoveAsync(JsonObject data) =>
        EmitAsync(new JsonObject { ["stage"] = "item", ["op"] = "remove", ["data"] = data }, false);

    /// <summary>
    /// A recoverable problem. The stream continues.
    /// </summary>
    /// <remarks>
    /// Use this for a retry or a host that did not answer. If the action cannot
    /// continue, that is <see cref="ErrorAsync"/>, which is terminal.
    /// </remarks>
    public Task WarningAsync(string message, JsonObject? data = null)
    {
        var ev = new JsonObject { ["stage"] = "warning", ["message"] = message };
        if (data is not null) ev["data"] = data;
        return EmitAsync(ev, terminal: false);
    }

    /// <summary>
    /// Ask the operator for something and keep the stream open. Emit this, then
    /// await <see cref="AwaitRespondAsync"/>.
    /// </summary>
    /// <param name="prompt">What to ask.</param>
    /// <param name="responseSchema">JSON Schema of the answer, for a form.</param>
    /// <param name="data">
    /// For a plugin's own screen: what to show with the question (a preview of
    /// a change, say). Sent as <c>data</c>; the generic UI ignores it.
    /// </param>
    public Task AwaitingUserAsync(
        string prompt, JsonNode? responseSchema = null, JsonObject? data = null) =>
        AwaitingUser(prompt, responseSchema, data);

    // 0.4.4's signature, kept for plugins built against it (see ProgressAsync).
    [EditorBrowsable(EditorBrowsableState.Never)]
    public Task AwaitingUserAsync(string prompt, JsonNode? responseSchema) =>
        AwaitingUser(prompt, responseSchema, null);

    private Task AwaitingUser(string prompt, JsonNode? responseSchema, JsonObject? data)
    {
        var ev = new JsonObject { ["stage"] = "awaiting_user", ["prompt"] = prompt };
        if (responseSchema is not null) ev["response_schema"] = responseSchema.DeepClone();
        if (data is not null) ev["data"] = data.DeepClone();
        return EmitAsync(ev, terminal: false);
    }

    // ── terminal stages ──────────────────────────────────────────────────

    /// <summary>Terminal, success. <paramref name="data"/> should match the manifest's Result.</summary>
    public Task CompleteAsync(JsonObject? data = null) =>
        EmitAsync(new JsonObject { ["stage"] = "complete", ["data"] = data ?? new JsonObject() }, true);

    /// <summary>Terminal, failure. For something recoverable use <see cref="WarningAsync"/>.</summary>
    public Task ErrorAsync(string message) =>
        EmitAsync(new JsonObject { ["stage"] = "error", ["message"] = message }, true);

    /// <summary>
    /// Terminal, acknowledging a cancel. Call it yourself once
    /// <see cref="IsCanceled"/> is true and you have unwound whatever needed
    /// unwinding — the SDK cannot know when your rollback is finished.
    /// </summary>
    public Task CanceledAsync() =>
        EmitAsync(new JsonObject { ["stage"] = "canceled" }, true);

    // ── cancel / respond ─────────────────────────────────────────────────

    /// <summary>
    /// Whether a cancel has arrived. Cooperative — check it in your loop;
    /// nothing interrupts your handler.
    /// </summary>
    public bool IsCanceled() => _canceled;

    /// <summary>
    /// Wait for the operator's answer to an <see cref="AwaitingUserAsync"/> prompt.
    /// </summary>
    public async Task<JsonObject> AwaitRespondAsync(CancellationToken ct = default) =>
        await _responses.Reader.ReadAsync(ct);

    // ── internals, driven by PluginClient ────────────────────────────────

    internal void Cancel() => _canceled = true;

    internal void DeliverResponse(JsonObject response) => _responses.Writer.TryWrite(response);

    private async Task EmitAsync(JsonObject ev, bool terminal)
    {
        Task sending;
        lock (_sendLock)
        {
            if (_terminal)
                throw new StreamTerminatedException(
                    $"stream {RequestId} already terminated; cannot emit {ev["stage"]}");

            ev["request_id"] = RequestId;
            ev["ts"] = NextTs();
            var json = ev.ToJsonString();
            // An event too large for the broker is refused here (logged, and
            // thrown to the action), not sent: it would cost the connection
            // and the rest of the stream. Before the stream counts as ended,
            // so a final event that is refused still leaves the SDK's own to
            // be sent.
            _plugin.CheckFits(Topic, Encoding.UTF8.GetByteCount(json));

            _terminal = terminal;

            // Retained, so a UI that subscribes mid-action sees the latest
            // frame rather than an empty screen until the next one.
            sending = _plugin.PublishRawInternalAsync(Topic, json, retain: true);
        }
        await sending;
    }

    /// <summary>
    /// Now, but always later than this stream's previous event.
    /// </summary>
    /// <remarks>
    /// Events emitted back to back (a chat's text as it is written) can fall in
    /// the same microsecond, and a reader that drops an event whose <c>ts</c>
    /// it has already seen would lose one. So each is at least a microsecond
    /// after the last. ISO 8601 UTC with microseconds, as the Python SDK
    /// writes it.
    /// </remarks>
    internal string NextTs()
    {
        const long TicksPerMicrosecond = TimeSpan.TicksPerMillisecond / 1000;
        lock (_tsLock)
        {
            var ticks = DateTime.UtcNow.Ticks;
            var now = new DateTime(ticks - ticks % TicksPerMicrosecond, DateTimeKind.Utc);
            if (_lastTs is { } last && now <= last)
                now = last.AddTicks(TicksPerMicrosecond);
            _lastTs = now;
            return now.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture);
        }
    }

    /// <summary>How much of a failure's message the final event keeps when it is too large.</summary>
    internal const int CutMessageChars = 2000;

    /// <summary>
    /// Guarantee exactly one terminal stage, then clear the retained topic.
    /// </summary>
    /// <remarks>
    /// A handler that returns without terminating, or throws, would otherwise
    /// leave the UI waiting forever on a stream that has already stopped.
    /// </remarks>
    internal async Task FinalizeAsync(Exception? error)
    {
        bool ended;
        lock (_sendLock)
        {
            ended = _terminal;
            _terminal = true;
        }
        if (!ended)
        {
            var message = error is null
                ? "plugin dropped stream without emitting a terminal stage"
                : $"plugin action failed: {error.Message}";
            string Event(string text) => new JsonObject
            {
                ["stage"] = "error",
                ["request_id"] = RequestId,
                ["ts"] = NextTs(),
                ["message"] = text,
                ["data"] = new JsonObject { ["reason"] = "plugin_dropped_stream" },
            }.ToJsonString();
            var json = Event(message);
            // An exception can carry a whole response body. The stream must
            // still end, so the message is cut to what the broker accepts.
            if (!PluginClient.Fits(Topic, Encoding.UTF8.GetByteCount(json)))
            {
                var start = message[..Math.Min(message.Length, CutMessageChars)];
                if (start.Length > 0 && char.IsHighSurrogate(start[^1])) start = start[..^1];
                json = Event(
                    $"{start}… (cut: the whole message was {Encoding.UTF8.GetByteCount(message)} bytes, more than homeCore's broker accepts)");
            }
            await _plugin.PublishRawInternalAsync(Topic, json, retain: true);
        }

        // An empty retained payload deletes the retained frame, so a subscriber
        // arriving later does not replay a stale terminal as if it were live.
        await _plugin.PublishRawInternalAsync(Topic, "", retain: true);
    }
}
