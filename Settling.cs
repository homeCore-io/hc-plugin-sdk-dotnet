// What is held for the broker, made ready to be sent.
//
// For Moment everything a device says is kept as it was said, step by step: a
// button press is an attribute set and cleared at once, and made one the press
// is gone. What is older only counts for what it comes to, and is made one:
//
// - A device's states become one with the newest value of each attribute. But
//   a step in which a leak, smoke or carbon monoxide begins or ends stays one,
//   however old.
// - Kept topics (availability, schema, alerts) hold their newest message, and
//   this at any age, as do a device's registration and the plugin's learned
//   state (whose deltas add up).
// - What a running action said holds its newest event, and the clearing of its
//   topic after that.
// - Events, command results and answers are dropped.
//
// The same as the Rust SDK's outbox/settle.rs.

using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace HomeCore.PluginSdk;

internal static class Settling
{
    /// <summary>
    /// How long something is news: as long as homeCore waits, at most, for a
    /// command to be confirmed. Later, a button press would run its rule now.
    /// </summary>
    public static readonly TimeSpan Moment = TimeSpan.FromSeconds(30);

    /// <summary>Told however long ago it was, and so is its end.</summary>
    public static readonly string[] Alarms = { "water_detected", "smoke", "co_detected" };

    internal enum Kind
    {
        /// <summary>A device's whole state.</summary>
        Whole,
        /// <summary>Some of a device's state.</summary>
        Partial,
        /// <summary>What a running action says, and the empty message that clears its topic.</summary>
        Action,
        /// <summary>A kept topic, whose newest message counts.</summary>
        Newest,
        /// <summary>The plugin's learned state: deltas add up.</summary>
        Learned,
        Register,
        Unregister,
        /// <summary>For the moment only.</summary>
        ForTheMoment,
    }

    public static Kind KindOf(string topic, bool retain)
    {
        if (topic.StartsWith("homecore/devices/", StringComparison.Ordinal))
        {
            if (topic.EndsWith("/state", StringComparison.Ordinal)) return Kind.Whole;
            if (topic.EndsWith("/state/partial", StringComparison.Ordinal)) return Kind.Partial;
        }
        var own = "";
        if (topic.StartsWith("homecore/plugins/", StringComparison.Ordinal))
        {
            own = topic["homecore/plugins/".Length..];
            own = own[(own.IndexOf('/') + 1)..];
        }
        if (own.StartsWith("commands/", StringComparison.Ordinal)
            && own.EndsWith("/events", StringComparison.Ordinal)) return Kind.Action;
        if (retain) return Kind.Newest;
        return own switch
        {
            "register" => Kind.Register,
            "unregister" => Kind.Unregister,
            "state/set" => Kind.Learned,
            _ => Kind.ForTheMoment,
        };
    }

    /// <summary>A message held, and what is sent of it.</summary>
    internal sealed record Item(Unsent.Held Held, byte[] Payload, int Sent, long Made, long Seq)
    {
        public static Item Of(Unsent.Held held) => new(held, held.Payload, held.Sent, held.Made, held.Seq);
        public bool IsOld(long now) => now - Made > Moment.TotalMilliseconds;
    }

    private static JsonObject? ObjectOf(byte[] payload)
    {
        if (payload.Length == 0) return null;
        try { return JsonNode.Parse(payload) as JsonObject; }
        catch (JsonException) { return null; }
    }

    private static bool IsOwn(string key) => PluginClient.CommandMetadataKeys.Contains(key);

    /// <summary>The names listed in a state's envelope (<c>{"_hc": {"remove": [...]}}</c>).</summary>
    private static List<string> Names(JsonObject body, string list) =>
        body["_hc"] is JsonObject hc && hc[list] is JsonArray names
            ? names.Select(n => n is JsonValue v && v.TryGetValue(out string? s) ? s : null)
                .OfType<string>().ToList()
            : new List<string>();

    private static void SetNames(JsonObject body, string list, IEnumerable<string> names)
    {
        var hc = body["_hc"] as JsonObject ?? new JsonObject();
        body.Remove("_hc");
        hc.Remove(list);
        var found = names.Distinct().Select(n => (JsonNode?)JsonValue.Create(n)).ToArray();
        if (found.Length > 0) hc[list] = new JsonArray(found);
        if (hc.Count > 0) body["_hc"] = hc;
    }

    /// <summary>
    /// What an attribute is after a step: <paramref name="Gone"/> when it is
    /// taken out of the state, <paramref name="News"/> when said by a step that
    /// is itself sent as it was said.
    /// </summary>
    private sealed record Later(JsonNode? Value, bool Gone, bool News)
    {
        /// <summary>Whether it says that something is over: a press cleared, motion gone.</summary>
        public bool Ends => Gone || Value is null || Value.GetValueKind() == JsonValueKind.False;
    }

    /// <summary>
    /// Whether an attribute says what a button did: <c>button_2: "press"</c>. One
    /// that is a number is a switch's position (Matter's latching ones), and
    /// stays one.
    /// </summary>
    private static bool IsPress(string name, JsonNode? value) =>
        name.StartsWith("button_", StringComparison.Ordinal) && name.Length > "button_".Length
        && name.AsSpan("button_".Length).IndexOfAnyExceptInRange('0', '9') < 0
        && value?.GetValueKind() == JsonValueKind.String;

    /// <summary>One message of a device's state, read.</summary>
    private sealed class Step
    {
        public Step(Item item, JsonObject body, bool old)
        {
            Whole = item.Held.Kind == Kind.Whole;
            Device = Whole ? item.Held.Topic : item.Held.Topic[..^"/partial".Length];
            Old = old;
            Body = body;
            if (!old) return;
            var momentary = Names(body, "momentary");
            momentary.AddRange(body.Where(p => IsPress(p.Key, p.Value)).Select(p => p.Key));
            if (momentary.Count == 0) return;
            // What the plugin called momentary (a remote's last_press), and
            // where a remote's button is (button_2), is told as what is known
            // now, which starts no rule.
            var known = Names(body, "known").Concat(momentary).ToList();
            SetNames(body, "momentary", Array.Empty<string>());
            SetNames(body, "known", known);
            Changed = true;
        }

        public bool Whole { get; }
        public string Device { get; }
        public bool Old { get; }
        /// <summary>An alarm begins or ends with it.</summary>
        public bool Alarm { get; set; }
        public JsonObject Body { get; }
        /// <summary><see cref="Body"/> is no longer what the message says.</summary>
        public bool Changed { get; private set; }

        public Dictionary<string, Later> Says()
        {
            var says = new Dictionary<string, Later>();
            foreach (var (key, value) in Body)
                if (!IsOwn(key)) says[key] = new Later(value?.DeepClone(), false, !Old);
            foreach (var name in Names(Body, "remove")) says[name] = new Later(null, true, !Old);
            return says;
        }

        /// <summary>Forget what is said again by something later, which tells it better.</summary>
        public void Forget(Dictionary<string, Later> later)
        {
            foreach (var key in Body.Select(p => p.Key).Where(k => !IsOwn(k)).ToList())
            {
                if (!later.TryGetValue(key, out var next)) continue;
                if (Alarm && Alarms.Contains(key)) continue;
                // Said as it was, or what comes next would be no change.
                if (next.News && !next.Ends) continue;
                Changed = true;
                if (Whole && !next.Gone) Body[key] = next.Value?.DeepClone();
                else Body.Remove(key);
            }
            var removed = Names(Body, "remove");
            var left = removed.Where(n => !later.TryGetValue(n, out var next) || next.News).ToList();
            if (left.Count == removed.Count) return;
            SetNames(Body, "remove", left);
            Changed = true;
        }

        public bool SaysNothing =>
            Changed && !Whole && Body.All(p => IsOwn(p.Key)) && Names(Body, "remove").Count == 0;
    }

    private static List<Step?> Read(List<Item> held, long now, int past)
    {
        var steps = new List<Step?>(held.Count);
        foreach (var item in held)
        {
            if (item.Held.Kind is not (Kind.Whole or Kind.Partial)) { steps.Add(null); continue; }
            var old = item.IsOld(now) || past-- > 0;
            steps.Add(ObjectOf(item.Payload) is { } body ? new Step(item, body, old) : null);
        }
        // The first word on an alarm counts as a change too: what homeCore knew
        // before is not known here.
        var alarms = new Dictionary<(string, string), bool>();
        foreach (var step in steps.OfType<Step>())
            foreach (var name in Alarms)
            {
                if (step.Body[name] is not JsonValue v || !v.TryGetValue(out bool on)) continue;
                if (!alarms.TryGetValue((step.Device, name), out var was) || was != on) step.Alarm |= step.Old;
                alarms[(step.Device, name)] = on;
            }
        var later = new Dictionary<string, Dictionary<string, Later>>();
        foreach (var step in steps.OfType<Step>().Reverse())
        {
            if (!later.TryGetValue(step.Device, out var after))
                later[step.Device] = after = new Dictionary<string, Later>();
            var says = step.Says();
            if (step.Old) step.Forget(after);
            foreach (var (key, next) in says) after[key] = next;
        }
        return steps;
    }

    /// <summary>
    /// What <paramref name="before"/> and then the partial
    /// <paramref name="after"/> come to. Who was behind it is as the newest says.
    /// </summary>
    private static JsonObject AddUp(JsonObject before, JsonObject after, bool whole)
    {
        var gone = Names(after, "remove");
        var removed = Names(before, "remove").Concat(gone).ToList();
        var known = Names(before, "known").Where(n => !after.ContainsKey(n))
            .Concat(Names(after, "known")).ToList();
        var sum = (JsonObject)before.DeepClone();
        foreach (var key in PluginClient.CommandMetadataKeys.Concat(gone)) sum.Remove(key);
        foreach (var (key, value) in after) sum[key] = value?.DeepClone();
        SetNames(sum, "remove", removed.Where(n => !whole && !sum.ContainsKey(n)).ToList());
        SetNames(sum, "known", known.Where(sum.ContainsKey).ToList());
        return sum;
    }

    /// <summary><paramref name="item"/> saying <paramref name="body"/>, or null when the broker would not take it.</summary>
    private static Item? Saying(Item item, JsonObject body)
    {
        var payload = Encoding.UTF8.GetBytes(body.ToJsonString());
        return PluginClient.Fits(item.Held.Topic, payload.Length) ? item with { Payload = payload } : null;
    }

    /// <summary>
    /// What is sent of <paramref name="held"/> (oldest first). The
    /// <paramref name="past"/> oldest steps of devices are taken as older than
    /// they are, to make room. <paramref name="late"/>: how many are not sent,
    /// as they were for a moment now past.
    /// </summary>
    public static List<Item> Settle(IEnumerable<Unsent.Held> held, long now, int past, out int late)
    {
        var items = held.Select(Item.Of).ToList();
        var steps = Read(items, now, past);
        var settled = new Settled();
        for (var i = 0; i < items.Count; i++)
        {
            if (steps[i] is { Old: true } step) settled.TakeOldStep(items[i], step);
            else settled.Take(items[i], now);
        }
        late = settled.Late;
        return settled.Out.OfType<Item>().ToList();
    }

    private sealed class Settled
    {
        private readonly Dictionary<string, int> _places = new();
        /// <summary>Old steps made one so far: where, and what they say.</summary>
        private readonly Dictionary<(string Device, bool Whole), (int At, JsonObject Body)> _madeOne = new();

        public List<Item?> Out { get; } = new();
        public int Late { get; private set; }

        private void Drop(string place)
        {
            if (_places.Remove(place, out var at)) Out[at] = null;
        }

        public void TakeOldStep(Item item, Step step)
        {
            if (step.SaysNothing) return;
            if (step.Whole || step.Alarm)
                foreach (var kind in new[] { false, true })
                    // A whole state says all that the ones before it came to.
                    if (_madeOne.Remove((step.Device, kind), out var one) && step.Whole) Out[one.At] = null;
            if (step.Changed) item = Saying(item, step.Body) ?? item;
            if (step.Alarm)
            {
                // A step of its own: nothing later is added to it.
                Out.Add(item);
                return;
            }
            var (whole, body) = (step.Whole, step.Body);
            if (!whole)
            {
                var onto = !_madeOne.ContainsKey((step.Device, false));
                if (_madeOne.TryGetValue((step.Device, onto), out var before) && Out[before.At] is { } first)
                {
                    var sum = AddUp(before.Body, body, onto);
                    var made = first with { Sent = Math.Max(first.Sent, item.Sent), Made = item.Made, Seq = item.Seq };
                    if (Saying(made, sum) is { } one)
                    {
                        Out[before.At] = null;
                        (item, body, whole) = (one, sum, onto);
                    }
                }
            }
            _madeOne[(step.Device, whole)] = (Out.Count, body);
            Out.Add(item);
        }

        public void Take(Item item, long now)
        {
            var place = item.Held.Topic;
            switch (item.Held.Kind)
            {
                case Kind.ForTheMoment when item.IsOld(now):
                    Late++;
                    return;
                // An action's topic is cleared after its last event, which
                // still has to be heard.
                case Kind.Newest:
                case Kind.Action when item.IsOld(now) && item.Payload.Length > 0:
                    Drop(place);
                    _places[place] = Out.Count;
                    break;
                case Kind.Learned:
                    if (_places.TryGetValue(place, out var at) && Out[at] is { } before
                        && ObjectOf(before.Payload) is { } sum && ObjectOf(item.Payload) is { } delta)
                    {
                        foreach (var (key, value) in delta) sum[key] = value?.DeepClone();
                        if (Saying(item with { Sent = Math.Max(before.Sent, item.Sent) }, sum) is { } one)
                        {
                            Drop(place);
                            item = one;
                        }
                    }
                    _places[place] = Out.Count;
                    break;
                case Kind.Register or Kind.Unregister:
                    if (ObjectOf(item.Payload)?["device_id"] is not JsonValue v
                        || !v.TryGetValue(out string? device)) break;
                    place = $"register {device}";
                    if (item.Held.Kind == Kind.Register)
                    {
                        if (_places.TryGetValue(place, out at) && Out[at] is { } first)
                        {
                            // Before what the device says, as the first was.
                            Out[at] = first with { Payload = item.Payload };
                            return;
                        }
                    }
                    else
                    {
                        Drop(place);
                        place = $"unregister {device}";
                        Drop(place);
                    }
                    _places[place] = Out.Count;
                    break;
            }
            Out.Add(item);
        }
    }
}
