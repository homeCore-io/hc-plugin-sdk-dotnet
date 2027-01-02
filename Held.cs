// How a message is held while there is no connection: what it is, and how
// partial states add up. The same rules as the Rust SDK's outbox.rs.

using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace HomeCore.PluginSdk;

internal static class HeldRules
{
    /// <summary>
    /// How long something that is for the moment is worth sending: as long as
    /// homeCore waits, at most, for a command to be confirmed.
    /// </summary>
    public static readonly TimeSpan Moment = TimeSpan.FromSeconds(30);

    public const string Partial = "/state/partial";

    internal enum Kind
    {
        /// <summary>A retained topic, whose newest message counts.</summary>
        Kept,
        /// <summary>
        /// A device's partial state or the plugin's learned state: they add
        /// up, newest value of each key.
        /// </summary>
        Adds,
        Register,
        Unregister,
        /// <summary>A command's result, an event, an answer. Worth nothing later.</summary>
        Moment,
    }

    public static Kind Of(string topic, bool retain)
    {
        if (retain) return Kind.Kept;
        if (topic.StartsWith("homecore/devices/", StringComparison.Ordinal)
            && topic.EndsWith(Partial, StringComparison.Ordinal)) return Kind.Adds;
        if (!topic.StartsWith("homecore/plugins/", StringComparison.Ordinal)) return Kind.Moment;
        var own = topic["homecore/plugins/".Length..];
        return own[(own.IndexOf('/') + 1)..] switch
        {
            "state/set" => Kind.Adds,
            "register" => Kind.Register,
            "unregister" => Kind.Unregister,
            _ => Kind.Moment,
        };
    }

    private static JsonObject? ObjectOf(byte[] payload)
    {
        try { return JsonNode.Parse(payload) as JsonObject; }
        catch (JsonException) { return null; }
    }

    /// <summary>The device a registration, or its end, is for.</summary>
    public static string? DeviceOf(byte[] payload) =>
        ObjectOf(payload)?["device_id"] is JsonValue v && v.TryGetValue(out string? id) ? id : null;

    /// <summary>The attributes a patch takes out of the device's state.</summary>
    private static List<string> Removals(JsonObject patch) =>
        patch["_hc"] is JsonObject hc && hc["remove"] is JsonArray names
            ? names.Select(n => n is JsonValue v && v.TryGetValue(out string? s) ? s : null)
                .OfType<string>().ToList()
            : new List<string>();

    /// <summary>
    /// One patch that says what <paramref name="before"/> and then
    /// <paramref name="after"/> say; null when they are not both JSON objects.
    /// Who was behind it is as the newest says; the ids of a command that an
    /// older one answered are not put on a newer change.
    /// </summary>
    public static byte[]? AddUp(byte[] before, byte[] after)
    {
        if (ObjectOf(before) is not { } whole || ObjectOf(after) is not { } patch) return null;
        var gone = Removals(patch);
        var removed = Removals(whole).Union(gone).ToList();
        foreach (var key in PluginClient.CommandMetadataKeys.Concat(gone)) whole.Remove(key);
        foreach (var (key, value) in patch) whole[key] = value?.DeepClone();
        removed.RemoveAll(whole.ContainsKey);
        if (removed.Count > 0)
        {
            if (whole["_hc"] is not JsonObject hc) whole["_hc"] = hc = new JsonObject();
            hc["remove"] = new JsonArray(removed.Select(n => (JsonNode?)JsonValue.Create(n)).ToArray());
        }
        return Encoding.UTF8.GetBytes(whole.ToJsonString());
    }
}
