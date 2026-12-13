// Device ids, the plugin instance that provides each, and their topics.
//
// The same rules and algorithm as core's hc-types `device_id.rs`; the tests
// share its vectors. See claude-notes/plans/plugin_identity.md §4–§5.

using System.Text;

namespace HomeCore.PluginSdk;

/// <summary>
/// A device topic read back by <see cref="DeviceIds.ParseDeviceTopic"/>: the
/// device and what the topic is for.
/// </summary>
/// <param name="DeviceId">
/// The device: <c>hue.x</c> from <c>homecore/devices/hue/x/…</c>.
/// </param>
/// <param name="Kind">One of <see cref="DeviceIds.DeviceTopics"/>.</param>
public sealed record DeviceTopic(string DeviceId, string Kind);

/// <summary>
/// Device ids and their MQTT topics.
/// </summary>
/// <remarks>
/// <para>
/// A device is <c>&lt;instance&gt;.&lt;local id&gt;</c>: the instance is the
/// plugin that provides it, as core named it at install (<c>plugin.hue</c> →
/// <c>hue</c>); the local id is the plugin's own, unique within the instance.
/// Its topics are <c>homecore/devices/&lt;instance&gt;/&lt;local id&gt;/…</c>.
/// An id that is not <c>&lt;instance&gt;.&lt;local id&gt;</c> has no topics.
/// </para>
/// </remarks>
public static class DeviceIds
{
    /// <summary>The longest instance name.</summary>
    public const int InstanceMax = 32;

    /// <summary>The longest local id.</summary>
    public const int LocalIdMax = 64;

    private const string Prefix = "homecore/devices/";

    /// <summary>
    /// What a device topic is for, after the device: everything a plugin
    /// writes and the command core sends. The two-level kinds come first so
    /// they are matched before their last level.
    /// </summary>
    public static IReadOnlyList<string> DeviceTopics { get; } = new[]
    {
        "state/partial",
        "cmd/result",
        "state",
        "availability",
        "schema",
        "alerts",
        "cmd",
    };

    /// <summary>
    /// The instance a plugin id names: <c>plugin.hue</c> → <c>hue</c>,
    /// <c>core.glue</c> → <c>core</c>; anything else as it is. A plugin is
    /// never <c>core</c>: <c>plugin.core</c> names no instance (it stays as
    /// it is, which is none), as core has it.
    /// </summary>
    public static string InstanceOf(string pluginId)
    {
        if (pluginId.StartsWith("plugin.", StringComparison.Ordinal))
        {
            var rest = pluginId["plugin.".Length..];
            return rest == "core" ? pluginId : rest;
        }
        if (pluginId == "core" || pluginId.StartsWith("core.", StringComparison.Ordinal))
            return "core";
        return pluginId;
    }

    /// <summary>
    /// An instance name: <c>a-z 0-9 -</c>, starting with a letter, at most
    /// <see cref="InstanceMax"/>.
    /// </summary>
    public static bool ValidInstance(string name) =>
        name.Length > 0
        && name.Length <= InstanceMax
        && IsLower(name[0])
        && name.All(c => IsLower(c) || IsDigit(c) || c == '-');

    /// <summary>
    /// A local id: <c>a-z 0-9 _ -</c>, starting with a letter or digit, at
    /// most <see cref="LocalIdMax"/>. Safe as one topic level, in a URL path,
    /// a file name and a shell word as it is.
    /// </summary>
    public static bool ValidLocalId(string id) =>
        id.Length > 0
        && id.Length <= LocalIdMax
        && (IsLower(id[0]) || IsDigit(id[0]))
        && id.All(c => IsLower(c) || IsDigit(c) || c == '_' || c == '-');

    /// <summary>
    /// A device id split at its first <c>.</c> into (instance, local id), when
    /// both parts are valid; otherwise null.
    /// </summary>
    public static (string Instance, string Local)? Split(string deviceId)
    {
        var dot = deviceId.IndexOf('.');
        if (dot < 0) return null;
        var instance = deviceId[..dot];
        var local = deviceId[(dot + 1)..];
        return ValidInstance(instance) && ValidLocalId(local) ? (instance, local) : null;
    }

    /// <summary>
    /// The topic for <paramref name="kind"/> (one of <see cref="DeviceTopics"/>)
    /// of a device, in its instance's branch: <c>hue.x</c> →
    /// <c>homecore/devices/hue/x/cmd</c>.
    /// </summary>
    /// <exception cref="ArgumentException">
    /// <paramref name="deviceId"/> is not <c>&lt;instance&gt;.&lt;local id&gt;</c>
    /// (<see cref="Split"/>): such a device has no topics.
    /// </exception>
    public static string DeviceTopic(string deviceId, string kind)
    {
        var (instance, local) = Split(deviceId) ?? throw NotADeviceId(deviceId);
        return $"{Prefix}{instance}/{local}/{kind}";
    }

    /// <summary>
    /// Throws <see cref="ArgumentException"/> for an id that is not
    /// <c>&lt;instance&gt;.&lt;local id&gt;</c>.
    /// </summary>
    internal static void Require(string deviceId, string paramName = "deviceId")
    {
        if (Split(deviceId) is null) throw NotADeviceId(deviceId, paramName);
    }

    private static ArgumentException NotADeviceId(string deviceId, string paramName = "deviceId") =>
        new($"not a device id: \"{deviceId}\" — a device id is <instance>.<local id> "
            + "(e.g. hue.abc); build it with DeviceId(DeviceIds.LocalId(...))", paramName);

    /// <summary>
    /// Read a device topic, <c>homecore/devices/&lt;instance&gt;/&lt;local id&gt;/&lt;kind&gt;</c>.
    /// Null for anything else, including filters (<c>+</c>, <c>#</c>) and an
    /// instance or local id that is not valid. The two-level kinds
    /// (<c>state/partial</c>, <c>cmd/result</c>) are matched first, and no
    /// one-level kind is <c>partial</c> or <c>result</c>, so a local id that is
    /// also a kind's name (<c>homecore/devices/hue/state/state</c>) still reads
    /// right.
    /// </summary>
    public static DeviceTopic? ParseDeviceTopic(string topic)
    {
        if (!topic.StartsWith(Prefix, StringComparison.Ordinal)) return null;
        var rest = topic[Prefix.Length..];
        if (rest.Contains('+') || rest.Contains('#')) return null;

        string? middle = null, kind = null;
        foreach (var k in DeviceTopics)
        {
            if (rest.Length > k.Length
                && rest.EndsWith(k, StringComparison.Ordinal)
                && rest[rest.Length - k.Length - 1] == '/')
            {
                middle = rest[..(rest.Length - k.Length - 1)];
                kind = k;
                break;
            }
        }
        if (middle is null || kind is null) return null;

        var slash = middle.IndexOf('/');
        if (slash < 0) return null;
        var instance = middle[..slash];
        var local = middle[(slash + 1)..];
        return ValidInstance(instance) && ValidLocalId(local)
            ? new DeviceTopic($"{instance}.{local}", kind)
            : null;
    }

    /// <summary>
    /// A local id built from parts (hub, kind, upstream id…), each made safe:
    /// lower-cased, anything outside <c>a-z 0-9 _ -</c> turned into <c>_</c>,
    /// runs of <c>_</c> collapsed and the ends trimmed; empty parts are skipped
    /// and the rest joined with <c>_</c>. Null when nothing is left or the
    /// result is longer than <see cref="LocalIdMax"/>: an id is never silently
    /// cut, which could make two devices one.
    /// </summary>
    /// <remarks>
    /// Build it from the device's permanent upstream identity (serial, MAC,
    /// hub-assigned number), never a display name; add the hub when one plugin
    /// can serve more than one.
    /// </remarks>
    public static string? LocalId(params string[] parts)
    {
        var output = new StringBuilder();
        foreach (var part in parts)
        {
            var clean = new StringBuilder(part.Length);
            foreach (var rune in part.EnumerateRunes())
            {
                foreach (var lower in Lowercase(rune))
                {
                    var c = IsLower(lower) || IsDigit(lower) || lower == '-' ? lower : '_';
                    if (!(c == '_' && clean.Length > 0 && clean[^1] == '_'))
                        clean.Append(c);
                }
            }
            var trimmed = clean.ToString().Trim('_', '-');
            if (trimmed.Length == 0) continue;
            if (output.Length > 0) output.Append('_');
            output.Append(trimmed);
        }
        var id = output.ToString();
        return ValidLocalId(id) ? id : null;
    }

    /// <summary>
    /// The device id for a local id of this plugin's: <c>plugin.hue</c> and
    /// <c>abc</c> → <c>hue.abc</c>. Null when the local id isn't valid
    /// (<see cref="ValidLocalId"/>) or the plugin id names no valid instance.
    /// </summary>
    public static string? DeviceIdFor(string pluginId, string local)
    {
        var instance = InstanceOf(pluginId);
        return ValidInstance(instance) && ValidLocalId(local) ? $"{instance}.{local}" : null;
    }

    private static bool IsLower(char c) => c is >= 'a' and <= 'z';
    private static bool IsDigit(char c) => c is >= '0' and <= '9';

    /// <summary>
    /// A rune lower-cased as Rust's <c>char::to_lowercase</c> does, as the
    /// characters that matter here: only ASCII survives into an id, so
    /// anything else stands for one <c>_</c>.
    /// </summary>
    private static IEnumerable<char> Lowercase(Rune rune)
    {
        // U+0130 (İ) is the one character whose full lower case is two
        // characters (i and a combining dot); .NET's simple mapping gives
        // only the i.
        if (rune.Value == 0x130)
        {
            yield return 'i';
            yield return '_';
            yield break;
        }
        var lower = Rune.ToLowerInvariant(rune);
        yield return lower.IsAscii ? (char)lower.Value : '_';
    }
}
