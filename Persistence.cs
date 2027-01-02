using System.Text.Json;
using Microsoft.Extensions.Logging;

namespace HomeCore.PluginSdk;

/// <summary>Outcome of <see cref="PluginClient.ReconcileDevicesAsync"/>.</summary>
public sealed record ReconcileReport
{
    /// <summary>
    /// Registered before this reconcile but absent from the live set, so
    /// unregistered.
    /// </summary>
    public IReadOnlyList<string> StaleUnregistered { get; init; } = Array.Empty<string>();

    /// <summary>
    /// In the live set but never registered. Usually empty; non-empty means the
    /// caller passed ids it never registered with the SDK. Reported for
    /// diagnosis, no action taken.
    /// </summary>
    public IReadOnlyList<string> UnknownInLive { get; init; } = Array.Empty<string>();

    /// <summary>
    /// Should have been unregistered and could not be. They stay in the plugin's
    /// list, so the next reconcile tries them again. Each is logged.
    /// </summary>
    public IReadOnlyList<string> Failed { get; init; } = Array.Empty<string>();
}

/// <summary>
/// The set of devices this plugin has registered, optionally mirrored to disk.
/// </summary>
/// <remarks>
/// <para>
/// When a device disappears from a plugin's authoritative source — a Hue bulb
/// deleted from the bridge, a Z-Wave node excluded, an entry removed from
/// config — its homeCore record has to go too. Otherwise it lingers forever,
/// still shown in the UI and still accepting commands nothing will execute.
/// </para>
/// <para>
/// Working out what disappeared means knowing what existed <i>before</i>, and a
/// plugin that has just restarted knows nothing. So every register/unregister
/// is mirrored to a small JSON file, loaded at startup.
/// </para>
/// </remarks>
internal sealed class DeviceTracker
{
    private readonly object _lock = new();
    private readonly HashSet<string> _ids = new();
    private readonly ILogger _logger;
    private string? _path;
    // One save at a time, from reading the set to moving the file: two at once
    // wrote one temp file together, or the one with the older list moved its
    // file last.
    private readonly object _saveLock = new();
    // Called, outside the lock, after a device joined or left the set.
    private readonly Action? _onChange;

    internal DeviceTracker(ILogger logger, Action? onChange = null)
    {
        _logger = logger;
        _onChange = onChange;
    }

    /// <summary>
    /// Insert <paramref name="pluginId"/> into a snapshot filename.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <c>.published-device-ids.json</c> →
    /// <c>.published-device-ids.plugin.hue.json</c>
    /// </para>
    /// <para>
    /// Real deployments keep every plugin's config in one directory, and every
    /// plugin derives this path the same way — so without scoping they share
    /// one file and unregister each other's devices.
    /// </para>
    /// <para>
    /// Idempotent, so repeated calls cannot keep extending the name. Works on
    /// the whole filename rather than splitting on the extension, because
    /// plugin ids contain dots and so does the base filename.
    /// </para>
    /// </remarks>
    public static string ScopedSnapshotPath(string path, string pluginId)
    {
        var dir = Path.GetDirectoryName(path) ?? "";
        var name = Path.GetFileName(path);
        string scoped;
        if (name.EndsWith(".json", StringComparison.Ordinal))
        {
            var stem = name[..^".json".Length];
            scoped = stem.EndsWith(pluginId, StringComparison.Ordinal)
                ? name
                : $"{stem}.{pluginId}.json";
        }
        else
        {
            scoped = name.EndsWith(pluginId, StringComparison.Ordinal)
                ? name
                : $"{name}.{pluginId}";
        }
        return Path.Combine(dir, scoped);
    }

    /// <summary>
    /// Load any previous snapshot, then mirror every change to
    /// <paramref name="path"/>.
    /// </summary>
    /// <remarks>
    /// A failure to load is logged loudly and never thrown. It is not fatal —
    /// the plugin still works — but it does silently cost the ability to retire
    /// devices from earlier runs, so it must not pass unnoticed.
    /// </remarks>
    public void EnablePersistence(string path)
    {
        List<string> bad = [];
        try
        {
            var ids = JsonSerializer.Deserialize<List<string>>(File.ReadAllText(path));
            if (ids is not null)
            {
                // An entry that is not `<instance>.<local id>` names no device
                // core can have: it has no topics to clear and core refuses it.
                // Said once, and the file rewritten without them.
                bad = ids.Where(id => DeviceIds.Split(id) is null).Order(StringComparer.Ordinal).ToList();
                if (bad.Count > 0)
                    _logger.LogWarning(
                        "The plugin's list of published devices {Path} holds {Count} entries that are "
                        + "not device ids (<instance>.<local id>, as homeCore before 0.3 wrote them); "
                        + "dropping them and writing the file again without: {Ids}",
                        path, bad.Count, string.Join(", ", bad));
                var grew = false;
                lock (_lock)
                    foreach (var id in ids)
                        if (DeviceIds.Split(id) is not null) grew |= _ids.Add(id);
                if (grew) _onChange?.Invoke();
                _logger.LogDebug("Loaded {Count} ids from device snapshot {Path}", ids.Count, path);
            }
        }
        catch (FileNotFoundException)
        {
            _logger.LogDebug("No device snapshot at {Path} yet — first run", path);
        }
        catch (DirectoryNotFoundException)
        {
            _logger.LogDebug("No device snapshot at {Path} yet — first run", path);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Could not read the plugin's list of published devices {Path} ({Error}), so devices "
                + "registered in earlier runs that are gone now are not removed from homeCore. "
                + "Remove such devices in homeCore by hand",
                path, ex.Message);
        }
        _path = path;
        if (bad.Count > 0) Save();
    }

    public void Add(string deviceId)
    {
        bool changed;
        lock (_lock) changed = _ids.Add(deviceId);
        if (!changed) return;
        Save();
        _onChange?.Invoke();
    }

    public void Remove(string deviceId)
    {
        bool changed;
        lock (_lock) changed = _ids.Remove(deviceId);
        if (!changed) return;
        Save();
        _onChange?.Invoke();
    }

    public bool Contains(string deviceId)
    {
        lock (_lock) return _ids.Contains(deviceId);
    }

    public HashSet<string> Snapshot()
    {
        lock (_lock) return new HashSet<string>(_ids);
    }

    public int Count
    {
        get { lock (_lock) return _ids.Count; }
    }

    private static readonly JsonSerializerOptions Indented = new() { WriteIndented = true };

    private void Save()
    {
        if (_path is null) return;
        try
        {
            var dir = Path.GetDirectoryName(_path);
            if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);

            lock (_saveLock)
            {
                var ordered = Snapshot().Order(StringComparer.Ordinal).ToList();

                // Write to a temp file in the same directory and move, so a
                // crash mid-write cannot leave a truncated snapshot that reads
                // as "this plugin registered nothing" and retires every device
                // on the next reconcile.
                var tmp = _path + ".tmp";
                File.WriteAllText(tmp, JsonSerializer.Serialize(ordered, Indented));
                File.Move(tmp, _path, overwrite: true);
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Could not save the plugin's list of published devices to {Path}: {Error}. After a "
                + "restart, devices that went away meanwhile may not be removed from homeCore",
                _path, ex.Message);
        }
    }
}
