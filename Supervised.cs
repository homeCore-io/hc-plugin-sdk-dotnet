// A plugin homeCore started goes when homeCore does.
//
// Core sets HOMECORE_SUPERVISED to its own process id on every plugin it
// starts. Core stopped the usual way stops its plugins first. Core killed or
// crashed leaves them running, and the next core starts a second copy of each
// under the same broker id; the two knock each other off the broker every few
// seconds for as long as both run. So a plugin whose parent was core, and is
// no longer, stops.
//
// A plugin started any other way (by hand, by systemd, in its own container)
// has no such variable and is left alone. One started by core through another
// process, a launcher script that doesn't exec, has a parent that isn't core,
// and is left alone too, rather than stopped by mistake.
//
// Who started it is noted as the plugin makes its client. Looked at only when
// it first connects, which can be minutes later (finding a hub, signing in), a
// core that had died meanwhile could not be told from a launcher, and the
// plugin stayed beside the next core's copy.

using System.Runtime.InteropServices;
using Microsoft.Extensions.Logging;

namespace HomeCore.PluginSdk;

public static class Supervised
{
    /// <summary>The variable core sets on each plugin it starts: core's process id.</summary>
    public const string Env = "HOMECORE_SUPERVISED";

    private static readonly TimeSpan Every = TimeSpan.FromSeconds(2);
    private static int _started;
    private static int _startedBy;

    [DllImport("libc", EntryPoint = "getppid")]
    private static extern int GetPpid();

    /// <summary>This process's parent, as the system has it now.</summary>
    public static int ParentId() => GetPpid();

    /// <summary>Core's id when core is the parent and so worth watching, else null.</summary>
    public static int? Decide(string? value, int parent) =>
        int.TryParse(value?.Trim(), out var core) && core > 0 && core == parent ? core : null;

    /// <summary>Note which process started this one, once.</summary>
    internal static void NoteParent()
    {
        if (OperatingSystem.IsLinux() || OperatingSystem.IsMacOS())
            Interlocked.CompareExchange(ref _startedBy, GetPpid(), 0);
    }

    private static readonly List<Func<Task>> Stops = new();

    /// <summary>
    /// <see cref="Watch(string, ILogger)"/>, with what stops this plugin: run
    /// once core has gone, as on SIGTERM. What a plugin leaves safe in its
    /// <c>OnStop</c> need not go through core.
    /// </summary>
    internal static void Watch(string pluginId, ILogger logger, Func<Task> stop)
    {
        lock (Stops) Stops.Add(stop);
        Watch(pluginId, logger);
    }

    /// <summary>Every plugin's own stop, for no longer than it may take.</summary>
    private static void StopAll()
    {
        Func<Task>[] stops;
        lock (Stops) stops = Stops.ToArray();
        try
        {
            Task.WhenAll(stops.Select(stop => Task.Run(stop))).Wait(PluginClient.StopDeadline);
        }
        catch (AggregateException)
        {
            // Each stop has said what went wrong with it.
        }
    }

    /// <summary>Start watching, once per process, if core is the parent.</summary>
    public static void Watch(string pluginId, ILogger logger)
    {
        if (!(OperatingSystem.IsLinux() || OperatingSystem.IsMacOS())) return;
        if (Interlocked.Exchange(ref _started, 1) == 1) return;
        var value = Environment.GetEnvironmentVariable(Env);
        NoteParent();
        var parent = GetPpid();
        if (Decide(value, _startedBy) is { } gone && parent != gone)
            StopWithCore(pluginId, gone, logger);
        var core = Decide(value, parent);
        if (core is null)
        {
            if (value is not null)
                logger.LogInformation(
                    "Plugin {PluginId} was started by homeCore through another process (its parent is not homeCore), so it does not stop by itself when homeCore stops",
                    pluginId);
            return;
        }
        var thread = new Thread(() =>
        {
            while (true)
            {
                Thread.Sleep(Every);
                if (GetPpid() == core) continue;
                StopAll();
                StopWithCore(pluginId, core.Value, logger);
            }
        })
        {
            IsBackground = true,
            Name = "homecore-watch",
        };
        thread.Start();
    }

    /// <summary>Exit, as core, which started this plugin, has gone.</summary>
    private static void StopWithCore(string pluginId, int core, ILogger logger)
    {
        // Its output went to core, which is gone: writing may fail, and
        // mustn't keep the plugin from stopping.
        try
        {
            logger.LogWarning(
                "homeCore (pid {Core}), which started plugin {PluginId}, has stopped; the plugin stops too, so the copy the next homeCore starts runs alone",
                core, pluginId);
        }
        catch
        {
            // nothing to tell, and no one to tell it to
        }
        Environment.Exit(0);
    }
}
