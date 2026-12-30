using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;

namespace HomeCore.PluginSdk;

/// <summary>
/// Changing the plugin's own config file without undoing homeCore's change.
/// </summary>
/// <remarks>
/// <para>
/// homeCore writes a plugin's config file too: a save in the plugin's
/// settings, its log level, a broker password minted for it. A plugin that
/// saves something there itself read the file, changed it and wrote it whole,
/// and so did homeCore, with nothing between the two processes: when both did
/// it at once, whichever wrote last put back the other's old values, and one
/// change was lost without a word.
/// </para>
/// <para>Both sides hold a lock from reading the file to writing it back:</para>
/// <code>
/// using (ConfigFile.Lock(path, logger))
/// {
///     var text = File.ReadAllText(path);
///     ConfigFile.Write(path, text.Replace("old", "new"));
/// }
/// </code>
/// <para>
/// <b>The lock</b> is a file, made with the standard library alone, so
/// homeCore and the SDKs in every language take it alike. The rules (the spec
/// is §6 of homeCore's <c>docs/plugin-development.md</c>; change nothing here
/// without it):
/// </para>
/// <list type="bullet">
/// <item><b>Name</b>: <c>.&lt;config file name&gt;.lock</c> beside the config
/// (<see cref="LockPath"/>).</item>
/// <item><b>Take</b>: create it, failing if it exists
/// (<see cref="FileMode.CreateNew"/>), and write one line,
/// <c>pid=&lt;pid&gt; at_ms=&lt;unix ms&gt; id=&lt;16 hex digits&gt;\n</c>.
/// Whoever created it holds the lock. The line is for people and for the
/// holder to know its own lock again; nothing else reads it.</item>
/// <item><b>Release</b>: delete it, if it still holds the holder's own
/// line.</item>
/// <item><b>Wait</b>: when it exists, try again after 5 to 15 ms (picked at
/// random each time) for up to 2 s, then log a warning and go ahead without
/// it.</item>
/// <item><b>Stale</b>: a lock file changed more than 10 s ago (or dated more
/// than 10 s ahead) was left by a holder that died. A waiter that sees one
/// creates <c>.&lt;name&gt;.lock.takeover</c> the same exclusive way, so that
/// one waiter at a time is here; looks at the lock again; deletes it if it is
/// still stale; deletes the takeover file; and tries to create the lock like
/// anyone else. A takeover file that is itself 10 s old is deleted.</item>
/// <item><b>Holding long</b>: an edit holds the lock for milliseconds. A
/// holder that could take seconds calls <see cref="ConfigFileLock.Refresh"/>
/// at least every 5 s.</item>
/// </list>
/// </remarks>
public static class ConfigFile
{
    /// <summary>
    /// How long <see cref="Lock"/> waits for the other side. Each holds the
    /// lock for one read and one write; longer means a holder that is stuck,
    /// and waiting on it would hang the plugin's command handling.
    /// </summary>
    public static readonly TimeSpan Wait = TimeSpan.FromSeconds(2);

    /// <summary>
    /// How long a waiter pauses between tries: from this up to
    /// <see cref="RetrySpread"/> more, picked anew each time. Waiters that all
    /// paused the same 10 ms fell in step with the holders, and one of them
    /// could find the lock taken at every try for the whole wait.
    /// </summary>
    public static readonly TimeSpan Retry = TimeSpan.FromMilliseconds(5);

    /// <summary>
    /// See <see cref="Retry"/>: tries are 5 to 15 ms apart, 10 ms on average.
    /// </summary>
    public static readonly TimeSpan RetrySpread = TimeSpan.FromMilliseconds(10);

    /// <summary>How long to pause before the next try at the lock.</summary>
    internal static TimeSpan Pause() => Retry + RetrySpread * Random.Shared.NextDouble();

    /// <summary>
    /// A lock file not changed for this long was left by a holder that died:
    /// far above the milliseconds an edit takes, even on a slow disk.
    /// </summary>
    public static readonly TimeSpan Stale = TimeSpan.FromSeconds(10);

    private const UnixFileMode OwnerOnly = UnixFileMode.UserRead | UnixFileMode.UserWrite;

    /// <summary>
    /// The lock file for the config file at <paramref name="config"/>:
    /// <c>.&lt;file name&gt;.lock</c> beside it
    /// (<c>config/.config.toml.lock</c>). homeCore uses the same.
    /// </summary>
    public static string LockPath(string config)
    {
        var name = Path.GetFileName(config);
        if (string.IsNullOrEmpty(name)) name = "config";
        return Path.Combine(Path.GetDirectoryName(config) ?? "", $".{name}.lock");
    }

    /// <summary>
    /// Take the lock for the config file at <paramref name="config"/>,
    /// waiting up to two seconds for homeCore (or another task of this
    /// plugin) to finish its own edit. Dispose what it returns when the file
    /// is written.
    /// </summary>
    /// <remarks>
    /// Never throws for the lock itself: when the lock file cannot be made,
    /// or the other side holds it too long, that is logged and the lock
    /// returned holds nothing (<see cref="ConfigFileLock.Held"/> is false),
    /// so the edit still happens, as it did before there was a lock. This
    /// blocks the thread for the wait; <see cref="LockAsync"/> does not.
    /// Without a <paramref name="logger"/>, warnings go to standard error.
    /// </remarks>
    public static ConfigFileLock Lock(string config, ILogger? logger = null)
    {
        var taking = new Taking(config, logger);
        while (true)
        {
            var got = taking.Attempt(out var again);
            if (got is not null) return got;
            if (!again) Thread.Sleep(Pause());
        }
    }

    /// <summary>
    /// <see cref="Lock"/>, without holding a thread while it waits.
    /// </summary>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancel"/> was cancelled while waiting.
    /// </exception>
    public static async Task<ConfigFileLock> LockAsync(
        string config, ILogger? logger = null, CancellationToken cancel = default)
    {
        var taking = new Taking(config, logger);
        while (true)
        {
            cancel.ThrowIfCancellationRequested();
            var got = taking.Attempt(out var again);
            if (got is not null) return got;
            if (!again) await Task.Delay(Pause(), cancel).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Write the config file at <paramref name="path"/> whole: to a file
    /// beside it, then moved into place, so a reader never sees half of it
    /// and a crash midway leaves the old one. A file that exists keeps its
    /// permissions; a new one is the owner's only, since a config holds the
    /// plugin's broker password.
    /// </summary>
    /// <remarks>
    /// Call it with the <see cref="Lock"/> held when the new text was made
    /// from the old. Throws (<see cref="IOException"/>,
    /// <see cref="UnauthorizedAccessException"/>) when the file cannot be
    /// written.
    /// </remarks>
    public static void Write(string path, ReadOnlySpan<byte> bytes, ILogger? logger = null)
    {
        var name = Path.GetFileName(path);
        if (string.IsNullOrEmpty(name)) name = "config";
        // A name of this write's own: two tasks writing at once after the
        // lock could not be had must not write into one file.
        var tmp = Path.Combine(
            Path.GetDirectoryName(path) ?? "",
            $".{name}.tmp.{Environment.ProcessId}.{Unique()}");
        try
        {
            using (var file = CreateNew(tmp))
            {
                if (!OperatingSystem.IsWindows())
                {
                    try
                    {
                        File.SetUnixFileMode(file.SafeFileHandle, File.GetUnixFileMode(path));
                    }
                    catch (FileNotFoundException)
                    {
                        // A new config: the owner's only, as created.
                    }
                }
                file.Write(bytes);
                file.Flush(flushToDisk: true);
            }
            File.Move(tmp, path, overwrite: true);
        }
        catch
        {
            // Best effort: the error thrown is the one that matters.
            try
            {
                File.Delete(tmp);
            }
            catch (Exception gone) when (gone is IOException or UnauthorizedAccessException)
            {
                Warn(logger,
                    $"Could not remove {tmp} after a failed write of the config file " +
                    $"({gone.Message}); it can be deleted by hand");
            }
            throw;
        }
    }

    /// <summary>
    /// <see cref="Write(string, ReadOnlySpan{byte}, ILogger?)"/> for text,
    /// written as UTF-8 with no byte order mark.
    /// </summary>
    public static void Write(string path, string text, ILogger? logger = null) =>
        Write(path, new UTF8Encoding(false).GetBytes(text), logger);

    // ── The steps ────────────────────────────────────────────────────────────

    internal static void Warn(ILogger? logger, string message)
    {
        if (logger is not null) logger.LogWarning("{Message}", message);
        else Console.Error.WriteLine($"[hc-sdk] {message}");
    }

    /// <summary>Sixteen hex digits no other holder has.</summary>
    private static string Unique() =>
        Convert.ToHexString(RandomNumberGenerator.GetBytes(8)).ToLowerInvariant();

    private static byte[] OwnerLine() => Encoding.UTF8.GetBytes(
        $"pid={Environment.ProcessId} at_ms={DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()} id={Unique()}\n");

    /// <summary>A new file, failing when it exists; the owner's only.</summary>
    private static FileStream CreateNew(string at)
    {
        var options = new FileStreamOptions
        {
            Mode = FileMode.CreateNew,
            Access = FileAccess.Write,
            // Others may look at it, and move or delete it, while it is open.
            Share = FileShare.ReadWrite | FileShare.Delete,
        };
        if (!OperatingSystem.IsWindows()) options.UnixCreateMode = OwnerOnly;
        return new FileStream(at, options);
    }

    /// <summary>
    /// Create the lock file, failing when it exists, and write
    /// <paramref name="line"/> in it.
    /// </summary>
    private static void Create(string at, byte[] line, ILogger? logger)
    {
        var file = CreateNew(at);
        try
        {
            using (file) file.Write(line);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            // Ours, and no use half-written: don't leave it in everyone's way.
            try
            {
                File.Delete(at);
            }
            catch (Exception gone) when (gone is IOException or UnauthorizedAccessException)
            {
                Warn(logger,
                    $"Could not delete the config lock file {at} after failing to write it " +
                    $"({gone.Message}); writers take it over once it is {Stale.TotalSeconds:0} s old");
            }
            throw;
        }
    }

    /// <summary>
    /// Whether creating a file failed because it exists, by the system's own
    /// code: ERROR_FILE_EXISTS on Windows, EEXIST elsewhere.
    /// </summary>
    private static bool SaysExists(Exception e) =>
        OperatingSystem.IsWindows() ? e.HResult == unchecked((int)0x80070050) : e.HResult == 17;

    /// <summary>
    /// Whether a lock file last changed at <paramref name="changed"/> was
    /// left behind. A time far ahead counts too: after the clock is set back,
    /// a dead holder's lock would otherwise stand until the clock caught up.
    /// </summary>
    private static bool IsStale(DateTime changed) => (DateTime.UtcNow - changed).Duration() > Stale;

    /// <summary>Whether the file is stale; null when it is not there.</summary>
    private static bool? AgeIsStale(string at)
    {
        var info = new FileInfo(at);
        return info.Exists ? IsStale(info.LastWriteTimeUtc) : null;
    }

    /// <summary>
    /// Take the lock file out of the way if a dead holder left it. True when
    /// the lock may be free now and is worth trying at once.
    /// </summary>
    /// <remarks>
    /// Deleting a lock that looks stale is not enough: of two waiters that
    /// both saw it stale, the second would delete the lock the first had made
    /// in its place a moment before. So the look and the delete are done by
    /// one waiter at a time, the one that could create the takeover file
    /// beside the lock, and it looks again once it has that.
    /// </remarks>
    private static bool ClearIfStale(string at, ILogger? logger)
    {
        bool? stale;
        try
        {
            stale = AgeIsStale(at);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            // Can't tell its age: wait it out.
            return false;
        }
        // Not there: released since the try that found it.
        if (stale is not true) return stale is null;
        var takeover = $"{at}.takeover";
        try
        {
            Create(takeover, OwnerLine(), logger);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            // Another waiter is at it. Unless it died there: its takeover
            // file is then as old as a dead lock, and goes. (Any other
            // failure here, in the folder where creating the lock just found
            // a file, is not expected; the wait running out says what
            // follows.)
            try
            {
                if (AgeIsStale(takeover) is true)
                {
                    File.Delete(takeover);
                    Warn(logger,
                        $"The file {takeover} was over {Stale.TotalSeconds:0} s old: a writer " +
                        "stopped in the middle of taking over a dead config lock. It is deleted");
                }
            }
            catch (Exception gone) when (gone is IOException or UnauthorizedAccessException)
            {
                Warn(logger,
                    $"Could not delete {takeover}, left by a writer that stopped in the middle " +
                    $"of taking over a dead config lock ({gone.Message}). Until it is deleted " +
                    "the dead lock stands, and writers go ahead without the lock after waiting " +
                    $"{Wait.TotalSeconds:0} s");
            }
            return false;
        }
        try
        {
            // The second look, now that no other waiter can be between its
            // own look and its delete.
            stale = AgeIsStale(at);
            // Fresh: another waiter took it over and holds it now.
            if (stale is not true) return stale is null;
            var owner = "";
            try
            {
                owner = Encoding.UTF8.GetString(File.ReadAllBytes(at)).Trim();
                if (owner.Length > 80) owner = owner[..80];
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                // Only for the log line.
            }
            File.Delete(at);
            Warn(logger,
                $"The config lock file {at} was over {Stale.TotalSeconds:0} s old: its holder " +
                $"({owner}) stopped without releasing it. It is taken over");
            return true;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            // Windows refuses while someone has it open; the next try sees.
            return false;
        }
        finally
        {
            try
            {
                File.Delete(takeover);
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                Warn(logger,
                    $"Could not delete {takeover} after taking over a dead config lock " +
                    $"({e.Message}). Other writers delete it once it is {Stale.TotalSeconds:0} s " +
                    "old; until then a dead lock is not taken over");
            }
        }
    }

    /// <summary>One wait for the lock: the tries share its clock and line.</summary>
    private sealed class Taking
    {
        private readonly string _config;
        private readonly string _at;
        private readonly byte[] _line = OwnerLine();
        private readonly ILogger? _logger;
        private readonly Stopwatch _waited = Stopwatch.StartNew();
        private int _refusedWithNoFile;

        internal Taking(string config, ILogger? logger)
        {
            _config = config;
            _at = LockPath(config);
            _logger = logger;
        }

        /// <summary>
        /// One try. The lock when the wait is over (held or not); else null,
        /// with <paramref name="again"/> saying whether to try at once.
        /// </summary>
        internal ConfigFileLock? Attempt(out bool again)
        {
            again = false;
            try
            {
                Create(_at, _line, _logger);
                return new ConfigFileLock(_at, _line, _logger);
            }
            catch (UnauthorizedAccessException) when (OperatingSystem.IsWindows())
            {
                // Windows says this of a file that is being deleted: wait.
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                // .NET has no error type of its own for "it exists": go by
                // the system's code, and look. No file there may be a release
                // in that instant, which is worth another try; several times
                // running it is some other failure.
                var plain = e.GetType() == typeof(IOException);
                var exists = plain && (SaysExists(e) || File.Exists(_at));
                var retry = !exists && plain && _refusedWithNoFile < 3;
                if (!exists && !retry)
                {
                    Warn(_logger,
                        $"Could not create the lock file {_at} for the config file {_config} " +
                        $"({e.Message}). The config is changed without it; if homeCore saves this " +
                        "plugin's settings at the same moment, one of the two changes can be lost. " +
                        "Check that the folder exists and can be written");
                    return new ConfigFileLock(null, _line, _logger);
                }
                _refusedWithNoFile = exists ? 0 : _refusedWithNoFile + 1;
                if (retry)
                {
                    again = true;
                    return null;
                }
            }
            if (_waited.Elapsed >= Wait)
            {
                Warn(_logger,
                    $"The config file {_config} has been locked by another writer (homeCore, or " +
                    $"this plugin) for over {Wait.TotalSeconds:0} s, far longer than an edit takes. " +
                    "The config is changed without the lock; if that writer is still at work, one " +
                    "of the two changes can be lost. A lock left by a writer that died is taken " +
                    $"over once it is {Stale.TotalSeconds:0} s old");
                return new ConfigFileLock(null, _line, _logger);
            }
            again = ClearIfStale(_at, _logger);
            return null;
        }
    }
}

/// <summary>
/// Held from reading the config file to writing it back. Disposing it lets
/// the next one in. From <see cref="ConfigFile.Lock"/>.
/// </summary>
public sealed class ConfigFileLock : IDisposable
{
    private string? _at;
    private readonly byte[] _line;
    private readonly ILogger? _logger;

    internal ConfigFileLock(string? at, byte[] line, ILogger? logger)
    {
        _at = at;
        _line = line;
        _logger = logger;
    }

    /// <summary>
    /// Whether the lock was taken. False after the logged fallback: the edit
    /// goes ahead unguarded.
    /// </summary>
    public bool Held => _at is not null;

    /// <summary>
    /// Whether the lock file still holds this holder's line. It does not
    /// after a waiter took the lock over as stale: the file is then someone
    /// else's (or gone) and must be left alone.
    /// </summary>
    private bool StillOwn(string at, string doing)
    {
        var stale = ConfigFile.Stale.TotalSeconds;
        byte[] found;
        try
        {
            found = File.ReadAllBytes(at);
        }
        catch (FileNotFoundException)
        {
            ConfigFile.Warn(_logger,
                $"The config lock file {at} is gone before it was {doing}: it was taken over " +
                $"as left behind (this holder had it for over {stale:0} s) or deleted by hand. " +
                "If another writer changed the config meanwhile, one of the two changes was lost");
            return false;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            ConfigFile.Warn(_logger,
                $"Could not read the config lock file {at} to check it is still this writer's " +
                $"({e.Message}), so it is not {doing}. Other writers take it over once it is " +
                $"{stale:0} s old");
            return false;
        }
        if (!found.AsSpan().SequenceEqual(_line))
        {
            ConfigFile.Warn(_logger,
                $"The config lock file {at} is another writer's now: this one held it for over " +
                $"{stale:0} s and it was taken over as left behind. It is not {doing}; if both " +
                "wrote the config, one of the two changes was lost");
            return false;
        }
        return true;
    }

    /// <summary>
    /// Say the holder is still at work, by setting the lock file's time to
    /// now. An edit needs none of this; call it at least every 5 s from work
    /// that could hold the lock for seconds, or a waiter takes the lock for
    /// one left by a dead process. False (logged) when the lock is not held
    /// any more.
    /// </summary>
    public bool Refresh()
    {
        var at = _at;
        if (at is null || !StillOwn(at, "refreshed")) return false;
        try
        {
            File.SetLastWriteTimeUtc(at, DateTime.UtcNow);
            return true;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            ConfigFile.Warn(_logger,
                $"Could not refresh the config lock file {at} ({e.Message}). If this edit runs " +
                $"for more than {ConfigFile.Stale.TotalSeconds:0} s in all, another writer takes " +
                "the lock as left behind and one of the two changes can be lost");
            return false;
        }
    }

    /// <summary>Let the next one in. Safe to call twice.</summary>
    public void Dispose()
    {
        var at = Interlocked.Exchange(ref _at, null);
        if (at is null || !StillOwn(at, "released")) return;
        // On Windows a file someone has open (a waiter looking at it) can't
        // be deleted for that moment.
        for (var tries = 0; ; tries++)
        {
            try
            {
                File.Delete(at);
                return;
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                if (OperatingSystem.IsWindows() && tries < 5)
                {
                    Thread.Sleep(ConfigFile.Pause());
                    continue;
                }
                ConfigFile.Warn(_logger,
                    $"Could not delete the config lock file {at} ({e.Message}). Other writers " +
                    $"wait {ConfigFile.Wait.TotalSeconds:0} s and go ahead without the lock until " +
                    $"it is {ConfigFile.Stale.TotalSeconds:0} s old, then take it over; it can be " +
                    "deleted by hand");
                return;
            }
        }
    }
}
