using System.Diagnostics;
using System.Text;
using System.Text.RegularExpressions;
using HomeCore.PluginSdk;
using Microsoft.Extensions.Logging;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

// The lock a plugin and homeCore share on the plugin's config file, and the
// write that goes with it.
//
// homeCore and a plugin each read the config, changed it and wrote it whole;
// at the same moment, one change was lost. The lock is a file every language
// can make (homeCore's docs/plugin-development.md, §6). The name and the line
// pinned here are pinned the same way in homeCore and in the other SDKs.
public class ConfigFileTests : IDisposable
{
    private readonly string _dir;
    private readonly string _path;
    private readonly Warnings _log = new();

    public ConfigFileTests()
    {
        _dir = Path.Combine(Path.GetTempPath(), "hcsdk-cfg-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_dir);
        _path = Path.Combine(_dir, "config.toml");
    }

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private sealed class Warnings : ILogger
    {
        private readonly List<string> _lines = new();

        public string Text
        {
            get { lock (_lines) return string.Join("\n", _lines); }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel level) => true;

        public void Log<TState>(
            LogLevel level, EventId id, TState state, Exception? e, Func<TState, Exception?, string> format)
        {
            lock (_lines) _lines.Add(format(state, e));
        }
    }

    private string[] Names() =>
        Directory.GetFileSystemEntries(_dir).Select(p => Path.GetFileName(p)!).Order(StringComparer.Ordinal).ToArray();

    /// Take the lock by the spec's steps, with none of the SDK's code.
    private void TakeByHand(string line)
    {
        using var file = new FileStream(ConfigFile.LockPath(_path), FileMode.CreateNew, FileAccess.Write);
        file.Write(Encoding.UTF8.GetBytes(line));
    }

    /// Make the lock file look last changed that long ago (ahead when negative).
    private void DateLock(double secondsAgo) =>
        File.SetLastWriteTimeUtc(ConfigFile.LockPath(_path), DateTime.UtcNow.AddSeconds(-secondsAgo));

    [Fact]
    public void TheLockFileIsTheOneHomeCoreUses()
    {
        Assert.Equal(
            "/srv/hc/config/plugins/.thermostat.toml.lock".Replace('/', Path.DirectorySeparatorChar),
            ConfigFile.LockPath("/srv/hc/config/plugins/thermostat.toml".Replace('/', Path.DirectorySeparatorChar)));
        Assert.Equal(".config.toml.lock", ConfigFile.LockPath("config.toml"));
        Assert.Equal(TimeSpan.FromSeconds(2), ConfigFile.Wait);
        Assert.Equal(TimeSpan.FromMilliseconds(5), ConfigFile.Retry);
        Assert.Equal(TimeSpan.FromMilliseconds(10), ConfigFile.RetrySpread);
        Assert.Equal(TimeSpan.FromSeconds(10), ConfigFile.Stale);
    }

    [Fact]
    public void TheLockIsAFileWithTheHoldersLineDeletedOnRelease()
    {
        var held = ConfigFile.Lock(_path, _log);
        Assert.True(held.Held);
        var line = File.ReadAllText(ConfigFile.LockPath(_path));
        Assert.Matches(
            new Regex($"^pid={Environment.ProcessId} at_ms=[0-9]{{13}} id=[0-9a-f]{{16}}\n$"), line);
        if (!OperatingSystem.IsWindows())
        {
            Assert.Equal(
                UnixFileMode.UserRead | UnixFileMode.UserWrite,
                File.GetUnixFileMode(ConfigFile.LockPath(_path)));
        }
        held.Dispose();
        Assert.Empty(Names());
        Assert.False(held.Held);
        held.Dispose(); // a second release is nothing
        Assert.Equal("", _log.Text);
    }

    [Fact]
    public async Task AnEditWaitsForTheOneHomeCoreIsMaking()
    {
        File.WriteAllText(_path, "level = \"info\"\nsetpoint = 20\n");
        TakeByHand("pid=1 at_ms=1 id=00000000000000aa\n");
        var coreRead = File.ReadAllText(_path);

        var plugin = Task.Run(async () =>
        {
            using var held = await ConfigFile.LockAsync(_path, _log);
            Assert.True(held.Held);
            ConfigFile.Write(_path, File.ReadAllText(_path).Replace("setpoint = 20", "setpoint = 22"));
        });
        await Task.Delay(200);
        Assert.False(plugin.IsCompleted, "the edit did not wait for the lock");
        File.WriteAllText(_path, coreRead.Replace("info", "debug"));
        File.Delete(ConfigFile.LockPath(_path));
        await plugin;

        var text = File.ReadAllText(_path);
        Assert.Contains("level = \"debug\"", text);
        Assert.Contains("setpoint = 22", text);
    }

    // Few of them: each write is synced to disk, and on a busy disk a long
    // queue of them outlasts the two-second wait.
    [Fact]
    public void EditsMadeAtOnceAllLand()
    {
        File.WriteAllText(_path, "");
        var threads = Enumerable.Range(0, 6).Select(n => new Thread(() =>
        {
            using var held = ConfigFile.Lock(_path, _log);
            ConfigFile.Write(_path, File.ReadAllText(_path) + $"k{n} = true\n");
        })).ToList();
        threads.ForEach(t => t.Start());
        threads.ForEach(t => t.Join());
        var text = File.ReadAllText(_path);
        for (var n = 0; n < 6; n++) Assert.Contains($"k{n} = true\n", text);
        Assert.Equal(new[] { "config.toml" }, Names());
        Assert.Equal("", _log.Text);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ALockHeldTooLongIsGivenUpOn(bool async)
    {
        var stuck = ConfigFile.Lock(_path, _log);
        var line = File.ReadAllText(ConfigFile.LockPath(_path));
        var waited = Stopwatch.StartNew();
        var second = async ? await ConfigFile.LockAsync(_path, _log) : ConfigFile.Lock(_path, _log);
        Assert.False(second.Held);
        Assert.InRange(waited.Elapsed, ConfigFile.Wait, ConfigFile.Wait + TimeSpan.FromSeconds(2));
        Assert.Contains("without the lock", _log.Text);
        second.Dispose();
        Assert.Equal(line, File.ReadAllText(ConfigFile.LockPath(_path)));
        stuck.Dispose();
        Assert.False(File.Exists(ConfigFile.LockPath(_path)));
    }

    [Fact]
    public async Task AWaitCanBeCancelled()
    {
        using var stuck = ConfigFile.Lock(_path, _log);
        using var cancel = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => ConfigFile.LockAsync(_path, _log, cancel.Token));
        Assert.True(stuck.Held);
    }

    [Fact]
    public void ALockLeftByADeadHolderIsTakenOver()
    {
        TakeByHand("pid=999999 at_ms=1 id=00000000000000bb\n");
        DateLock(11);
        var waited = Stopwatch.StartNew();
        var held = ConfigFile.Lock(_path, _log);
        Assert.True(held.Held);
        Assert.True(waited.Elapsed < TimeSpan.FromSeconds(1));
        Assert.Contains("pid=999999", _log.Text);
        Assert.Equal(new[] { ".config.toml.lock" }, Names());
        held.Dispose();
        Assert.Empty(Names());
    }

    [Fact]
    public void ALockDatedFarAheadIsStaleAndARecentOneIsNot()
    {
        TakeByHand("pid=999999 at_ms=1 id=00000000000000cc\n");
        DateLock(-60);
        using (var held = ConfigFile.Lock(_path, _log)) Assert.True(held.Held);

        TakeByHand("pid=999999 at_ms=1 id=00000000000000dd\n");
        DateLock(5);
        Assert.False(ConfigFile.Lock(_path, _log).Held);
        DateLock(-5);
        Assert.False(ConfigFile.Lock(_path, _log).Held);
    }

    [Fact]
    public void WaitersAtADeadLockTakeItOneAtATime()
    {
        File.WriteAllText(_path, "");
        TakeByHand("pid=999999 at_ms=1 id=00000000000000ee\n");
        DateLock(60);
        var unheld = 0;
        var threads = Enumerable.Range(0, 6).Select(n => new Thread(() =>
        {
            using var held = ConfigFile.Lock(_path, _log);
            if (!held.Held) Interlocked.Increment(ref unheld);
            ConfigFile.Write(_path, File.ReadAllText(_path) + $"k{n} = true\n");
        })).ToList();
        threads.ForEach(t => t.Start());
        threads.ForEach(t => t.Join());
        Assert.Equal(0, unheld);
        var text = File.ReadAllText(_path);
        for (var n = 0; n < 6; n++) Assert.Contains($"k{n} = true\n", text);
        Assert.Equal(new[] { "config.toml" }, Names());
    }

    // Of several waiters that all saw a dead lock, the second used to take
    // away the lock the first had just made in its place. Only the waiter
    // that could create the takeover file may delete a dead lock: while
    // another's is there the dead lock stands, and one left by a waiter that
    // died itself is cleared away with it.
    [Fact]
    public void ADeadLockIsTakenOverByWhoeverHasTheTakeoverFile()
    {
        var takeover = Path.Combine(_dir, ".config.toml.lock.takeover");
        TakeByHand("pid=999999 at_ms=1 id=00000000000000ff\n");
        DateLock(11);
        File.WriteAllText(takeover, "pid=999998 at_ms=1 id=00000000000000fe\n");
        Assert.False(ConfigFile.Lock(_path, _log).Held);
        Assert.Equal(
            "pid=999999 at_ms=1 id=00000000000000ff\n", File.ReadAllText(ConfigFile.LockPath(_path)));

        DateLock(11);
        File.SetLastWriteTimeUtc(takeover, DateTime.UtcNow.AddSeconds(-11));
        var waited = Stopwatch.StartNew();
        var held = ConfigFile.Lock(_path, _log);
        Assert.True(held.Held);
        Assert.True(waited.Elapsed < TimeSpan.FromSeconds(1));
        Assert.False(File.Exists(takeover));
        held.Dispose();
        Assert.Empty(Names());
    }

    [Fact]
    public void AHolderThatLostItsLockLeavesTheNewHoldersAlone()
    {
        var slow = ConfigFile.Lock(_path, _log);
        DateLock(11);
        var next = ConfigFile.Lock(_path, _log);
        Assert.True(next.Held);
        var line = File.ReadAllText(ConfigFile.LockPath(_path));
        Assert.False(slow.Refresh());
        slow.Dispose();
        Assert.Equal(line, File.ReadAllText(ConfigFile.LockPath(_path)));
        Assert.Contains("another writer's now", _log.Text);
        next.Dispose();
        Assert.False(File.Exists(ConfigFile.LockPath(_path)));
    }

    [Fact]
    public void ARefreshedLockIsNotTakenOver()
    {
        using var slow = ConfigFile.Lock(_path, _log);
        DateLock(11);
        Assert.True(slow.Refresh());
        var age = DateTime.UtcNow - File.GetLastWriteTimeUtc(ConfigFile.LockPath(_path));
        Assert.True(age.Duration() < TimeSpan.FromSeconds(5), age.ToString());
    }

    [Fact]
    public void ALockThatCantBeMadeIsGivenUpOnAtOnce()
    {
        var path = Path.Combine(_dir, "no-such-folder", "config.toml");
        var waited = Stopwatch.StartNew();
        Assert.False(ConfigFile.Lock(path, _log).Held);
        Assert.True(waited.Elapsed < TimeSpan.FromMilliseconds(500));
        Assert.Contains("Could not create the lock file", _log.Text);
    }

    [Fact]
    public void AWriteKeepsTheFilesPermissionsAndANewFileIsPrivate()
    {
        if (OperatingSystem.IsWindows()) return; // file modes are a Unix matter
        var fresh = Path.Combine(_dir, "new.toml");
        ConfigFile.Write(fresh, "a = 1\n");
        Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(fresh));
        Assert.Equal("a = 1\n"u8.ToArray(), File.ReadAllBytes(fresh));
        var kept = Path.Combine(_dir, "kept.toml");
        File.WriteAllText(kept, "x");
        var mode = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.GroupRead;
        File.SetUnixFileMode(kept, mode);
        ConfigFile.Write(kept, "y"u8);
        Assert.Equal(mode, File.GetUnixFileMode(kept));
        Assert.Equal("y", File.ReadAllText(kept));
        Assert.Equal(new[] { "kept.toml", "new.toml" }, Names());
    }

    [Fact]
    public void AWriteThatFailsLeavesTheOldFileAndNothingBesideIt()
    {
        File.WriteAllText(_path, "old");
        Directory.CreateDirectory(Path.Combine(_dir, "taken"));
        Assert.ThrowsAny<Exception>(() => ConfigFile.Write(Path.Combine(_dir, "taken"), "x"));
        Assert.ThrowsAny<IOException>(
            () => ConfigFile.Write(Path.Combine(_dir, "no-such-folder", "config.toml"), "x"));
        Assert.Equal("old", File.ReadAllText(_path));
        Assert.Equal(new[] { "config.toml", "taken" }, Names());
    }

    // The lock taken by the spec's steps alone, in Python, with nothing but
    // its standard library: holds it, says so, then counts up in the file
    // under it.
    private const string PythonPeer = """
import os, sys, time
cfg, n = sys.argv[1], int(sys.argv[2])
d, b = os.path.split(cfg)
lock = os.path.join(d, "." + b + ".lock")
def take():
    while True:
        try:
            fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            break
        except FileExistsError:
            time.sleep(0.01)
    os.write(fd, b"pid=%d at_ms=%d id=%016x\n" % (os.getpid(), int(time.time() * 1000), 7))
    os.close(fd)
take()
print("held", flush=True)
time.sleep(0.4)
os.unlink(lock)
for _ in range(n):
    take()
    with open(cfg) as f:
        v = int(f.read().strip() or 0)
    with open(cfg + ".peer", "w") as f:
        f.write(str(v + 1))
    os.replace(cfg + ".peer", cfg)
    os.unlink(lock)
    time.sleep(0.003)
""";

    private static Process? StartPython(string path)
    {
        foreach (var exe in new[] { "python3", "python" })
        {
            var start = new ProcessStartInfo(exe) { RedirectStandardOutput = true, UseShellExecute = false };
            start.ArgumentList.Add("-c");
            start.ArgumentList.Add(PythonPeer);
            start.ArgumentList.Add(path);
            start.ArgumentList.Add("40");
            try
            {
                return Process.Start(start);
            }
            catch (System.ComponentModel.Win32Exception)
            {
                // Not on this machine under that name.
            }
        }
        return null;
    }

    // The lock has to hold between processes and between languages: this side
    // waits while a Python process holds it, and then both count up in one
    // file, each under the lock; no count is lost.
    [Fact]
    public async Task AnotherProcessInAnotherLanguageSharesTheLock()
    {
        var path = Path.Combine(_dir, "count.toml");
        File.WriteAllText(path, "0");
        using var peer = StartPython(path);
        if (peer is null)
        {
            Console.Error.WriteLine("SKIPPED: no python on this machine to take the lock from");
            return;
        }
        try
        {
            Assert.Equal("held", (await peer.StandardOutput.ReadLineAsync())?.Trim());
            var waited = Stopwatch.StartNew();
            using (var first = await ConfigFile.LockAsync(path, _log))
            {
                Assert.True(first.Held);
                Assert.True(waited.Elapsed >= TimeSpan.FromMilliseconds(150), waited.Elapsed.ToString());
            }
            for (var i = 0; i < 40; i++)
            {
                using (var held = i % 2 == 0 ? ConfigFile.Lock(path, _log) : await ConfigFile.LockAsync(path, _log))
                {
                    Assert.True(held.Held);
                    ConfigFile.Write(path, (int.Parse(File.ReadAllText(path).Trim()) + 1).ToString());
                }
                await Task.Delay(3);
            }
            await peer.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(30));
            Assert.Equal(0, peer.ExitCode);
        }
        finally
        {
            if (!peer.HasExited) peer.Kill();
        }
        Assert.Equal("80", File.ReadAllText(path).Trim());
        Assert.Equal("", _log.Text);
    }
}
