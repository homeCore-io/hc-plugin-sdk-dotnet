using System.Reflection;
using System.Text.Json.Nodes;
using HomeCore.PluginSdk;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// A heartbeat soon after the set of registered devices changes, so
/// homeCore's count of the plugin's devices does not wait for the next
/// regular beat.
/// </summary>
public class DeviceHeartbeatTests
{
    private static readonly TimeSpan Quiet = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan MaxWait = TimeSpan.FromMilliseconds(400);

    /// <summary>
    /// Management on and no heartbeat loop: every heartbeat seen is an extra
    /// one. The two waits are shortened.
    /// </summary>
    private static (PluginClient, List<string>) Client(bool management = true)
    {
        var said = new List<string>();
        var c = new PluginClient(new PluginOptions { PluginId = "plugin.devbeat" })
        {
            DeviceChangeQuiet = Quiet,
            DeviceChangeMaxWait = MaxWait,
        };
        c.PublishSink = (t, p, r) =>
        {
            lock (said) said.Add($"{t} {p}");
            return Task.CompletedTask;
        };
        if (management)
            typeof(PluginClient).GetField("_mgmt", BindingFlags.Instance | BindingFlags.NonPublic)!
                .SetValue(c, new ManagementOptions());
        return (c, said);
    }

    private static List<JsonObject> Beats(List<string> said)
    {
        lock (said)
            return said
                .Where(s => s.StartsWith("homecore/plugins/plugin.devbeat/heartbeat ", StringComparison.Ordinal))
                .Select(s => JsonNode.Parse(s[(s.IndexOf(' ') + 1)..])!.AsObject())
                .ToList();
    }

    private static async Task<List<JsonObject>> WaitForBeats(List<string> said, int count)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (Beats(said).Count < count && DateTime.UtcNow < deadline)
            await Task.Delay(10);
        return Beats(said);
    }

    private static Task Register(PluginClient c, string id) =>
        c.RegisterDeviceAsync(id, "Lamp", new { });

    [Fact]
    public async Task ABurstOfRegistrationsSendsOneHeartbeatWithTheNewCount()
    {
        var (c, said) = Client();
        await using var _ = c;
        for (var i = 0; i < 60; i++)
            await Register(c, $"devbeat.d{i}");
        Assert.Empty(Beats(said)); // not before the quiet time is over
        var beats = await WaitForBeats(said, 1);
        Assert.Single(beats);
        Assert.Equal(60, beats[0]["device_count"]!.GetValue<int>());
        await Task.Delay(MaxWait + Quiet + Quiet);
        Assert.Single(Beats(said));
    }

    [Fact]
    public async Task ChangesThatKeepComingAreReportedByTheLongestWait()
    {
        var (c, said) = Client();
        await using var _ = c;
        var started = DateTime.UtcNow;
        // A change more often than the quiet time never leaves a quiet moment.
        for (var i = 0; Beats(said).Count == 0 && DateTime.UtcNow - started < TimeSpan.FromSeconds(5); i++)
        {
            await Register(c, $"devbeat.k{i}");
            await Task.Delay(Quiet / 4);
        }
        var took = DateTime.UtcNow - started;
        Assert.NotEmpty(Beats(said));
        Assert.InRange(took, MaxWait * 0.9, MaxWait + TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task RegisteringAKnownDeviceAgainSendsNothingExtra()
    {
        var (c, said) = Client();
        await using var _ = c;
        await Register(c, "devbeat.a");
        Assert.Single(await WaitForBeats(said, 1));
        await Register(c, "devbeat.a");
        Assert.False(c.DeviceBeatPending);
        await Task.Delay(MaxWait + Quiet + Quiet);
        Assert.Single(Beats(said));
    }

    [Fact]
    public async Task RemovingADeviceSendsOneHeartbeatWithTheNewCount()
    {
        var (c, said) = Client();
        await using var _ = c;
        await Register(c, "devbeat.a");
        await Register(c, "devbeat.b");
        Assert.Equal(2, (await WaitForBeats(said, 1))[^1]["device_count"]!.GetValue<int>());
        await c.UnregisterDeviceAsync("devbeat.a");
        var beats = await WaitForBeats(said, 2);
        Assert.Equal(2, beats.Count);
        Assert.Equal(1, beats[^1]["device_count"]!.GetValue<int>());
        // Removing one that is not there is no change.
        await c.UnregisterDeviceAsync("devbeat.a");
        Assert.False(c.DeviceBeatPending);
    }

    [Fact]
    public async Task NothingIsSentAfterStop()
    {
        var (c, said) = Client();
        await using var _ = c;
        await Register(c, "devbeat.a");
        Assert.True(c.DeviceBeatPending);
        await c.StopAsync();
        Assert.False(c.DeviceBeatPending);
        string last;
        lock (said) last = said[^1];
        Assert.StartsWith("homecore/plugins/plugin.devbeat/status offline", last);
        // A change made once stopped owes nothing either.
        await Register(c, "devbeat.b");
        Assert.False(c.DeviceBeatPending);
        await Task.Delay(MaxWait + Quiet + Quiet);
        // Only the one that says it is stopping.
        var only = Assert.Single(Beats(said));
        Assert.True(only["stopping"]!.GetValue<bool>());
    }

    // ── the stopping heartbeat ───────────────────────────────────────────

    [Fact]
    public async Task AStoppingPluginSendsOneLastHeartbeatBeforeItsOfflineAndNoneAfter()
    {
        var (c, said) = Client();
        await using var _ = c;
        await Register(c, "devbeat.a");
        await c.PublishHeartbeatAsync(); // an ordinary beat
        Assert.Null(Assert.Single(Beats(said))["stopping"]);

        await c.StopAsync();
        List<string> topics;
        lock (said) topics = said.Select(s => s[..s.IndexOf(' ')]).ToList();
        Assert.Equal(new[]
        {
            "homecore/plugins/plugin.devbeat/heartbeat",
            "homecore/devices/devbeat/a/availability",
            "homecore/plugins/plugin.devbeat/status",
        }, topics.TakeLast(3));
        var beats = Beats(said);
        Assert.Equal(2, beats.Count);
        Assert.True(beats[1]["stopping"]!.GetValue<bool>());
        Assert.Equal(1, beats[1]["device_count"]!.GetValue<int>());
        Assert.Equal(ConnectionHealth.InstanceId, beats[1]["instance_id"]!.GetValue<string>());
        Assert.Equal(Environment.ProcessId, beats[1]["pid"]!.GetValue<int>());

        // Nothing follows it: not a regular beat, a notice's or a device's.
        await c.PublishHeartbeatAsync();
        c.Notices.Raise(PluginNotice.Error("d", "m"));
        await Register(c, "devbeat.b");
        await c.StopAsync(); // a second stop says nothing again
        await Task.Delay(MaxWait + Quiet + Quiet);
        Assert.Equal(2, Beats(said).Count);
    }

    [Fact]
    public async Task AHeartbeatBeingSentWhenStopBeginsGoesOutBeforeTheStoppingOne()
    {
        var (c, said) = Client();
        await using var _ = c;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = true;
        c.PublishSink = async (t, p, r) =>
        {
            if (t.EndsWith("/heartbeat", StringComparison.Ordinal) && first)
            {
                first = false;
                entered.SetResult();
                await release.Task;
            }
            lock (said) said.Add($"{t} {p}");
        };
        var beating = c.PublishHeartbeatAsync();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var stopping = c.StopAsync();
        await Task.Delay(50);
        release.SetResult();
        await beating.WaitAsync(TimeSpan.FromSeconds(5));
        await stopping.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new bool?[] { null, true },
            Beats(said).Select(b => b["stopping"]?.GetValue<bool>()).ToArray());
        string last;
        lock (said) last = said[^1];
        Assert.StartsWith("homecore/plugins/plugin.devbeat/status offline", last);
    }

    [Fact]
    public async Task AStoppingHeartbeatThatCannotBeSentDoesNotStopTheStop()
    {
        var (c, said) = Client();
        await using var _ = c;
        c.PublishSink = (t, p, r) =>
        {
            if (t.EndsWith("/heartbeat", StringComparison.Ordinal))
                throw new InvalidOperationException("no room");
            lock (said) said.Add($"{t} {p}");
            return Task.CompletedTask;
        };
        await c.StopAsync().WaitAsync(TimeSpan.FromSeconds(2));
        string last;
        lock (said) last = said[^1];
        Assert.StartsWith("homecore/plugins/plugin.devbeat/status offline", last);

        // One the broker never takes is not waited for past its limit.
        var (hangs, said2) = Client();
        await using var __ = hangs;
        hangs.PublishSink = (t, p, r) =>
        {
            if (t.EndsWith("/heartbeat", StringComparison.Ordinal))
                return Task.Delay(Timeout.Infinite);
            lock (said2) said2.Add($"{t} {p}");
            return Task.CompletedTask;
        };
        var t0 = DateTime.UtcNow;
        await hangs.StopAsync().WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(DateTime.UtcNow - t0 < TimeSpan.FromMilliseconds(1000));
        lock (said2) last = said2[^1];
        Assert.StartsWith("homecore/plugins/plugin.devbeat/status offline", last);
    }

    [Fact]
    public async Task APluginWithoutManagementSendsNoStoppingHeartbeat()
    {
        var (c, said) = Client(management: false);
        await using var _ = c;
        await c.StopAsync();
        Assert.Empty(Beats(said));
    }

    [Fact]
    public async Task NothingIsOwedBeforeManagementIsOn()
    {
        var (c, said) = Client(management: false);
        await using var _ = c;
        await Register(c, "devbeat.a");
        Assert.False(c.DeviceBeatPending);
    }

    [Fact]
    public async Task DisposingDropsTheOwedHeartbeat()
    {
        var (c, said) = Client();
        await Register(c, "devbeat.a");
        await c.DisposeAsync();
        Assert.False(c.DeviceBeatPending);
        // After disposal a change is taken without a timer to arm.
        await Register(c, "devbeat.b");
        await Task.Delay(Quiet + Quiet);
        Assert.Empty(Beats(said));
    }
}
