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
