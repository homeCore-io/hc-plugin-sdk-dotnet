using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using HomeCore.PluginSdk;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Packets;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// Device ids with an instance, and their topics. The vectors are core's
/// (hc-types <c>device_id.rs</c>), so every SDK reads and builds the same.
/// </summary>
public class DeviceIdsTests
{
    // ── the helpers ──────────────────────────────────────────────────────

    [Fact]
    public void APluginIdNamesItsInstance()
    {
        Assert.Equal("hue", DeviceIds.InstanceOf("plugin.hue"));
        Assert.Equal("hue-2", DeviceIds.InstanceOf("plugin.hue-2"));
        Assert.Equal("core", DeviceIds.InstanceOf("core.glue"));
        Assert.Equal("core", DeviceIds.InstanceOf("core.mode"));
        Assert.Equal("hue", DeviceIds.InstanceOf("hue"));
        // A plugin is never core: plugin.core names no instance, as core has it.
        Assert.Equal("plugin.core", DeviceIds.InstanceOf("plugin.core"));
    }

    [Fact]
    public void IdsAreSafeEverywhereAsTheyAre()
    {
        Assert.Equal(("hue", "001788_light_a"), DeviceIds.Split("hue.001788_light_a"));
        Assert.Equal(("lutron", "10"), DeviceIds.Split("lutron.10"));
        Assert.Equal(("hue-2", "x"), DeviceIds.Split("hue-2.x"));
        foreach (var bad in new[]
        {
            "hue", "hue.", ".x", "Hue.x", "hue.X", "hue.a/b", "hue.a+b", "hue.a#", "hue.a b",
            "2hue.x", "hue._x",
        })
        {
            Assert.True(DeviceIds.Split(bad) is null, bad);
        }
        Assert.True(DeviceIds.ValidLocalId(new string('a', DeviceIds.LocalIdMax)));
        Assert.False(DeviceIds.ValidLocalId(new string('a', DeviceIds.LocalIdMax + 1)));
    }

    private static (string, string)? Parse(string topic) =>
        DeviceIds.ParseDeviceTopic(topic) is { } t ? (t.DeviceId, t.Kind) : null;

    [Theory]
    [InlineData("homecore/devices/hue/x/state", "hue.x", "state")]
    [InlineData("homecore/devices/hue/x/state/partial", "hue.x", "state/partial")]
    [InlineData("homecore/devices/hue/x/cmd/result", "hue.x", "cmd/result")]
    // A local id that is also a kind's name.
    [InlineData("homecore/devices/hue/state/state", "hue.state", "state")]
    [InlineData("homecore/devices/hue/cmd/cmd/result", "hue.cmd", "cmd/result")]
    public void ADeviceTopicReadsBack(string topic, string id, string kind) =>
        Assert.Equal((id, kind), Parse(topic));

    [Theory]
    // No instance: a device topic always has one.
    [InlineData("homecore/devices/hue_x/cmd")]
    [InlineData("homecore/devices/hue_x/state/partial")]
    [InlineData("homecore/devices/hue.x/cmd")]
    [InlineData("homecore/devices/state")]
    [InlineData("homecore/devices//state")]
    [InlineData("homecore/devices/+/state")]
    [InlineData("homecore/devices/hue/+/cmd")]
    [InlineData("homecore/devices/#")]
    [InlineData("homecore/devices/Hue/x/state")]
    [InlineData("homecore/devices/hue/X/state")]
    [InlineData("homecore/devices/a/b/c/state")]
    [InlineData("homecore/devices/hue_x/whatever")]
    [InlineData("homecore/plugins/hue/state")]
    public void AnythingElseIsNotADeviceTopic(string topic) => Assert.Null(Parse(topic));

    [Fact]
    public void ADeviceTopicIsBuiltInItsInstancesBranch()
    {
        Assert.Equal("homecore/devices/hue/x/cmd", DeviceIds.DeviceTopic("hue.x", "cmd"));
        foreach (var id in new[] { "hue.x", "lutron.10", "hue-2.a_b" })
        {
            foreach (var kind in DeviceIds.DeviceTopics)
            {
                var back = DeviceIds.ParseDeviceTopic(DeviceIds.DeviceTopic(id, kind));
                Assert.NotNull(back);
                Assert.Equal((id, kind), (back!.DeviceId, back.Kind));
            }
        }
    }

    [Theory]
    [InlineData("hue_x")]
    [InlineData("")]
    [InlineData("Hue.x")]
    [InlineData("hue.")]
    public void AnIdWithoutAnInstanceHasNoTopic(string id)
    {
        var e = Assert.Throws<ArgumentException>(() => DeviceIds.DeviceTopic(id, "cmd"));
        Assert.Contains("not a device id", e.Message);
    }

    [Fact]
    public void ALocalIdIsBuiltSafeFromParts()
    {
        Assert.Equal("bridge_1_light_00_17_88", DeviceIds.LocalId("Bridge 1", "light", "00:17:88"));
        Assert.Equal("rincon_000e58", DeviceIds.LocalId("RINCON_000E58", ""));
        Assert.Equal("a_b", DeviceIds.LocalId("  --a//b--  "));
        Assert.Equal("n", DeviceIds.LocalId("Ünï"));
        Assert.Null(DeviceIds.LocalId("", "  "));
        Assert.Null(DeviceIds.LocalId(new string('a', DeviceIds.LocalIdMax + 1)));
        // Never a culture's casing: the Turkish dotted I is Rust's "i" and a
        // combining dot, and the Kelvin sign a plain k.
        Assert.Equal("ai_b", DeviceIds.LocalId("AİB"));
        Assert.Equal("k", DeviceIds.LocalId("K"));
        Assert.Equal("a_b", DeviceIds.LocalId("a\U0001F600b"));

        Assert.Equal("hue.abc", DeviceIds.DeviceIdFor("plugin.hue", "abc"));
        Assert.Equal("hue-2.x", DeviceIds.DeviceIdFor("plugin.hue-2", "x"));
        Assert.Null(DeviceIds.DeviceIdFor("plugin.hue", "A b"));
        Assert.Null(DeviceIds.DeviceIdFor("plugin.Hue", "a"));
    }

    // ── the client ───────────────────────────────────────────────────────

    private static PluginClient Client(string id = "plugin.hue", ILogger? logger = null) =>
        new(new PluginOptions { PluginId = id }, logger);

    /// <summary>Keeps every message logged at warning or above.</summary>
    private sealed class Warnings : ILogger
    {
        public List<string> Said { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel level) => true;
        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? ex,
            Func<TState, Exception?, string> format)
        {
            if (level >= LogLevel.Warning) lock (Said) Said.Add(format(state, ex));
        }
    }

    [Fact]
    public void TheClientBuildsItsOwnDeviceIds()
    {
        var c = Client();
        Assert.Equal("hue.abc", c.DeviceId("abc"));
        Assert.Throws<ArgumentException>(() => c.DeviceId("A b"));
        Assert.Throws<ArgumentException>(() => c.DeviceId(new string('a', 65)));
        var local = Assert.Throws<ArgumentException>(() => c.DeviceId("A b"));
        Assert.Contains("not a valid local device id", local.Message);
    }

    [Fact]
    public void DeviceIdSaysWhenItIsThePluginIdThatNamesNoInstance()
    {
        var e = Assert.Throws<ArgumentException>(() => Client("plugin.core").DeviceId("abc"));
        Assert.Contains("plugin id \"plugin.core\" names no valid instance", e.Message);
    }

    /// <summary>Deliver a message the way the broker does.</summary>
    private static Task Deliver(PluginClient c, string topic, string json)
    {
        var msg = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(Encoding.UTF8.GetBytes(json))
            .Build();
        var args = new MqttApplicationMessageReceivedEventArgs(
            c.PluginId, msg, new MqttPublishPacket(), (_, _) => Task.CompletedTask);
        return (Task)typeof(PluginClient)
            .GetMethod("HandleMessageAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(c, new object[] { args })!;
    }

    [Fact]
    public async Task ABranchCommandReachesTheHandler()
    {
        var c = Client();
        var got = new List<(string, string)>();
        c.OnCommand += (id, payload) =>
        {
            got.Add((id, payload.GetRawText()));
            return Task.CompletedTask;
        };
        await c.SubscribeCommandsAsync(c.DeviceId("x"));

        await Deliver(c, "homecore/devices/hue/x/cmd", """{"on":true}""");
        await Deliver(c, "homecore/devices/other/z/cmd", """{"on":true}"""); // not ours

        Assert.Equal(new[] { ("hue.x", """{"on":true}""") }, got);
    }

    [Fact]
    public async Task AMessageOnAFlatTopicIsNotActedOnAndIsLogged()
    {
        var log = new Warnings();
        var c = Client(logger: log);
        var got = new List<string>();
        c.OnCommand += (id, _) => { got.Add(id); return Task.CompletedTask; };
        c.OnState = (id, _) => { got.Add(id); return Task.CompletedTask; };
        await c.SubscribeCommandsAsync(c.DeviceId("x"));

        await Deliver(c, "homecore/devices/hue.x/cmd", """{"on":true}""");
        await Deliver(c, "homecore/devices/hue_y/cmd", """{"on":false}""");
        await Deliver(c, "homecore/devices/sensor_hall/state", """{"temperature":20}""");

        Assert.Empty(got);
        foreach (var t in new[] { "hue.x/cmd", "hue_y/cmd", "sensor_hall/state" })
            Assert.Contains(log.Said, m => m.Contains($"homecore/devices/{t}"));
    }

    public static TheoryData<string, Func<PluginClient, string, Task>> Registrations => new()
    {
        { "RegisterDeviceAsync", (c, id) => c.RegisterDeviceAsync(id, "A", new { }) },
        { "RegisterDeviceTypedAsync", (c, id) => c.RegisterDeviceTypedAsync(id, "A", "light") },
        { "RegisterDeviceFullAsync", (c, id) => c.RegisterDeviceFullAsync(id, "A") },
        { "SubscribeCommandsAsync", (c, id) => c.SubscribeCommandsAsync(id) },
        { "SubscribeStateAsync", (c, id) => c.SubscribeStateAsync(id) },
    };

    [Theory]
    [MemberData(nameof(Registrations))]
    public async Task AnIdWithoutAnInstanceIsRefusedAtRegistration(
        string form, Func<PluginClient, string, Task> register)
    {
        var c = Client();
        var said = new List<string>();
        c.PublishSink = (t, _, _) => { said.Add(t); return Task.CompletedTask; };
        foreach (var bad in new[] { "hue_abc", "abc", "Hue.abc", "hue.A b" })
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(() => register(c, bad));
            Assert.Contains("not a device id", e.Message);
        }
        // Nothing went out, and none of them is counted as this plugin's.
        Assert.True(said.Count == 0, form);
        var report = await c.ReconcileDevicesAsync(Array.Empty<string>());
        Assert.Empty(report.StaleUnregistered);
    }

    [Fact]
    public async Task ASnapshotEntryThatIsNotADeviceIdIsDroppedWithAWarning()
    {
        var dir = Path.Combine(Path.GetTempPath(), "hcsdk-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        try
        {
            var path = Path.Combine(dir, ".published-device-ids.plugin.hue.json");
            File.WriteAllText(path, """["hue.abc","hue_old"]""");
            var log = new Warnings();
            var c = Client(logger: log);
            c.EnableDevicePersistence(path);
            Assert.Contains(log.Said, m => m.Contains("hue_old"));
            // Rewritten without it, so it is said once.
            Assert.Equal(new[] { "hue.abc" }, JsonSerializer.Deserialize<string[]>(File.ReadAllText(path)));
            var said = new List<string>();
            c.PublishSink = (t, _, _) => { said.Add(t); return Task.CompletedTask; };
            var report = await c.ReconcileDevicesAsync(Array.Empty<string>());
            Assert.Equal(new[] { "hue.abc" }, report.StaleUnregistered);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task AnotherDevicesStateArrivesAsInstanceDotLocal()
    {
        var c = Client("plugin.thermostat");
        var got = new List<string>();
        c.OnState = (id, _) =>
        {
            got.Add(id);
            return Task.CompletedTask;
        };
        await Deliver(c, "homecore/devices/ecowitt/outdoor/state", """{"temperature":3}""");
        Assert.Equal(new[] { "ecowitt.outdoor" }, got);
    }

    [Fact]
    public async Task EveryTopicOfADeviceWithAnInstanceIsInItsBranch()
    {
        var c = Client();
        var topics = new List<string>();
        c.PublishSink = (t, _, _) => { topics.Add(t); return Task.CompletedTask; };
        var id = c.DeviceId("x");
        await c.PublishStateAsync(id, new { on = true });
        await c.PublishStatePartialAsync(id, new { on = true });
        await c.PublishAvailabilityAsync(id, true);
        await c.RegisterDeviceSchemaAsync(id, new { });
        await c.SetAlertsAsync(id, Array.Empty<PluginAlert>());
        await c.PublishCommandResultAsync(id, true);
        await c.UnregisterDeviceAsync(id);
        Assert.Equal(new[]
        {
            "homecore/devices/hue/x/state",
            "homecore/devices/hue/x/state/partial",
            "homecore/devices/hue/x/availability",
            "homecore/devices/hue/x/schema",
            "homecore/devices/hue/x/alerts",
            "homecore/devices/hue/x/cmd/result",
            "homecore/devices/hue/x/alerts",
            "homecore/devices/hue/x/state",
            "homecore/devices/hue/x/availability",
            "homecore/devices/hue/x/schema",
            "homecore/plugins/plugin.hue/unregister",
        }, topics);
    }

    [Fact]
    public async Task ARegistrationCarriesNoPreviousId()
    {
        var c = Client();
        var said = new List<string>();
        c.PublishSink = (_, p, _) => { said.Add(p); return Task.CompletedTask; };
        await c.RegisterDeviceTypedAsync("hue.a", "A", "light");
        await c.RegisterDeviceAsync("hue.b", "B", new { });
        await c.RegisterDeviceFullAsync("hue.c", "C", deviceType: "light");
        Assert.All(said, p => Assert.False(JsonNode.Parse(p)!.AsObject().ContainsKey("previous_id")));
    }

    [Fact]
    public void RemovalPatchNamesTheKeysHomeCoreRemoves()
    {
        var p = PluginClient.RemovalPatch("temp_c", "temp_f");
        Assert.Equal("{\"_hc\":{\"remove\":[\"temp_c\",\"temp_f\"]}}", p.ToJsonString());
    }
}
