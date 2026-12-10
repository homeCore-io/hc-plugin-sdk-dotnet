using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using HomeCore.PluginSdk;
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

    private static (string, string, bool)? Parse(string topic) =>
        DeviceIds.ParseDeviceTopic(topic) is { } t ? (t.DeviceId, t.Kind, t.Branch) : null;

    [Theory]
    [InlineData("homecore/devices/hue/x/state", "hue.x", "state", true)]
    [InlineData("homecore/devices/hue/x/state/partial", "hue.x", "state/partial", true)]
    [InlineData("homecore/devices/hue/x/cmd/result", "hue.x", "cmd/result", true)]
    [InlineData("homecore/devices/hue_x/cmd", "hue_x", "cmd", false)]
    [InlineData("homecore/devices/hue_x/state/partial", "hue_x", "state/partial", false)]
    [InlineData("homecore/devices/hue_x/cmd/result", "hue_x", "cmd/result", false)]
    // A local id that is also a kind's name.
    [InlineData("homecore/devices/hue/state/state", "hue.state", "state", true)]
    [InlineData("homecore/devices/hue/cmd/cmd/result", "hue.cmd", "cmd/result", true)]
    public void ADeviceTopicReadsBackInEitherShape(string topic, string id, string kind, bool branch) =>
        Assert.Equal((id, kind, branch), Parse(topic));

    [Theory]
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
    public void ADeviceTopicIsBuiltInTheShapeItsIdHas()
    {
        Assert.Equal("homecore/devices/hue/x/cmd", DeviceIds.DeviceTopic("hue.x", "cmd"));
        Assert.Equal("homecore/devices/hue_x/cmd", DeviceIds.DeviceTopic("hue_x", "cmd"));
        foreach (var id in new[] { "hue.x", "lutron.10", "hue_x" })
        {
            foreach (var kind in DeviceIds.DeviceTopics)
            {
                var back = DeviceIds.ParseDeviceTopic(DeviceIds.DeviceTopic(id, kind));
                Assert.NotNull(back);
                Assert.Equal((id, kind), (back!.DeviceId, back.Kind));
            }
        }
    }

    [Fact]
    public void OnlyTheFlatCopyOfAnIdWithAnInstanceIsTheTransitionCopy()
    {
        Assert.True(DeviceIds.ParseDeviceTopic("homecore/devices/hue.x/cmd")!.IsTransitionCopy);
        Assert.False(DeviceIds.ParseDeviceTopic("homecore/devices/hue/x/cmd")!.IsTransitionCopy);
        Assert.False(DeviceIds.ParseDeviceTopic("homecore/devices/hue_x/cmd")!.IsTransitionCopy);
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

    private static PluginClient Client(string id = "plugin.hue") =>
        new(new PluginOptions { PluginId = id });

    [Fact]
    public void TheClientBuildsItsOwnDeviceIds()
    {
        var c = Client();
        Assert.Equal("hue.abc", c.DeviceId("abc"));
        Assert.Throws<ArgumentException>(() => c.DeviceId("A b"));
        Assert.Throws<ArgumentException>(() => c.DeviceId(new string('a', 65)));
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
    public async Task ABranchCommandReachesTheHandlerAndTheTransitionCopyDoesNot()
    {
        var c = Client();
        var got = new List<(string, string)>();
        c.OnCommand += (id, payload) =>
        {
            got.Add((id, payload.GetRawText()));
            return Task.CompletedTask;
        };
        await c.SubscribeCommandsAsync(c.DeviceId("x"));
        await c.SubscribeCommandsAsync("hue_y");

        await Deliver(c, "homecore/devices/hue/x/cmd", """{"on":true}""");
        await Deliver(c, "homecore/devices/hue.x/cmd", """{"on":true}"""); // the transition copy
        await Deliver(c, "homecore/devices/hue_y/cmd", """{"on":false}"""); // an id from before instances
        await Deliver(c, "homecore/devices/other/z/cmd", """{"on":true}"""); // not ours

        Assert.Equal(new[] { ("hue.x", """{"on":true}"""), ("hue_y", """{"on":false}""") }, got);
    }

    [Fact]
    public async Task AnotherDevicesStateArrivesInEitherShape()
    {
        var c = Client("plugin.thermostat");
        var got = new List<string>();
        c.OnState = (id, _) =>
        {
            got.Add(id);
            return Task.CompletedTask;
        };
        await Deliver(c, "homecore/devices/ecowitt/outdoor/state", """{"temperature":3}""");
        await Deliver(c, "homecore/devices/sensor_hall/state", """{"temperature":20}""");
        Assert.Equal(new[] { "ecowitt.outdoor", "sensor_hall" }, got);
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
            "homecore/devices/hue/x/state",
            "homecore/devices/hue/x/availability",
            "homecore/devices/hue/x/schema",
            "homecore/plugins/plugin.hue/unregister",
        }, topics);
    }

    [Fact]
    public async Task APreviousIdIsSentAndIsNoLongerOneOfThePluginsDevices()
    {
        var c = Client();
        var said = new List<(string Topic, string Payload)>();
        c.PublishSink = (t, p, _) => { said.Add((t, p)); return Task.CompletedTask; };

        // Registered under its old id in an earlier run.
        await c.RegisterDeviceFullAsync("hue_abc", "Lamp", deviceType: "light");
        Assert.False(JsonNode.Parse(said[^1].Payload)!.AsObject().ContainsKey("previous_id"));

        await c.RegisterDeviceFullAsync(
            c.DeviceId("abc"), "Lamp", deviceType: "light", previousId: "hue_abc");
        var register = JsonNode.Parse(said[^1].Payload)!.AsObject();
        Assert.Equal("homecore/plugins/plugin.hue/register", said[^1].Topic);
        Assert.Equal("hue.abc", register["device_id"]!.GetValue<string>());
        Assert.Equal("hue_abc", register["previous_id"]!.GetValue<string>());

        // Core renamed it; a reconcile must not unregister the old id.
        said.Clear();
        var report = await c.ReconcileDevicesAsync(new[] { "hue.abc" });
        Assert.Empty(report.StaleUnregistered);
        Assert.Empty(said);
    }

    [Fact]
    public async Task EveryRegistrationFormCarriesAPreviousId()
    {
        var c = Client();
        var said = new List<string>();
        c.PublishSink = (_, p, _) => { said.Add(p); return Task.CompletedTask; };
        await c.RegisterDeviceTypedAsync("hue.a", "A", "light", previousId: "hue_a");
        await c.RegisterDeviceAsync("hue.b", "B", new { }, previousId: "hue_b");
        Assert.Equal(new[] { "hue_a", "hue_b" },
            said.Select(p => JsonNode.Parse(p)!["previous_id"]!.GetValue<string>()));
    }
}
