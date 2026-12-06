using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using HomeCore.PluginSdk;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Server;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// Connection health: the duplicate-id guard, the heartbeat's identity
/// fields, replaced connections and their notice, dropped commands, and
/// cmd/result. The guard and a replaced connection run against a real broker
/// in this process; each test uses its own plugin id.
/// </summary>
public class ConnectionTests
{
    private sealed class Clock
    {
        public TimeSpan Now = TimeSpan.FromHours(1);
    }

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static async Task<MqttServer> StartBrokerAsync(int port)
    {
        var options = new MqttServerOptionsBuilder()
            .WithDefaultEndpoint()
            .WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
            .WithDefaultEndpointPort(port)
            .Build();
        var server = new MqttFactory().CreateMqttServer(options);
        await server.StartAsync();
        return server;
    }

    private static PluginClient Client(string id, int port = 1883) =>
        new(new PluginOptions { PluginId = id, BrokerHost = "127.0.0.1", BrokerPort = port })
        {
            ReconnectDelay = TimeSpan.FromMilliseconds(100),
            ReconnectDelayMax = TimeSpan.FromMilliseconds(200),
        };

    private static async Task Until(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException(what);
            await Task.Delay(20);
        }
    }

    private static void SetMgmt(PluginClient c, ManagementOptions opts) =>
        typeof(PluginClient).GetField("_mgmt", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(c, opts);

    // ── one connection per id ────────────────────────────────────────────

    [Fact]
    public async Task ASecondConnectionWithTheSameIdIsRefusedUntilTheFirstStops()
    {
        var port = FreePort();
        var broker = await StartBrokerAsync(port);
        try
        {
            await using var first = Client("plugin.dup_test", port);
            await using var second = Client("plugin.dup_test", port);
            await first.ConnectAsync();

            var ex = await Assert.ThrowsAsync<DuplicatePluginException>(() => second.ConnectAsync());
            Assert.Equal("plugin.dup_test", ex.PluginId);
            Assert.Contains("already connected from this process", ex.Message);
            // The same client twice is refused too.
            await Assert.ThrowsAsync<DuplicatePluginException>(() => first.ConnectAsync());
            // Refusing the second must not have freed the first's claim.
            Assert.True(LiveIds.IsLive("plugin.dup_test"));

            await first.StopAsync();
            Assert.False(LiveIds.IsLive("plugin.dup_test"));
            await second.ConnectAsync();
            Assert.Equal(1, second.Connects);
        }
        finally
        {
            await broker.StopAsync();
            broker.Dispose();
        }
    }

    [Fact]
    public async Task AFailedConnectFreesTheId()
    {
        await using var c = Client("plugin.unreachable_test", FreePort()); // nothing listening
        await Assert.ThrowsAnyAsync<Exception>(() => c.ConnectAsync());
        Assert.False(LiveIds.IsLive("plugin.unreachable_test"));
    }

    // ── replaced connections ─────────────────────────────────────────────

    [Fact]
    public async Task AnotherClientTakingTheIdCountsAsReplaced()
    {
        var port = FreePort();
        var broker = await StartBrokerAsync(port);
        try
        {
            await using var plugin = Client("plugin.replaced_test", port);
            await plugin.ConnectAsync();
            Assert.Equal(1, plugin.Connects);

            // Another client with the same id takes over the session; the
            // plugin reconnects and takes it back.
            using var intruder = new MqttFactory().CreateMqttClient();
            await intruder.ConnectAsync(new MqttClientOptionsBuilder()
                .WithTcpServer("127.0.0.1", port)
                .WithClientId("plugin.replaced_test")
                .Build());

            await Until(() => plugin.Replaced >= 1, "the plugin counting a replaced connection");
            await Until(() => plugin.Connects >= 2, "the plugin reconnecting");
            await plugin.StopAsync();
        }
        finally
        {
            await broker.StopAsync();
            broker.Dispose();
        }
    }

    [Fact]
    public void AQuickDisconnectCountsASlowOneAndAFailedAttemptDoNot()
    {
        var clock = new Clock();
        var h = new ConnectionHealth(new PluginNotices(), () => clock.Now);
        h.Connected();
        clock.Now += TimeSpan.FromSeconds(4.9);
        Assert.True(h.Disconnected());
        h.Connected();
        clock.Now += TimeSpan.FromMinutes(1);
        Assert.False(h.Disconnected());
        Assert.False(h.Disconnected()); // no CONNACK in between
        Assert.Equal(2, h.Connects);
        Assert.Equal(1, h.Replaced);
    }

    [Fact]
    public void MoreThanThreeInFiveMinutesRaisesTheNoticeAndQuietClearsIt()
    {
        var clock = new Clock();
        var notices = new PluginNotices();
        var h = new ConnectionHealth(notices, () => clock.Now);
        for (var i = 0; i < 4; i++)
        {
            h.Connected();
            clock.Now += TimeSpan.FromSeconds(2);
            h.Disconnected();
            Assert.Equal(i == 3, notices.Has(ConnectionHealth.ReplacedCode));
        }
        var notice = Assert.Single(notices.Snapshot());
        Assert.Equal(NoticeLevel.Error, notice.Level);
        Assert.Contains("taking this plugin's place", notice.Message);

        h.Connected();
        clock.Now += TimeSpan.FromSeconds(299);
        h.Tick();
        Assert.True(notices.Has(ConnectionHealth.ReplacedCode));
        clock.Now += TimeSpan.FromSeconds(2);
        h.Tick();
        Assert.False(notices.Has(ConnectionHealth.ReplacedCode));
    }

    [Fact]
    public void ReplacedConnectionsSpreadOutDoNotRaiseIt()
    {
        var clock = new Clock();
        var notices = new PluginNotices();
        var h = new ConnectionHealth(notices, () => clock.Now);
        for (var i = 0; i < 6; i++)
        {
            h.Connected();
            clock.Now += TimeSpan.FromSeconds(1);
            h.Disconnected();
            clock.Now += TimeSpan.FromSeconds(100);
        }
        Assert.Equal(6, h.Replaced);
        Assert.False(notices.Has(ConnectionHealth.ReplacedCode));
    }

    [Fact]
    public void ARefusedLoginRaisesANoticeThatAConnectClears()
    {
        var notices = new PluginNotices();
        var h = new ConnectionHealth(notices);
        h.LoginRefused("BadUserNameOrPassword");
        var notice = Assert.Single(notices.Snapshot());
        Assert.Equal(ConnectionHealth.LoginRefusedCode, notice.Code);
        Assert.Equal(NoticeLevel.Error, notice.Level);
        Assert.Contains("BadUserNameOrPassword", notice.Message);
        h.Connected();
        Assert.False(notices.Has(ConnectionHealth.LoginRefusedCode));
    }

    // ── heartbeat fields ─────────────────────────────────────────────────

    [Fact]
    public async Task TheHeartbeatSaysWhoThisIs()
    {
        var c = Client("plugin.heartbeat_test");
        var published = new List<(string Topic, string Payload, bool Retain)>();
        c.PublishSink = (t, p, r) => { published.Add((t, p, r)); return Task.CompletedTask; };
        SetMgmt(c, new ManagementOptions());
        c.DroppedCommand();
        c.SetDiagnostic("last_poll", "2026-12-05T10:00:00Z");
        c.SetDiagnostic("stream_up", true);
        c.SetDiagnostic("stream_up", null); // removed

        await c.PublishHeartbeatAsync();

        var (topic, payload, retain) = Assert.Single(published);
        Assert.Equal("homecore/plugins/plugin.heartbeat_test/heartbeat", topic);
        Assert.False(retain);
        var hb = JsonNode.Parse(payload)!.AsObject();
        Assert.Equal(ConnectionHealth.InstanceId, hb["instance_id"]!.GetValue<string>());
        Assert.Equal(32, ConnectionHealth.InstanceId.Length);
        Assert.Equal(Environment.ProcessId, hb["pid"]!.GetValue<int>());
        Assert.Equal(0, hb["connects"]!.GetValue<long>());
        Assert.Equal(0, hb["replaced"]!.GetValue<long>());
        Assert.Equal(1, hb["dropped_commands"]!.GetValue<long>());
        Assert.Equal("""{"last_poll":"2026-12-05T10:00:00Z"}""", hb["diagnostics"]!.ToJsonString());
    }

    [Fact]
    public void SetDiagnosticsReplacesTheWholeObject()
    {
        var c = Client("plugin.diag_test");
        c.SetDiagnostic("a", 1);
        c.SetDiagnostics(new JsonObject { ["b"] = new JsonObject { ["c"] = 2 } });
        Assert.Equal("""{"b":{"c":2}}""", c.Diagnostics.ToJsonString());
    }

    // ── dropped commands ─────────────────────────────────────────────────

    [Fact]
    public async Task AThrowingCommandHandlerIsCountedAsDropped()
    {
        var c = Client("plugin.dropped_test");
        var handled = 0;
        var fail = true;
        c.OnCommand += (_, _) =>
        {
            if (fail) throw new InvalidOperationException("boom");
            handled++;
            return Task.CompletedTask;
        };
        var payload = JsonDocument.Parse("""{"on":true}""").RootElement;
        await c.DispatchCommandAsync("light.01", payload);
        await c.DispatchCommandAsync("light.01", payload);
        fail = false;
        await c.DispatchCommandAsync("light.01", payload);
        Assert.Equal(2, c.DroppedCommands);
        Assert.Equal(1, handled);
        Assert.Equal(3, c.DroppedCommand());
    }

    // ── cmd/result ───────────────────────────────────────────────────────

    [Fact]
    public async Task PublishCommandResult()
    {
        var c = Client("plugin.result_test");
        var published = new List<(string Topic, string Payload, bool Retain)>();
        c.PublishSink = (t, p, r) => { published.Add((t, p, r)); return Task.CompletedTask; };
        await c.PublishCommandResultAsync("light.01", true);
        await c.PublishCommandResultAsync("light.01", false, "unreachable", "The bridge did not answer.");
        Assert.Equal("homecore/devices/light.01/cmd/result", published[0].Topic);
        Assert.False(published[0].Retain);
        Assert.Equal("""{"ok":true}""", published[0].Payload);
        Assert.Equal(
            """{"ok":false,"code":"unreachable","message":"The bridge did not answer."}""",
            published[1].Payload);
    }
}
