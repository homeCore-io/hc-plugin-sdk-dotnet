using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using HomeCore.PluginSdk;
using MQTTnet;
using MQTTnet.Adapter;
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
            Assert.Contains($"already connected to the broker at 127.0.0.1:{port} from this process", ex.Message);
            Assert.Equal($"127.0.0.1:{port}", ex.Broker);
            // The same client twice is refused too.
            await Assert.ThrowsAsync<DuplicatePluginException>(() => first.ConnectAsync());
            // Refusing the second must not have freed the first's claim.
            Assert.True(LiveIds.IsLive("plugin.dup_test", "127.0.0.1", port));

            await first.StopAsync();
            Assert.False(LiveIds.IsLive("plugin.dup_test", "127.0.0.1", port));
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
    public async Task TheSameIdOnTwoBrokersConnectsInParallel()
    {
        // Keyed id@host:port, as the Rust SDK does.
        var portA = FreePort();
        var portB = FreePort();
        var brokerA = await StartBrokerAsync(portA);
        var brokerB = await StartBrokerAsync(portB);
        try
        {
            await using var a = Client("plugin.two_brokers_test", portA);
            await using var b = Client("plugin.two_brokers_test", portB);
            await a.ConnectAsync();
            await b.ConnectAsync(); // no DuplicatePluginException
            Assert.True(LiveIds.IsLive("plugin.two_brokers_test", "127.0.0.1", portA));
            Assert.True(LiveIds.IsLive("plugin.two_brokers_test", "127.0.0.1", portB));
            await a.StopAsync();
            Assert.False(LiveIds.IsLive("plugin.two_brokers_test", "127.0.0.1", portA));
            Assert.True(LiveIds.IsLive("plugin.two_brokers_test", "127.0.0.1", portB));
            await b.StopAsync();
        }
        finally
        {
            await brokerA.StopAsync();
            brokerA.Dispose();
            await brokerB.StopAsync();
            brokerB.Dispose();
        }
    }

    [Fact]
    public async Task AFailedConnectFreesTheId()
    {
        var port = FreePort();
        await using var c = Client("plugin.unreachable_test", port); // nothing listening
        await Assert.ThrowsAnyAsync<Exception>(() => c.ConnectAsync());
        Assert.False(LiveIds.IsLive("plugin.unreachable_test", "127.0.0.1", port));
    }

    [Fact]
    public async Task AReconnectThatLandsAfterStopIsClosedNotKept()
    {
        // The reconnect loop's connect is in flight (the broker holds its
        // CONNACK) when StopAsync runs and gives the id back. When the CONNACK
        // arrives the client must close that connection, not come back to
        // life holding a connection nobody owns.
        const string id = "plugin.late_connect_test";
        var port = FreePort();
        var broker = await StartBrokerAsync(port);
        var plugin = Client(id, port);
        var holding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pluginConnects = 0;
        broker.ValidatingConnectionAsync += async e =>
        {
            if (e.ClientId != id || e.UserName == "intruder") return;
            // The first connect goes straight through; the reconnect waits.
            if (Interlocked.Increment(ref pluginConnects) < 2) return;
            holding.TrySetResult();
            await released.Task;
        };
        try
        {
            await plugin.ConnectAsync();
            // Push the plugin off so it starts reconnecting.
            using var intruder = new MqttFactory().CreateMqttClient();
            await intruder.ConnectAsync(new MqttClientOptionsBuilder()
                .WithTcpServer("127.0.0.1", port)
                .WithClientId(id)
                .WithCredentials("intruder", "x")
                .Build());
            await holding.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await plugin.StopAsync();
            Assert.False(LiveIds.IsLive(id, "127.0.0.1", port));
            released.TrySetResult();

            // The late connection takes the session from the intruder and is
            // then closed by the plugin: nobody with the id is left.
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while ((await broker.GetClientsAsync()).Any(c => c.Id == id))
            {
                if (DateTime.UtcNow > deadline)
                    throw new TimeoutException("the late connection being closed");
                await Task.Delay(20);
            }
            Assert.Equal(1, plugin.Connects);
            Assert.False(LiveIds.IsLive(id, "127.0.0.1", port));
        }
        finally
        {
            released.TrySetResult();
            await plugin.DisposeAsync();
            await broker.StopAsync();
            broker.Dispose();
        }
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
    public void TheReplacedNoticeIsRaisedOnceWhileItHolds()
    {
        // Not again, with a new count, on every replaced connection: each
        // change pushes an extra heartbeat.
        var clock = new Clock();
        var changes = 0;
        var notices = new PluginNotices(() => changes++);
        var h = new ConnectionHealth(notices, () => clock.Now);
        void ReplacedOnce()
        {
            h.Connected();
            clock.Now += TimeSpan.FromSeconds(1);
            h.Disconnected();
        }
        for (var i = 0; i < 8; i++) ReplacedOnce();
        Assert.Equal(1, changes);
        Assert.True(notices.Has(ConnectionHealth.ReplacedCode));

        clock.Now += ConnectionHealth.QuietClear + TimeSpan.FromSeconds(1);
        h.Tick();
        Assert.False(notices.Has(ConnectionHealth.ReplacedCode));
        Assert.Equal(2, changes);
        for (var i = 0; i < 4; i++) ReplacedOnce();
        Assert.True(notices.Has(ConnectionHealth.ReplacedCode));
        Assert.Equal(3, changes);
    }

    [Fact]
    public void RefusedLoginsBackOffLikeTheRustSdk()
    {
        // 2 s doubling to a minute, reset by an accepted connect.
        var h = new ConnectionHealth(new PluginNotices());
        var waits = Enumerable.Range(0, 8).Select(_ => (int)h.LoginRefused("x").TotalSeconds).ToArray();
        Assert.Equal(new[] { 2, 4, 8, 16, 32, 60, 60, 60 }, waits);
        h.Connected();
        Assert.Equal(TimeSpan.FromSeconds(2), h.LoginRefused("x"));
    }

    [Theory]
    [InlineData(MqttClientConnectResultCode.BadUserNameOrPassword, true)]
    [InlineData(MqttClientConnectResultCode.NotAuthorized, true)]
    [InlineData(MqttClientConnectResultCode.ClientIdentifierNotValid, true)]
    [InlineData(MqttClientConnectResultCode.UnspecifiedError, false)]
    [InlineData(MqttClientConnectResultCode.ServerUnavailable, false)]
    [InlineData(MqttClientConnectResultCode.Success, false)]
    public void OnlyARefusingCodeIsARefusedLogin(MqttClientConnectResultCode code, bool refused)
    {
        Assert.Equal(refused, ConnectionHealth.IsLoginRefused(code));
    }

    [Fact]
    public void AFailedConnackExchangeIsNotARefusedLogin()
    {
        // MQTTnet throws MqttConnectingFailedException without a result when
        // the CONNECT/CONNACK exchange itself fails.
        var noResult = new MqttConnectingFailedException(
            "Error while authenticating.", new TimeoutException(), null!);
        Assert.False(ConnectionHealth.IsLoginRefused(noResult));
        var accepted = new MqttConnectingFailedException("x", null!, new MqttClientConnectResult());
        Assert.False(ConnectionHealth.IsLoginRefused(accepted));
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
    public async Task EmptyDiagnosticsAreLeftOutOfTheHeartbeat()
    {
        // As the Rust SDK does: no diagnostics, no field.
        var c = Client("plugin.no_diag_test");
        var published = new List<string>();
        c.PublishSink = (_, p, _) => { published.Add(p); return Task.CompletedTask; };
        SetMgmt(c, new ManagementOptions());
        await c.PublishHeartbeatAsync();
        c.SetDiagnostic("a", 1);
        c.SetDiagnostic("a", null);
        await c.PublishHeartbeatAsync();
        Assert.Equal(2, published.Count);
        Assert.All(published, p => Assert.False(JsonNode.Parse(p)!.AsObject().ContainsKey("diagnostics")));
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
        Assert.Equal("homecore/devices/light/01/cmd/result", published[0].Topic);
        Assert.False(published[0].Retain);
        Assert.Equal("""{"ok":true}""", published[0].Payload);
        Assert.Equal(
            """{"ok":false,"code":"unreachable","message":"The bridge did not answer."}""",
            published[1].Payload);
    }

    [Fact]
    public void ACommandIsGivenWithoutHomeCoresOwnKeys()
    {
        var cmd = JsonDocument.Parse("""{"on":true,"brightness_pct":40,"_hc":{"command_id":"c-1"},"correlation_id":"r-1"}""").RootElement;
        var fields = PluginClient.CommandFields(cmd);
        Assert.Equal(new[] { "brightness_pct", "on" }, fields.Keys.OrderBy(k => k));
        Assert.True(fields["on"].GetBoolean());
        Assert.Empty(PluginClient.CommandFields(JsonDocument.Parse("[1]").RootElement));
    }

    [Fact]
    public async Task ACommandResultNamesItsCommand()
    {
        var c = Client("plugin.result_test");
        var published = new List<(string Topic, string Payload, bool Retain)>();
        c.PublishSink = (t, p, r) => { published.Add((t, p, r)); return Task.CompletedTask; };
        var cmd = JsonDocument.Parse("""{"on":true,"_hc":{"command_id":"c-1"}}""").RootElement;
        Assert.Equal("c-1", PluginClient.CommandId(cmd));
        Assert.Null(PluginClient.CommandId(JsonDocument.Parse("""{"on":true}""").RootElement));
        await c.PublishCommandResultAsync("light.01", false, "busy", commandId: PluginClient.CommandId(cmd));
        Assert.Equal("""{"ok":false,"code":"busy","command_id":"c-1"}""", published[0].Payload);
        await c.PublishStatePartialForCommandAsync(
            "light.01", new JsonObject { ["on"] = true, ["_hc"] = new JsonObject { ["remove"] = new JsonArray("x") } }, cmd);
        var partial = JsonNode.Parse(published[1].Payload)!;
        Assert.Equal("c-1", (string?)partial["_hc"]!["command_id"]);
        Assert.Equal("x", (string?)partial["_hc"]!["remove"]![0]);
    }

    /// <summary>
    /// A lock told to lock that jammed, or reported its battery a moment later,
    /// confirmed the command: its id went out with any change credited to it.
    /// </summary>
    [Theory]
    [InlineData("""{"locked":true}""", """{"locked":true,"battery_pct":80}""", true)]
    [InlineData("""{"locked":true}""", """{"battery_pct":80}""", false)]
    [InlineData("""{"locked":true}""", """{"locked":false,"jammed":true}""", false)]
    [InlineData("""{"brightness_pct":50}""", """{"brightness_pct":49.8}""", true)]
    [InlineData("""{"brightness_pct":50}""", """{"brightness_pct":null}""", false)]
    [InlineData("""{"mode":"Heat"}""", """{"mode":"heat"}""", true)]
    [InlineData("""{"mode":"heat"}""", """{"mode":"off"}""", false)]
    [InlineData("""{"on":true,"brightness_pct":50}""", """{"on":true}""", true)]
    [InlineData("""{"action":"play"}""", """{"playback_state":"playing"}""", true)]
    [InlineData("{}", """{"on":true}""", true)]
    public async Task AStateThatDoesNotShowACommandWasDoneGoesWithoutItsId(
        string command, string report, bool done)
    {
        var c = Client("plugin.shows_done");
        var published = new List<string>();
        c.PublishSink = (_, p, _) => { published.Add(p); return Task.CompletedTask; };
        var full = (JsonObject)JsonNode.Parse(command)!;
        full["_hc"] = JsonNode.Parse(
            """{"command_id":"c-1","command":{"source":"rule","actor_name":"Night","correlation_id":"run-1"}}""");
        var cmd = JsonSerializer.SerializeToElement(full);
        await c.PublishStatePartialForCommandAsync("light.01", JsonNode.Parse(report)!, cmd);
        await c.PublishStateForCommandAsync("light.01", JsonNode.Parse(report)!, cmd);
        Assert.Equal(done, (string?)JsonNode.Parse(published[0])!["_hc"]!["command_id"] == "c-1");
        foreach (var message in published)
        {
            var change = JsonNode.Parse(message)!["_hc"]!["change"]!;
            Assert.Equal(done, (string?)change["correlation_id"] == "run-1");
            Assert.Equal("Night", (string?)change["actor_name"]);
        }
    }
}
