using System.Net;
using System.Net.Sockets;
using System.Text;
using HomeCore.PluginSdk;
using Microsoft.Extensions.Logging.Abstractions;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Exceptions;
using MQTTnet.Protocol;
using MQTTnet.Server;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// What a failed connection took with it is sent on the next one, and the
/// broker says "offline" for a plugin that went without a goodbye.
/// </summary>
public class UnsentTests
{
    // ── The line itself ───────────────────────────────────────────────────

    private static Unsent Line() => new("plugin.test", NullLogger.Instance);

    private static Unsent.Held Msg(Unsent line, string topic, string payload, bool retain = false) =>
        new(line.NextSeq(), topic, Encoding.UTF8.GetBytes(payload), retain);

    private static List<string> Waiting(Unsent line) =>
        line.Snapshot().Select(h => $"{h.Topic}={Encoding.UTF8.GetString(h.Payload)}").ToList();

    private static async Task<List<string>> Drain(Unsent line)
    {
        var sent = new List<string>();
        await line.FlushAsync(h =>
        {
            sent.Add($"{h.Topic}={Encoding.UTF8.GetString(h.Payload)}");
            return Task.CompletedTask;
        }, () => true);
        return sent;
    }

    [Fact]
    public async Task HeldPublishesGoOutInTheOrderTheyWereMade()
    {
        var line = Line();
        var a = Msg(line, "t/a", "1");
        var b = Msg(line, "t/b", "2");
        var c = Msg(line, "t/c", "3");
        // One that failed on the wire is reported after two made later.
        line.Add(b);
        line.Add(c);
        line.Add(a);

        Assert.Equal(new[] { "t/a=1", "t/b=2", "t/c=3" }, await Drain(line));
        Assert.Equal(0, line.Count);
    }

    [Fact]
    public void ARetainedTopicKeepsItsLatestMessageOnly()
    {
        var line = Line();
        var old = Msg(line, "dev/state", "old", retain: true);
        var result = Msg(line, "dev/cmd/result", "done");
        var newer = Msg(line, "dev/state", "new", retain: true);
        line.Add(newer);
        line.Add(result);
        line.Add(old); // comes in late: the newer one already replaces it
        line.Add(Msg(line, "dev/state/partial", "p1"));
        line.Add(Msg(line, "dev/state/partial", "p2"));
        line.Add(Msg(line, "dev/state", "newest", retain: true));

        Assert.Equal(
            new[] { "dev/cmd/result=done", "dev/state/partial=p1", "dev/state/partial=p2", "dev/state=newest" },
            Waiting(line));
    }

    [Fact]
    public void NoMoreThanTheLimitIsHeldAndWhatTheBrokerKeepsGoesLast()
    {
        var line = Line();
        line.Add(Msg(line, "dev/availability", "online", retain: true));
        for (var i = 0; i < Unsent.MaxHeld + 10; i++)
            line.Add(Msg(line, "dev/state/partial", i.ToString()));

        var waiting = Waiting(line);
        Assert.Equal(Unsent.MaxHeld, waiting.Count);
        Assert.Equal("dev/availability=online", waiting[0]);
        Assert.Equal("dev/state/partial=11", waiting[1]);
    }

    [Fact]
    public async Task AMessageThatKeepsFailingOnTheWireIsGivenUp()
    {
        var line = Line();
        line.Add(Msg(line, "t/bad", "x"));
        line.Add(Msg(line, "t/good", "y"));
        var tries = 0;
        var sent = new List<string>();
        await line.FlushAsync(h =>
        {
            if (h.Topic == "t/bad")
            {
                tries++;
                throw new InvalidOperationException("refused");
            }
            sent.Add(h.Topic);
            return Task.CompletedTask;
        }, () => true);

        Assert.Equal(Unsent.MaxSends, tries);
        Assert.Equal(new[] { "t/good" }, sent);
        Assert.Equal(0, line.Count);
    }

    [Fact]
    public async Task WithNoConnectionEverythingStaysHeld()
    {
        var line = Line();
        line.Add(Msg(line, "t/a", "1"));
        var called = false;
        await line.FlushAsync(_ => { called = true; return Task.CompletedTask; }, () => false);

        Assert.False(called);
        Assert.Equal(1, line.Count);
        // And a later publish joins the line instead of going out ahead.
        Assert.True(line.AddIfHolding(Msg(line, "t/b", "2")));
        Assert.Equal(new[] { "t/a=1", "t/b=2" }, await Drain(line));
        Assert.False(line.AddIfHolding(Msg(line, "t/c", "3")));
    }

    private const string Device = "homecore/devices/t";
    private const string Plugin = "homecore/plugins/plugin.test";

    /// <summary>What is sent of these, made in this order with no connection.</summary>
    private static List<string> Kept(params (string Topic, string Payload)[] messages)
    {
        var line = Line();
        foreach (var (topic, payload) in messages)
            line.Add(Msg(line, topic, payload, retain: topic.EndsWith("/state", StringComparison.Ordinal)));
        return Waiting(line);
    }

    [Fact]
    public void PartialStatesAddUpAndAWholeOneTakesTheirPlace()
    {
        Assert.Equal(
            new[]
            {
                $"{Device}/a/state/partial={{\"on\":true,\"level\":4,\"color\":null}}",
                $"{Device}/b/state={{\"whole\":true}}",
                $"{Device}/b/state/partial={{\"since\":2}}",
            },
            Kept(
                ($"{Device}/a/state/partial", "{\"on\":true,\"level\":3}"),
                ($"{Device}/b/state/partial", "{\"old\":1}"),
                ($"{Device}/a/state/partial", "{\"level\":4,\"color\":null}"),
                ($"{Device}/b/state", "{\"whole\":true}"),
                ($"{Device}/b/state/partial", "{\"since\":2}")));
    }

    [Fact]
    public void WhatPartialsRemoveAddsUpAndOldIdsAreNotPutOnNewerChanges()
    {
        const string command = "{\"on\":true,\"correlation_id\":\"r\",\"_hc\":{\"command_id\":\"c\",\"remove\":[\"x\",\"y\",\"z\"]}}";
        const string after = "{\"y\":1,\"_hc\":{\"change\":{\"kind\":\"physical\"},\"remove\":[\"on\",\"w\"]}}";
        var topic = $"{Device}/a/state/partial";
        Assert.Equal(
            new[] { topic + "={\"y\":1,\"_hc\":{\"change\":{\"kind\":\"physical\"},\"remove\":[\"x\",\"z\",\"on\",\"w\"]}}" },
            Kept((topic, command), (topic, after)));
        Assert.Equal(new[] { $"{topic}={command}" }, Kept((topic, command)));
        // These do not add up: each is sent.
        Assert.Equal(2, Kept((topic, "[1]"), (topic, "{\"n\":2}")).Count);
        var big = new string('x', 200 * 1024);
        Assert.Equal(2, Kept((topic, $"{{\"k\":\"{big}\"}}"), (topic, $"{{\"l\":\"{big}\"}}")).Count);
    }

    [Fact]
    public void ADeviceIsRegisteredOnceBeforeWhatItSaysAndLearnedStateAddsUp()
    {
        const string old = "{\"device_id\":\"t.a\",\"name\":\"Old\"}";
        const string now = "{\"device_id\":\"t.a\",\"name\":\"New\"}";
        const string gone = "{\"device_id\":\"t.a\"}";
        Assert.Equal(
            new[] { $"{Plugin}/register={now}", $"{Device}/a/state={{}}" },
            Kept(($"{Plugin}/register", old), ($"{Device}/a/state", "{}"), ($"{Plugin}/register", now)));
        Assert.Equal(
            new[] { $"{Plugin}/unregister={gone}", $"{Plugin}/register={now}" },
            Kept(($"{Plugin}/register", old), ($"{Plugin}/unregister", gone), ($"{Plugin}/register", now)));
        Assert.Equal(
            new[] { $"{Plugin}/state/set={{\"key\":\"k\",\"old\":null}}" },
            Kept(($"{Plugin}/state/set", "{\"key\":\"k\",\"old\":1}"), ($"{Plugin}/state/set", "{\"old\":null}")));
    }

    [Fact]
    public void WhatComesInLateIsAddedUnderWhatIsNewer()
    {
        var line = Line();
        var topic = $"{Device}/a/state/partial";
        var older = Msg(line, topic, "{\"on\":true,\"n\":1}");
        var newer = Msg(line, topic, "{\"n\":2}");
        line.Add(newer);
        line.Add(older); // it failed on the wire, after the newer was made
        Assert.Equal(new[] { topic + "={\"on\":true,\"n\":2}" }, Waiting(line));
        // And one that a whole state has replaced since is not held at all.
        older = Msg(line, topic, "{\"n\":3}");
        line.Add(Msg(line, $"{Device}/a/state", "{}", retain: true));
        line.Add(older);
        Assert.Equal(new[] { $"{Device}/a/state={{}}" }, Waiting(line));
    }

    [Fact]
    public async Task APartialStateBeingSentIsNotAddedTo()
    {
        var line = Line();
        var topic = $"{Device}/a/state/partial";
        line.Add(Msg(line, topic, "{\"n\":1}"));
        var sent = new List<string>();
        await line.FlushAsync(h =>
        {
            // Made while the first is on the wire.
            if (sent.Count == 0) line.Add(Msg(line, topic, "{\"m\":2}"));
            sent.Add(Encoding.UTF8.GetString(h.Payload));
            return Task.CompletedTask;
        }, () => true);
        Assert.Equal(new[] { "{\"n\":1}", "{\"m\":2}" }, sent);
    }

    [Fact]
    public async Task WhatWasForTheMomentIsNotSentMuchLater()
    {
        var line = Line();
        var then = Environment.TickCount64 - 600_000;
        Unsent.Held Old(string topic, bool retain = false) =>
            new(line.NextSeq(), topic, Encoding.UTF8.GetBytes("{}"), retain) { Made = then };
        line.Add(Old("homecore/events/device_button"));
        line.Add(Old($"{Device}/a/cmd/result"));
        line.Add(Old($"{Device}/a/state", retain: true));
        line.Add(Old($"{Device}/a/state/partial"));
        line.Add(Msg(line, "homecore/events/device_button", "now"));
        Assert.Equal(
            new[] { $"{Device}/a/state={{}}", $"{Device}/a/state/partial={{}}", "homecore/events/device_button=now" },
            await Drain(line));
    }

    // ── Against a real broker in this process ─────────────────────────────

    private sealed class Broker : IAsyncDisposable
    {
        private readonly MqttServer _server;
        private readonly List<(string Topic, string Payload, bool Retain)> _seen = new();

        private Broker(MqttServer server)
        {
            _server = server;
            _server.InterceptingPublishAsync += e =>
            {
                lock (_seen)
                    _seen.Add((
                        e.ApplicationMessage.Topic,
                        Encoding.UTF8.GetString(e.ApplicationMessage.PayloadSegment),
                        e.ApplicationMessage.Retain));
                return Task.CompletedTask;
            };
        }

        public static async Task<Broker> StartAsync(int port)
        {
            var options = new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
                .WithDefaultEndpointPort(port)
                .Build();
            var broker = new Broker(new MqttFactory().CreateMqttServer(options));
            await broker._server.StartAsync();
            return broker;
        }

        public List<(string Topic, string Payload, bool Retain)> Seen
        {
            get { lock (_seen) return _seen.ToList(); }
        }

        public bool Saw(string topic, string payload) =>
            Seen.Any(m => m.Topic == topic && m.Payload == payload);

        public async ValueTask DisposeAsync()
        {
            await _server.StopAsync();
            _server.Dispose();
        }
    }

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static async Task Until(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException(what);
            await Task.Delay(20);
        }
    }

    private static PluginClient Client(int port) =>
        new(new PluginOptions { PluginId = "plugin.test", BrokerHost = "127.0.0.1", BrokerPort = port })
        {
            ReconnectDelay = TimeSpan.FromMilliseconds(100),
            ReconnectDelayMax = TimeSpan.FromMilliseconds(200),
        };

    [Fact]
    public async Task TheMqttLibraryKeepsNothingForTheNextConnection()
    {
        // Why the SDK holds them itself: MQTTnet's client refuses a publish
        // made while it is not connected, and has no line of its own.
        var port = FreePort();
        var broker = await Broker.StartAsync(port);
        using var mqtt = new MqttFactory().CreateMqttClient();
        var options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", port).WithClientId("plugin.raw").WithCleanSession(true).Build();
        await mqtt.ConnectAsync(options);
        await broker.DisposeAsync();
        await Until(() => !mqtt.IsConnected, "the connection to end");

        var msg = new MqttApplicationMessageBuilder()
            .WithTopic("t/lost").WithPayload("x")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build();
        await Assert.ThrowsAnyAsync<MqttCommunicationException>(() => mqtt.PublishAsync(msg));

        await using var second = await Broker.StartAsync(port);
        await mqtt.ConnectAsync(options);
        await mqtt.PingAsync();
        Assert.DoesNotContain(second.Seen, m => m.Topic == "t/lost");
        await mqtt.DisconnectAsync();
    }

    [Fact]
    public async Task PublishesMadeWithoutAConnectionGoOutOnTheNextOneInOrder()
    {
        var port = FreePort();
        var first = await Broker.StartAsync(port);
        await using var client = Client(port);
        var connects = 0;
        var disconnects = 0;
        client.OnConnected += async () =>
        {
            if (Interlocked.Increment(ref connects) == 2)
                await client.PublishEventAsync("after_reconnect", new { n = 1 });
        };
        client.OnDisconnected += () => { Interlocked.Increment(ref disconnects); return Task.CompletedTask; };
        await client.ConnectAsync();
        var run = client.RunAsync();

        await first.DisposeAsync(); // the broker goes away
        await Until(() => Volatile.Read(ref disconnects) == 1, "OnDisconnected");

        // None of these throws; each is held.
        await client.PublishStateAsync("test.lamp", new { on = false });
        await client.PublishCommandResultAsync("test.lamp", ok: true, commandId: "c-1");
        await client.PublishStateAsync("test.lamp", new { on = true });
        await client.PublishStatePartialAsync("test.lamp", new { brightness_pct = 40 });
        // The older state was replaced by the newer one for the same kept topic.
        Assert.Equal(3, client.UnsentCount);

        await using var second = await Broker.StartAsync(port);
        await Until(() => Volatile.Read(ref connects) == 2, "the reconnect");
        await Until(() => second.Seen.Any(m => m.Topic == "homecore/events/after_reconnect"), "the newer publish");
        await Until(() => client.UnsentCount == 0, "the line to empty");

        var order = second.Seen
            .Where(m => m.Topic.StartsWith("homecore/devices/test/lamp/", StringComparison.Ordinal)
                || m.Topic.StartsWith("homecore/events/", StringComparison.Ordinal))
            .Select(m => m.Topic)
            .ToList();
        Assert.Equal(
            new[]
            {
                "homecore/devices/test/lamp/cmd/result",
                "homecore/devices/test/lamp/state",
                "homecore/devices/test/lamp/state/partial",
                "homecore/events/after_reconnect",
            },
            order);
        Assert.True(second.Saw("homecore/devices/test/lamp/state", "{\"on\":true}"));
        Assert.Contains(second.Seen, m => m.Topic == "homecore/devices/test/lamp/state" && m.Retain);

        await client.StopAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(2));
    }

    /// <summary>
    /// A broker that accepts one connection, takes one publish, and hangs up
    /// without acknowledging it. Completes once it has.
    /// </summary>
    private static async Task HangUpOnTheFirstPublish(TcpListener listener)
    {
        using var socket = await listener.AcceptSocketAsync();
        listener.Stop();
        var buffer = new byte[4096];
        await socket.ReceiveAsync(buffer);                        // CONNECT
        await socket.SendAsync(new byte[] { 0x20, 0x02, 0x00, 0x00 }); // CONNACK, accepted
        await socket.ReceiveAsync(buffer);                        // PUBLISH, never acknowledged
        socket.Close();
    }

    [Fact]
    public async Task APublishTheBrokerNeverAcknowledgedGoesOutOnTheNextConnection()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var first = HangUpOnTheFirstPublish(listener);
        await using var client = Client(port);
        await client.ConnectAsync();
        var run = client.RunAsync();

        // Sent, and the connection fails before the broker acknowledges it:
        // the call completes with the message held, not thrown away.
        await client.PublishCommandResultAsync("test.lamp", ok: true, commandId: "c-9")
            .WaitAsync(TimeSpan.FromSeconds(10));
        await first.WaitAsync(TimeSpan.FromSeconds(10));

        await using var second = await Broker.StartAsync(port);
        await Until(
            () => second.Seen.Any(m => m.Topic == "homecore/devices/test/lamp/cmd/result"
                && m.Payload.Contains("c-9", StringComparison.Ordinal)),
            "the result on the next connection");
        await Until(() => client.UnsentCount == 0, "the line to empty");

        await client.StopAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(2));
    }

    /// <summary>
    /// A connection can be dead for a minute before anyone can tell. Each
    /// publish waited that long, and the loop that made it with it.
    /// </summary>
    [Fact]
    public async Task APluginsLoopGoesOnWhileTheBrokerTakesNothing()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        await using var client = Client(port);
        var connecting = client.ConnectAsync();
        var socket = await listener.AcceptSocketAsync();
        await socket.ReceiveAsync(new byte[4096]);                      // CONNECT
        await socket.SendAsync(new byte[] { 0x20, 0x02, 0x00, 0x00 }); // CONNACK, and nothing after
        await connecting;
        var run = client.RunAsync();

        const int last = 2999;
        var loop = Task.Run(async () =>
        {
            for (var n = 0; n <= last; n++)
            {
                await client.PublishStateAsync("test.heater", new { tick = n });
                await client.PublishStatePartialAsync(
                    "test.lamp", new Dictionary<string, int> { [n % 2 == 0 ? "even" : "odd"] = n });
            }
        });
        await loop.WaitAsync(TimeSpan.FromSeconds(20));

        // The connection ends, and the broker is back.
        listener.Stop();
        socket.Close();
        await using var second = await Broker.StartAsync(port);
        await Until(() => second.Seen.Any(m => m.Payload == $"{{\"tick\":{last}}}"), "the newest state");
        await Until(() => client.UnsentCount == 0, "the line to empty");
        var lamp = second.Seen.Last(m => m.Topic == "homecore/devices/test/lamp/state/partial").Payload;
        Assert.Contains($"\"odd\":{last}", lamp);
        Assert.Contains($"\"even\":{last - 1}", lamp);
        Assert.Equal(1, second.Seen.Count(m => m.Topic == "homecore/devices/test/heater/state"));

        await client.StopAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task APublishBeforeTheFirstConnectStillThrows()
    {
        // Nothing reconnects a client that never connected, so nothing would
        // ever send what it held.
        await using var client = Client(FreePort());
        await Assert.ThrowsAnyAsync<Exception>(() => client.PublishStateAsync("test.lamp", new { on = true }));
        Assert.Equal(0, client.UnsentCount);
    }

    // ── Last Will ─────────────────────────────────────────────────────────

    [Fact]
    public void TheConnectionLeavesAWillSayingOffline()
    {
        var options = new PluginClient(new PluginOptions { PluginId = "plugin.test" }).BuildMqttOptions();
        Assert.Equal("homecore/plugins/plugin.test/status", options.WillTopic);
        Assert.Equal("offline", Encoding.UTF8.GetString(options.WillPayload));
        Assert.Equal(MqttQualityOfServiceLevel.AtLeastOnce, options.WillQualityOfServiceLevel);
        Assert.True(options.WillRetain);
    }

    [Fact]
    public async Task APluginThatGoesWithoutAGoodbyeIsSaidOfflineByTheBroker()
    {
        var port = FreePort();
        await using var broker = await Broker.StartAsync(port);
        var options = new PluginClient(
            new PluginOptions { PluginId = "plugin.test", BrokerHost = "127.0.0.1", BrokerPort = port })
            .BuildMqttOptions();

        // The plugin's own connection, cut without an MQTT goodbye, as when
        // its process is killed.
        var mqtt = new MqttFactory().CreateMqttClient();
        await mqtt.ConnectAsync(options);
        Assert.DoesNotContain(broker.Seen, m => m.Topic == "homecore/plugins/plugin.test/status");
        mqtt.Dispose();

        await Until(() => broker.Saw("homecore/plugins/plugin.test/status", "offline"), "the will");
        Assert.Contains(broker.Seen, m => m.Topic == "homecore/plugins/plugin.test/status" && m.Retain);
    }
}
