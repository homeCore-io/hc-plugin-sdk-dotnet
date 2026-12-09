using System.Net;
using System.Net.Sockets;
using HomeCore.PluginSdk;
using Microsoft.Extensions.Logging.Abstractions;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Protocol;
using MQTTnet.Server;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// A subscription the broker refuses: the answer is read, the topic named in
/// the <c>subscription_refused</c> notice, cleared once accepted, and
/// forgotten on a new connection. Against a real broker in this process that
/// refuses the topics it is told to, as homeCore's Mosquitto setup refuses
/// topics outside a plugin's permissions. Also: the connection's TCP_NODELAY.
/// </summary>
public class SubscriptionRefusedTests
{
    private const string Code = SubscriptionAnswers.RefusedCode;

    private sealed class Broker : IAsyncDisposable
    {
        private readonly MqttServer _server;
        private readonly HashSet<string> _refuse;

        private Broker(MqttServer server, IEnumerable<string> refuse)
        {
            _server = server;
            _refuse = new HashSet<string>(refuse);
            _server.InterceptingSubscriptionAsync += e =>
            {
                lock (_refuse)
                {
                    if (_refuse.Contains(e.TopicFilter.Topic))
                    {
                        e.ProcessSubscription = false;
                        e.Response.ReasonCode = MqttSubscribeReasonCode.NotAuthorized;
                    }
                }
                return Task.CompletedTask;
            };
        }

        public static async Task<Broker> StartAsync(int port, params string[] refuse)
        {
            var options = new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
                .WithDefaultEndpointPort(port)
                .Build();
            var broker = new Broker(new MqttFactory().CreateMqttServer(options), refuse);
            await broker._server.StartAsync();
            return broker;
        }

        public void Allow(string topic)
        {
            lock (_refuse) _refuse.Remove(topic);
        }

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

    private static PluginClient Client(string id, int port) =>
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

    private static PluginNotice Notice(PluginClient c) =>
        Assert.Single(c.Notices.Snapshot(), n => n.Code == Code);

    // ── against a broker ─────────────────────────────────────────────────

    [Fact]
    public async Task ARefusalIsPinnedOnItsOwnTopic()
    {
        var port = FreePort();
        const string refused = "homecore/devices/other.sensor/state";
        await using var broker = await Broker.StartAsync(port, refused);
        await using var client = Client("plugin.sub_refused_topic", port);
        await client.ConnectAsync();

        await client.SubscribeCommandsAsync("mine.01");
        Assert.False(client.Notices.Has(Code));

        await client.SubscribeStateAsync("other.sensor");
        await client.SubscribeCommandsAsync("mine.02");

        Assert.Equal(new[] { refused }, client.Subscriptions.Refused);
        var notice = Notice(client);
        Assert.Equal(NoticeLevel.Error, notice.Level);
        Assert.Equal(
            $"The broker refused this plugin's subscription to {refused}: nothing on " +
            "those topics reaches the plugin.",
            notice.Message);
        Assert.StartsWith("Check the broker's permissions for this plugin.", notice.Remedy);
        await client.StopAsync();
    }

    [Fact]
    public async Task ATopicAcceptedLaterClearsTheNotice()
    {
        var port = FreePort();
        const string topic = "homecore/devices/other.sensor/state";
        await using var broker = await Broker.StartAsync(port, topic);
        await using var client = Client("plugin.sub_refused_clear", port);
        await client.ConnectAsync();

        await client.SubscribeStateAsync("other.sensor");
        Assert.True(client.Notices.Has(Code));

        broker.Allow(topic);
        await client.SubscribeStateAsync("other.sensor");
        Assert.Empty(client.Subscriptions.Refused);
        Assert.False(client.Notices.Has(Code));
        await client.StopAsync();
    }

    [Fact]
    public async Task ANewConnectionAsksAgainAndTheNewAnswersDecide()
    {
        var port = FreePort();
        const string cmd = "homecore/devices/lamp.01/cmd";
        var first = await Broker.StartAsync(port, cmd);
        await using var client = Client("plugin.sub_refused_reconnect", port);
        var connects = 0;
        client.OnConnected += () =>
        {
            Interlocked.Increment(ref connects);
            return Task.CompletedTask;
        };
        await client.ConnectAsync();
        await client.SubscribeCommandsAsync("lamp.01");
        Assert.Equal(new[] { cmd }, client.Subscriptions.Refused);

        // The broker comes back with the plugin's permissions fixed. The
        // reconnect subscribes to lamp.01's commands again, and that answer
        // clears the notice.
        await first.DisposeAsync();
        var run = client.RunAsync();
        await using var second = await Broker.StartAsync(port);
        await Until(() => Volatile.Read(ref connects) == 2, "the reconnect");
        Assert.Empty(client.Subscriptions.Refused);
        Assert.False(client.Notices.Has(Code));

        await client.StopAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(2));
    }

    // ── the ledger itself ────────────────────────────────────────────────

    [Fact]
    public void ANewConnectionForgetsRefusalsButKeepsTheNoticeUntilAnswersCome()
    {
        var notices = new PluginNotices();
        var answers = new SubscriptionAnswers(notices, NullLogger.Instance);
        answers.Observe(new[] { ("a/cmd", true), ("b/cmd", true) });
        Assert.True(notices.Has(Code));

        answers.NewConnection();
        Assert.Empty(answers.Refused);
        Assert.True(notices.Has(Code)); // no answers yet on the new connection

        answers.Observe(new[] { ("b/cmd", true) });
        Assert.Contains("subscription to b/cmd:", notices.Snapshot().Single().Message);

        answers.Observe(new[] { ("b/cmd", false) });
        Assert.False(notices.Has(Code));
    }

    [Fact]
    public void TheNoticeNamesFiveTopicsAndCountsTheRest()
    {
        var notices = new PluginNotices();
        var answers = new SubscriptionAnswers(notices, NullLogger.Instance);
        answers.Observe(Enumerable.Range(1, 7).Select(i => ($"t/{i}", true)));
        Assert.Equal(
            "The broker refused this plugin's subscription to t/1, t/2, t/3, t/4, t/5 " +
            "and 2 more: nothing on those topics reaches the plugin.",
            notices.Snapshot().Single().Message);
    }

    [Theory]
    [InlineData(MqttClientSubscribeResultCode.GrantedQoS0, false)]
    [InlineData(MqttClientSubscribeResultCode.GrantedQoS1, false)]
    [InlineData(MqttClientSubscribeResultCode.GrantedQoS2, false)]
    [InlineData(MqttClientSubscribeResultCode.UnspecifiedError, true)] // MQTT 3.1.1's 0x80
    [InlineData(MqttClientSubscribeResultCode.NotAuthorized, true)]
    [InlineData(MqttClientSubscribeResultCode.TopicFilterInvalid, true)]
    public void WhichCodesAreRefusals(MqttClientSubscribeResultCode code, bool refused) =>
        Assert.Equal(refused, SubscriptionAnswers.IsRefused(code));

    // ── TCP_NODELAY ──────────────────────────────────────────────────────

    [Fact]
    public void TheConnectionSetsNoDelay()
    {
        var client = new PluginClient(new PluginOptions { PluginId = "plugin.nodelay" });
        var tcp = Assert.IsType<MqttClientTcpOptions>(client.BuildMqttOptions().ChannelOptions);
        Assert.True(tcp.NoDelay);
    }

    [Fact]
    public void MqttNetDefaultsNoDelayOn()
    {
        // The SDK sets it anyway; this records what the library does unasked.
        var options = new MqttClientOptionsBuilder().WithTcpServer("127.0.0.1").Build();
        Assert.True(((MqttClientTcpOptions)options.ChannelOptions).NoDelay);
    }
}
