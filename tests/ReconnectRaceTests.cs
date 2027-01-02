using System.Net;
using System.Net.Sockets;
using HomeCore.PluginSdk;
using MQTTnet;
using MQTTnet.Server;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// What the plugin changes while a reconnect says everything again is not
/// undone by it, and what a plugin says once it is back. Against a real broker
/// in this process that can hold up its answers, so the change comes while the
/// SDK is half way through.
/// </summary>
public class ReconnectRaceTests
{
    private sealed class Broker : IAsyncDisposable
    {
        private readonly MqttServer _server;
        private readonly List<string> _said = new();

        /// <summary>Called with each request before it is answered.</summary>
        public Func<string, Task> Before { get; set; } = _ => Task.CompletedTask;

        private Broker(MqttServer server)
        {
            _server = server;
            _server.InterceptingPublishAsync += e =>
                Did($"publish {e.ApplicationMessage.Topic} {e.ApplicationMessage.ConvertPayloadToString()}".TrimEnd());
            _server.InterceptingSubscriptionAsync += e => Did($"subscribe {e.TopicFilter.Topic}");
            _server.InterceptingUnsubscriptionAsync += e => Did($"unsubscribe {e.Topic}");
        }

        private Task Did(string what)
        {
            lock (_said) _said.Add(what);
            return Before(what);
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

        /// <summary>What was asked of it with <paramref name="part"/> in it, in order.</summary>
        public List<string> Said(string part)
        {
            lock (_said) return _said.Where(s => s.Contains(part, StringComparison.Ordinal)).ToList();
        }

        /// <summary>End every connection, as a network failure would.</summary>
        public async Task HangUp()
        {
            foreach (var c in await _server.GetClientsAsync()) await c.DisconnectAsync();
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

    private static async Task Until(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException(what);
            await Task.Delay(20);
        }
    }

    private static PluginClient Client(int port) =>
        new(new PluginOptions { PluginId = "plugin.race", BrokerHost = "127.0.0.1", BrokerPort = port })
        {
            ReconnectDelay = TimeSpan.FromMilliseconds(50),
            ReconnectDelayMax = TimeSpan.FromMilliseconds(100),
        };

    /// <summary>
    /// A plugin with <paramref name="setUp"/> done, whose connection then
    /// drops. At the first <paramref name="at"/> of the next one,
    /// <paramref name="meanwhile"/> is begun before the broker answers.
    /// </summary>
    private static async Task<(Broker, PluginClient)> Reconnected(
        Func<PluginClient, Task> setUp, string at, Func<PluginClient, Task> meanwhile)
    {
        var port = FreePort();
        var broker = await Broker.StartAsync(port);
        var client = Client(port);
        var connects = 0;
        client.OnConnected += () => { Interlocked.Increment(ref connects); return Task.CompletedTask; };
        await client.ConnectAsync();
        await setUp(client);
        var begun = 0;
        Task? change = null;
        broker.Before = async what =>
        {
            if (!what.StartsWith(at, StringComparison.Ordinal) || Interlocked.Exchange(ref begun, 1) == 1) return;
            change = Task.Run(() => meanwhile(client));
            await Task.Delay(200);
        };
        await broker.HangUp();
        await Until(() => Volatile.Read(ref connects) == 2, "the reconnect");
        await change!.WaitAsync(TimeSpan.FromSeconds(10));
        return (broker, client);
    }

    [Fact]
    public async Task AnAlertClearedWhileAlertsAreSaidAgainStaysCleared()
    {
        var (broker, client) = await Reconnected(
            async c =>
            {
                foreach (var d in new[] { "a", "b", "c" })
                    await c.SetAlertsAsync($"race.{d}", new[] { new PluginAlert { Topic = "low_battery", Reason = "Low" } });
            },
            "publish homecore/devices/race/a/alerts",
            c => c.SetAlertsAsync("race.c", Array.Empty<PluginAlert>()));
        await using var _ = broker;
        await using var __ = client;
        Assert.Equal("publish homecore/devices/race/c/alerts []", broker.Said("race/c/alerts")[^1]);
    }

    [Fact]
    public async Task ADeviceUnregisteredWhileSubscribingAgainStaysGone()
    {
        var (broker, client) = await Reconnected(
            async c =>
            {
                foreach (var d in new[] { "a", "b", "c" })
                    await c.RegisterDeviceFullAsync($"race.{d}", d);
            },
            "subscribe homecore/devices/race/a/cmd",
            c => c.UnsubscribeCommandsAsync("race.c"));
        await using var _ = broker;
        await using var __ = client;
        Assert.Equal("unsubscribe homecore/devices/race/c/cmd", broker.Said("race/c/cmd")[^1]);
        // It was put back in the list of devices as well.
        var report = await client.ReconcileDevicesAsync(new[] { "race.a", "race.b", "race.c" });
        Assert.Equal(new[] { "race.c" }, report.UnknownInLive);
    }

    /// <summary>
    /// They were said again at every connect, of a device homeCore no longer
    /// had.
    /// </summary>
    [Fact]
    public async Task TheAlertsOfADeviceThatIsGoneGoWithIt()
    {
        var (broker, client) = await Reconnected(
            async c =>
            {
                await c.RegisterDeviceFullAsync("race.a", "a");
                await c.RegisterDeviceFullAsync("race.b", "b");
                await c.SetAlertsAsync("race.a", new[] { new PluginAlert { Topic = "low_battery", Reason = "Low" } });
                await c.UnregisterDeviceAsync("race.a");
            },
            "subscribe", _ => Task.CompletedTask);
        await using var _ = broker;
        await using var __ = client;
        var said = broker.Said("race/a/alerts");
        Assert.Equal(2, said.Count);
        Assert.Equal("publish homecore/devices/race/a/alerts", said[^1]);
    }

    /// <summary>
    /// A plugin that registers its devices on every connect asked for the
    /// commands of each twice.
    /// </summary>
    [Fact]
    public async Task EachDevicesCommandsAreAskedForOncePerConnection()
    {
        var port = FreePort();
        await using var broker = await Broker.StartAsync(port);
        await using var client = Client(port);
        var connects = 0;
        client.OnConnected += async () =>
        {
            foreach (var d in new[] { "a", "b", "c" })
                await client.RegisterDeviceFullAsync($"race.{d}", d);
            Interlocked.Increment(ref connects);
        };
        await client.ConnectAsync();
        await broker.HangUp();
        await Until(() => Volatile.Read(ref connects) == 2, "the reconnect");
        Assert.Equal(6, broker.Said("subscribe").Count(s => s.EndsWith("/cmd", StringComparison.Ordinal)));
    }

    /// <summary>
    /// The broker says "offline" for the plugin when its connection fails, and
    /// homeCore then held it stopped until the next regular heartbeat.
    /// </summary>
    [Fact]
    public async Task AHeartbeatFollowsAReconnectAndNotTheFirstConnect()
    {
        var port = FreePort();
        await using var broker = await Broker.StartAsync(port);
        await using var client = Client(port);
        await client.ConnectAsync();
        // Once, and not from OnConnected; the regular heartbeat is an hour away.
        await client.EnableManagementAsync(new ManagementOptions { HeartbeatIntervalSecs = 3600 });
        await Task.Delay(1500);
        Assert.Single(broker.Said("/heartbeat"));
        await broker.HangUp();
        await Until(() => broker.Said("/heartbeat").Count == 2, "a heartbeat");
        await Task.Delay(1500);
        Assert.Equal(2, broker.Said("/heartbeat").Count);
    }
}
