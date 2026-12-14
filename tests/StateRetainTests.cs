using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using HomeCore.PluginSdk;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Protocol;
using MQTTnet.Server;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// Cross-device state and the MQTT retain flag, against a broker in this
/// process: the broker's retained copy arrives with <c>retain</c> true, a
/// live report with it false.
/// </summary>
public class StateRetainTests
{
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

    /// <summary>Another plugin, publishing its own device's state.</summary>
    private static async Task<IMqttClient> OwnerAsync(int port)
    {
        var owner = new MqttFactory().CreateMqttClient();
        await owner.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", port)
            .WithClientId("plugin.sensor_owner")
            .Build());
        return owner;
    }

    private static Task Report(IMqttClient owner, string temp) =>
        owner.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("homecore/devices/sensor/hall/state")
            .WithPayload($$"""{"temperature":{{temp}}}""")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .WithRetainFlag(true) // as every plugin publishes state
            .Build());

    private static async Task Until(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException(what);
            await Task.Delay(20);
        }
    }

    [Fact]
    public async Task TheRetainedCopyArrivesAsRetainedAndALiveReportDoesNot()
    {
        var port = FreePort();
        var broker = await StartBrokerAsync(port);
        var owner = await OwnerAsync(port);
        var c = new PluginClient(new PluginOptions
        {
            PluginId = "plugin.retain_test",
            BrokerHost = "127.0.0.1",
            BrokerPort = port,
        });
        try
        {
            await Report(owner, "19.5"); // stored before the consumer subscribes

            var got = new List<(string Device, double Temp, bool Retain)>();
            c.OnStateWithRetain = (id, state, retain) =>
            {
                lock (got) got.Add((id, state.GetProperty("temperature").GetDouble(), retain));
                return Task.CompletedTask;
            };
            await c.ConnectAsync();
            await c.SubscribeStateAsync("sensor.hall");
            await Until(() => { lock (got) return got.Count == 1; }, "the retained copy");

            await Report(owner, "20.5");
            await Until(() => { lock (got) return got.Count == 2; }, "the live report");

            lock (got)
            {
                Assert.Equal(("sensor.hall", 19.5, true), got[0]);
                Assert.Equal(("sensor.hall", 20.5, false), got[1]);
            }
        }
        finally
        {
            await c.StopAsync();
            await owner.DisconnectAsync();
            await broker.StopAsync();
        }
    }

    [Fact]
    public async Task OnStateStillWorksAndIsNotCalledWhenOnStateWithRetainIsSet()
    {
        var port = FreePort();
        var broker = await StartBrokerAsync(port);
        var owner = await OwnerAsync(port);
        var c = new PluginClient(new PluginOptions
        {
            PluginId = "plugin.retain_test2",
            BrokerHost = "127.0.0.1",
            BrokerPort = port,
        });
        try
        {
            var plain = new List<double>();
            c.OnState = (_, state) =>
            {
                lock (plain) plain.Add(state.GetProperty("temperature").GetDouble());
                return Task.CompletedTask;
            };
            await c.ConnectAsync();
            await c.SubscribeStateAsync("sensor.hall");
            await Report(owner, "18");
            await Until(() => { lock (plain) return plain.Count == 1; }, "a state on OnState");

            var withRetain = 0;
            c.OnStateWithRetain = (_, _, _) =>
            {
                Interlocked.Increment(ref withRetain);
                return Task.CompletedTask;
            };
            await Report(owner, "19");
            await Until(() => Volatile.Read(ref withRetain) == 1, "a state on OnStateWithRetain");
            lock (plain) Assert.Single(plain);
        }
        finally
        {
            await c.StopAsync();
            await owner.DisconnectAsync();
            await broker.StopAsync();
        }
    }

    [Fact]
    public async Task APartialUpdateArrivesOnOnStatePartialAndNotOnOnState()
    {
        var port = FreePort();
        var broker = await StartBrokerAsync(port);
        var owner = await OwnerAsync(port);
        var c = new PluginClient(new PluginOptions
        {
            PluginId = "plugin.partial_test",
            BrokerHost = "127.0.0.1",
            BrokerPort = port,
        });
        try
        {
            var whole = 0;
            var parts = new List<(string Device, double Temp)>();
            c.OnState = (_, _) => { Interlocked.Increment(ref whole); return Task.CompletedTask; };
            c.OnStatePartial = (id, patch) =>
            {
                lock (parts) parts.Add((id, patch.GetProperty("temperature").GetDouble()));
                return Task.CompletedTask;
            };
            await c.ConnectAsync();
            await c.SubscribeStateAsync("sensor.hall");
            await Task.Delay(200); // the subscription settles
            await owner.PublishAsync(new MqttApplicationMessageBuilder()
                .WithTopic("homecore/devices/sensor/hall/state/partial")
                .WithPayload("""{"temperature":21.5}""")
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .Build());
            await Until(() => { lock (parts) return parts.Count == 1; }, "the partial");
            lock (parts) Assert.Equal(("sensor.hall", 21.5), parts[0]);
            Assert.Equal(0, whole);
        }
        finally
        {
            await c.StopAsync();
            await owner.DisconnectAsync();
            await broker.StopAsync();
        }
    }
}
