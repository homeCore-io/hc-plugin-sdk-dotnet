using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using HomeCore.PluginSdk;
using MQTTnet;
using MQTTnet.Server;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

public class StoppingTests
{
    private static (PluginClient, List<string>) Client()
    {
        var said = new List<string>();
        var c = new PluginClient(new PluginOptions { PluginId = "plugin.test" });
        c.PublishSink = (t, p, r) =>
        {
            lock (said) said.Add($"{t} {p} retain={r}");
            return Task.CompletedTask;
        };
        return (c, said);
    }

    [Fact]
    public async Task OnStopRunsThenEveryDeviceAndThePluginGoOffline()
    {
        var (c, said) = Client();
        await c.SubscribeCommandsAsync("light.b");
        await c.SubscribeCommandsAsync("light.a");
        c.OnStop = () => c.PublishAvailabilityAsync("heat.a", false);

        var run = c.RunAsync();
        await c.StopAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(1)); // RunAsync returns

        Assert.Equal(new[]
        {
            "homecore/devices/heat/a/availability offline retain=True",
            "homecore/devices/light/a/availability offline retain=True",
            "homecore/devices/light/b/availability offline retain=True",
            "homecore/plugins/plugin.test/status offline retain=True",
        }, said);

        // A second SIGTERM, or StopAsync after Ctrl-C, says nothing again.
        await c.StopAsync();
        Assert.Equal(4, said.Count);
    }

    /// <summary>
    /// A program that ends by cancelling the token RunAsync was given returned
    /// from it at once: OnStop did not run and every device read online.
    /// </summary>
    [Fact]
    public async Task CancellingRunAsyncStopsThePlugin()
    {
        var (c, said) = Client();
        await c.SubscribeCommandsAsync("light.a");
        var ran = false;
        c.OnStop = () => { ran = true; return Task.CompletedTask; };
        using var cts = new CancellationTokenSource();
        var run = c.RunAsync(cts.Token);
        cts.Cancel();
        await run.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.True(ran);
        Assert.Contains("homecore/devices/light/a/availability offline retain=True", said);
    }

    [Fact]
    public async Task AnOnStopThatThrowsOrHangsStillMarksDevicesOffline()
    {
        var (throws, said) = Client();
        await throws.SubscribeCommandsAsync("light.a");
        throws.OnStop = () => throw new InvalidOperationException("hook failed");
        await throws.StopAsync();
        Assert.Contains("homecore/devices/light/a/availability offline retain=True", said);

        var (hangs, said2) = Client();
        await hangs.SubscribeCommandsAsync("light.a");
        hangs.OnStop = () => Task.Delay(Timeout.Infinite);
        var t0 = DateTime.UtcNow;
        await hangs.StopAsync();
        Assert.True(DateTime.UtcNow - t0 < TimeSpan.FromMilliseconds(1500));
        Assert.Contains("homecore/plugins/plugin.test/status offline retain=True", said2);
    }

    /// <summary>
    /// Passes bytes on after <paramref name="delay"/> each way, as a network
    /// does: what is sent together arrives together.
    /// </summary>
    private static async Task Relay(TcpListener listener, int port, TimeSpan delay)
    {
        using var near = await listener.AcceptTcpClientAsync();
        using var far = new TcpClient();
        await far.ConnectAsync(IPAddress.Loopback, port);
        near.NoDelay = far.NoDelay = true;
        async Task Pass(NetworkStream from, NetworkStream to)
        {
            var late = Channel.CreateUnbounded<(DateTime Due, byte[] Bytes)>();
            var writing = Task.Run(async () =>
            {
                await foreach (var (due, bytes) in late.Reader.ReadAllAsync())
                {
                    var wait = due - DateTime.UtcNow;
                    if (wait > TimeSpan.Zero) await Task.Delay(wait);
                    await to.WriteAsync(bytes);
                }
            });
            var buffer = new byte[64 * 1024];
            int n;
            while ((n = await from.ReadAsync(buffer)) > 0)
                late.Writer.TryWrite((DateTime.UtcNow + delay, buffer[..n]));
            late.Writer.Complete();
            await writing;
        }
        await Task.WhenAny(
            Pass(near.GetStream(), far.GetStream()), Pass(far.GetStream(), near.GetStream()));
    }

    /// <summary>
    /// One after the other's acknowledgement, over a network, the devices of a
    /// large plugin were not all marked when its 1.8 seconds were up.
    /// </summary>
    [Fact]
    public async Task TheGoodbyeOfManyDevicesIsOneRoundTrip()
    {
        var port = FreePort();
        using var server = new MqttFactory().CreateMqttServer(new MqttServerOptionsBuilder()
            .WithDefaultEndpoint().WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
            .WithDefaultEndpointPort(port).Build());
        var offline = 0;
        server.InterceptingPublishAsync += e =>
        {
            if (e.ApplicationMessage.Topic.EndsWith("/availability", StringComparison.Ordinal))
                Interlocked.Increment(ref offline);
            return Task.CompletedTask;
        };
        await server.StartAsync();
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        _ = Relay(listener, port, TimeSpan.FromMilliseconds(5));

        await using var c = new PluginClient(new PluginOptions
        {
            PluginId = "plugin.many",
            BrokerHost = "127.0.0.1",
            BrokerPort = ((IPEndPoint)listener.LocalEndpoint).Port,
        });
        // Before the connection, which then subscribes to all of them.
        for (var i = 0; i < 300; i++) await c.SubscribeCommandsAsync($"many.d{i}");
        await c.ConnectAsync();

        var started = Stopwatch.GetTimestamp();
        await c.StopAsync();
        var took = Stopwatch.GetElapsedTime(started);
        Assert.Equal(300, Volatile.Read(ref offline));
        Assert.True(took < PluginClient.StopDeadline, $"took {took.TotalSeconds:0.00} s");
        listener.Stop();
    }

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>
    /// With no connection, each device's goodbye was tried, failed and logged.
    /// </summary>
    [Fact]
    public async Task StoppingWithNoConnectionIsQuietAndQuick()
    {
        var log = new CommandTests.Lines();
        await using var c = new PluginClient(
            new PluginOptions { PluginId = "plugin.test", BrokerHost = "127.0.0.1", BrokerPort = 1 }, log);
        for (var i = 0; i < 20; i++) await c.SubscribeCommandsAsync($"light.d{i}");
        await c.StopAsync().WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Empty(log.Warnings);
    }
}
