using System.Reflection;
using System.Text;
using System.Text.Json;
using HomeCore.PluginSdk;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Packets;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// Which commands are not handed to the plugin, and what homeCore is told of
/// one that failed. The codes and words are the Rust SDK's.
/// </summary>
public class CommandTests
{
    internal sealed class Lines : ILogger
    {
        private readonly List<(LogLevel Level, string Text)> _lines = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            lock (_lines) _lines.Add((logLevel, formatter(state, exception)));
        }

        public List<string> All
        {
            get { lock (_lines) return _lines.Select(l => l.Text).ToList(); }
        }

        public List<string> Warnings
        {
            get { lock (_lines) return _lines.Where(l => l.Level >= LogLevel.Warning).Select(l => l.Text).ToList(); }
        }
    }

    private sealed class Rig
    {
        public PluginClient Client { get; }
        public Lines Log { get; } = new();
        public List<string> Taken { get; } = new();
        private readonly List<(string Topic, string Payload)> _published = new();

        public Rig()
        {
            Client = new PluginClient(new PluginOptions { PluginId = "plugin.test" }, Log);
            Client.PublishSink = (t, p, _) =>
            {
                lock (_published) _published.Add((t, p));
                return Task.CompletedTask;
            };
            Client.OnCommand += (_, payload) =>
            {
                Taken.Add(payload.GetRawText());
                return Task.CompletedTask;
            };
        }

        public List<string> Results
        {
            get
            {
                lock (_published)
                    return _published.Where(p => p.Topic.EndsWith("/cmd/result", StringComparison.Ordinal))
                        .Select(p => p.Payload).ToList();
            }
        }

        public List<string> Answers
        {
            get
            {
                lock (_published)
                    return _published.Where(p => p.Topic.EndsWith("/manage/response", StringComparison.Ordinal))
                        .Select(p => p.Payload).ToList();
            }
        }

        /// <summary>Management on, with no broker to turn it on with.</summary>
        public void Manage() => typeof(PluginClient)
            .GetField("_mgmt", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(Client, new ManagementOptions());

        /// <summary>Deliver a message the way the broker does.</summary>
        public async Task Deliver(string topic, string payload, bool retain = false)
        {
            var msg = new MqttApplicationMessageBuilder()
                .WithTopic(topic).WithPayload(Encoding.UTF8.GetBytes(payload)).WithRetainFlag(retain).Build();
            var args = new MqttApplicationMessageReceivedEventArgs(
                "plugin.test", msg, new MqttPublishPacket(), (_, _) => Task.CompletedTask);
            await ((Task)typeof(PluginClient)
                .GetMethod("HandleMessageAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(Client, new object[] { args })!).WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    private const string Topic = "homecore/devices/light/a/cmd";
    private const string Command = """{"on":true,"_hc":{"command_id":"c-9"}}""";
    private const string Refused =
        """{"ok":false,"code":"stopping","message":"The plugin is stopping and did not take this command","command_id":"c-9"}""";

    /// <summary>
    /// The broker sends a command someone published retained again at every
    /// reconnect, and it was run each time.
    /// </summary>
    [Fact]
    public async Task ARetainedCommandIsNotRun()
    {
        var rig = new Rig();
        await rig.Client.SubscribeCommandsAsync("light.a");
        await rig.Deliver(Topic, Command, retain: true);
        Assert.Empty(rig.Taken);
        Assert.Contains("should clear the topic", Assert.Single(rig.Log.Warnings));
        await rig.Deliver(Topic, Command);
        Assert.Equal(new[] { Command }, rig.Taken);
    }

    /// <summary>
    /// As in the Rust SDK; it used to be handed on as {"raw": …}, and one with
    /// a line break in it threw.
    /// </summary>
    [Fact]
    public async Task ACommandThatIsNotJsonIsIgnoredAndSaid()
    {
        var rig = new Rig();
        await rig.Client.SubscribeCommandsAsync("light.a");
        await rig.Deliver(Topic, "not\njson");
        Assert.Empty(rig.Taken);
        Assert.Contains("is not JSON", Assert.Single(rig.Log.Warnings));
    }

    /// <summary>
    /// It was handed to the plugin and could undo what OnStop had just left
    /// safe.
    /// </summary>
    [Fact]
    public async Task ACommandThatArrivesWhileStoppingIsRefusedAndAnswered()
    {
        var rig = new Rig();
        await rig.Client.SubscribeCommandsAsync("light.a");
        // While the plugin's own hook is at work, and after it.
        rig.Client.OnStop = () => rig.Deliver(Topic, Command);
        await rig.Client.StopAsync();
        await rig.Deliver(Topic, Command);
        Assert.Empty(rig.Taken);
        Assert.Equal(new[] { Refused, Refused }, rig.Results);
        Assert.Equal(0, rig.Client.DroppedCommands);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACommandWhoseHandlerThrowsIsAnsweredAsFailed(bool async)
    {
        // The first of two: its task used to be thrown away.
        var failing = new PluginClient(new PluginOptions { PluginId = "plugin.test" });
        var results = new List<string>();
        failing.PublishSink = (t, p, _) => { results.Add($"{t} {p}"); return Task.CompletedTask; };
        failing.OnCommand += async
            ? async (_, _) => { await Task.Yield(); throw new InvalidOperationException("boom"); }
            : (_, _) => throw new InvalidOperationException("boom");
        failing.OnCommand += (_, _) => Task.CompletedTask;
        await failing.DispatchCommandAsync("light.a", JsonDocument.Parse(Command).RootElement);
        Assert.Equal(
            """homecore/devices/light/a/cmd/result {"ok":false,"code":"internal","message":"The plugin failed while handling this command","command_id":"c-9"}""",
            Assert.Single(results));
        Assert.Equal(1, failing.DroppedCommands);
    }

    [Fact]
    public async Task AStateThatIsNotJsonIsSaidAndAClearedOneIsNot()
    {
        var rig = new Rig();
        var seen = 0;
        rig.Client.OnState = (_, _) => { seen++; return Task.CompletedTask; };
        await rig.Deliver("homecore/devices/other/a/state", "");
        await rig.Deliver("homecore/devices/other/a/state", "{");
        Assert.Contains("homecore/devices/other/a/state", Assert.Single(rig.Log.Warnings));
        Assert.Equal(0, seen);
    }

    /// <summary>
    /// An action that takes a minute kept every later command waiting, and the
    /// cancel for it.
    /// </summary>
    [Fact]
    public async Task ACommandIsTakenWhileAnActionIsAtWork()
    {
        var rig = new Rig();
        await rig.Client.SubscribeCommandsAsync("light.a");
        rig.Manage();
        var done = new TaskCompletionSource();
        rig.Client.OnAction = async (_, _, _) =>
        {
            await done.Task;
            return new System.Text.Json.Nodes.JsonObject();
        };
        const string manage = "homecore/plugins/plugin.test/manage/cmd";
        await rig.Deliver(manage, """{"action":"install","request_id":"r1"}""");
        await rig.Deliver(Topic, Command);
        Assert.Single(rig.Taken);
        Assert.Empty(rig.Answers);
        done.SetResult();
        for (var i = 0; i < 500 && rig.Answers.Count == 0; i++) await Task.Delay(10);
        Assert.Contains("r1", Assert.Single(rig.Answers));
    }

    [Theory]
    [InlineData("off", "ok", LogLevel.None)]
    [InlineData("warn", "ok", LogLevel.Warning)]
    [InlineData("loud", "error", LogLevel.Debug)]
    public async Task ALogLevelIsTakenOrRefused(string level, string status, LogLevel then)
    {
        var rig = new Rig();
        rig.Manage();
        rig.Client.EnableLogForwarding(LogLevel.Debug);
        await rig.Deliver(
            "homecore/plugins/plugin.test/manage/cmd",
            $$"""{"action":"set_log_level","request_id":"r1","level":"{{level}}"}""");
        Assert.Contains($"\"status\":\"{status}\"", Assert.Single(rig.Answers));
        Assert.Equal(then, rig.Client.LogForwardMinLevel);
    }

    [Fact]
    public async Task AHandlerThatHoldsUpTheLoopIsSaidOnceWithoutValues()
    {
        var rig = new Rig();
        rig.Client.SlowHandler = TimeSpan.FromMilliseconds(200);
        await rig.Client.SubscribeCommandsAsync("light.a");
        rig.Client.OnCommand += (_, c) => Task.Delay(c.TryGetProperty("wait", out var w) ? w.GetInt32() : 0);
        rig.Client.OnState = (_, _) => Task.Delay(300);
        await rig.Deliver(Topic, """{"code":"4711"}""");
        Assert.Empty(rig.Log.Warnings);
        for (var i = 0; i < 2; i++) await rig.Deliver(Topic, """{"code":"4711","wait":300,"_hc":{}}""");
        await rig.Deliver("homecore/devices/other/a/state", "{}");
        Assert.Equal(2, rig.Log.Warnings.Count);
        Assert.Contains("a command to device light.a (code, wait)", rig.Log.Warnings[0]);
        Assert.DoesNotContain("4711", rig.Log.Warnings[0]);
        Assert.Contains("homecore/devices/other/a/state", rig.Log.Warnings[1]);
    }

    /// <summary>
    /// A progress from another task, past its look at whether the stream had
    /// ended, was sent after the topic was cleared and stayed there for good.
    /// </summary>
    [Fact]
    public async Task NothingIsReportedOnAStreamAfterItsEnd()
    {
        for (var round = 0; round < 200; round++)
        {
            var sent = new List<string>();
            var client = new PluginClient(new PluginOptions { PluginId = "plugin.test" });
            client.PublishSink = (_, p, _) => { lock (sent) sent.Add(p); return Task.CompletedTask; };
            var ctx = new StreamContext(client, "r1", "scan");
            using var go = new Barrier(4);
            var reporting = Enumerable.Range(0, 3).Select(_ => Task.Run(async () =>
            {
                go.SignalAndWait();
                try { for (var i = 0; i < 50; i++) await ctx.ProgressAsync(i); }
                catch (StreamTerminatedException) { }
            })).ToList();
            await Task.Run(() => go.SignalAndWait());
            await ctx.CompleteAsync();
            await ctx.FinalizeAsync(null);
            await Task.WhenAll(reporting);
            lock (sent) Assert.Equal("", sent[^1]);
        }
    }

    [Theory]
    [InlineData("5")]
    [InlineData("""{"_hc":1}""")]
    public void ACommandOfAnyShapeHasAChange(string command)
    {
        var client = new PluginClient(new PluginOptions { PluginId = "plugin.test" });
        var change = client.ChangeFromCommand(JsonDocument.Parse(command).RootElement);
        Assert.Equal("homecore", change["kind"]!.GetValue<string>());
    }

    /// <summary>
    /// homeCore takes a state as a sign of life: one published for a device
    /// just called offline had it read online, with nothing to say why.
    /// </summary>
    [Fact]
    public async Task AStateThatMakesAnOfflineDeviceReadOnlineIsSaidOnce()
    {
        var log = new Lines();
        var c = new PluginClient(new PluginOptions { PluginId = "plugin.brought_online" }, log)
        {
            PublishSink = (_, _, _) => Task.CompletedTask,
        };
        int Said() => log.All.Count(l => l.Contains("last said is offline"));
        await c.PublishAvailabilityAsync("light.01", false);
        await c.PublishStateAsync("light.02", new { on = true });
        Assert.Equal(0, Said());
        await c.PublishStatePartialAsync("light.01", new { on = true });
        await c.PublishStateAsync("light.01", new { on = true });
        Assert.Equal(1, Said());
        await c.PublishAvailabilityAsync("light.01", false);
        await c.PublishAvailabilityAsync("light.01", true);
        await c.PublishStateAsync("light.01", new { on = true });
        Assert.Equal(1, Said());
    }
}
