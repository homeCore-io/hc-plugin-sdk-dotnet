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

    [Theory]
    [InlineData("5")]
    [InlineData("""{"_hc":1}""")]
    public void ACommandOfAnyShapeHasAChange(string command)
    {
        var client = new PluginClient(new PluginOptions { PluginId = "plugin.test" });
        var change = client.ChangeFromCommand(JsonDocument.Parse(command).RootElement);
        Assert.Equal("homecore", change["kind"]!.GetValue<string>());
    }
}
