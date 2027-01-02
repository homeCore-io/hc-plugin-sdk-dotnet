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
/// A plugin handler that throws while answering a management request still
/// gets the request a reply, and the next request is answered as usual — as
/// the Rust SDK does for a handler that panics.
/// </summary>
public class HandlerFailureTests
{
    private static readonly BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

    private static (PluginClient, List<(string Topic, string Payload)>) NewClient(
        Capabilities? caps = null)
    {
        var c = new PluginClient(new PluginOptions { PluginId = "plugin.test" });
        var published = new List<(string, string)>();
        c.PublishSink = (t, p, _) =>
        {
            lock (published) published.Add((t, p));
            return Task.CompletedTask;
        };
        var opts = new ManagementOptions { Capabilities = caps };
        typeof(PluginClient).GetField("_mgmt", Private)!.SetValue(c, opts);
        if (caps is not null)
            typeof(Capabilities).GetProperty("PluginId", Private)!.SetValue(caps, c.PluginId);
        return (c, published);
    }

    /// <summary>Deliver a management command the way the broker does.</summary>
    private static async Task<JsonObject> Deliver(
        PluginClient c, List<(string Topic, string Payload)> published, string json)
    {
        var msg = new MqttApplicationMessageBuilder()
            .WithTopic("homecore/plugins/plugin.test/manage/cmd")
            .WithPayload(Encoding.UTF8.GetBytes(json))
            .Build();
        var args = new MqttApplicationMessageReceivedEventArgs(
            "plugin.test", msg, new MqttPublishPacket(), (_, _) => Task.CompletedTask);
        int before;
        lock (published) before = published.Count;
        var handle = (Task)typeof(PluginClient).GetMethod("HandleMessageAsync", Private)!
            .Invoke(c, new object[] { args })!;
        var finished = await Task.WhenAny(handle, Task.Delay(TimeSpan.FromSeconds(5)));
        Assert.True(finished == handle, "the handler hung");
        await handle;
        List<(string Topic, string Payload)> Replies()
        {
            lock (published)
                return published.Skip(before)
                    .Where(p => p.Topic == "homecore/plugins/plugin.test/manage/response")
                    .ToList();
        }
        // An action is answered from a task of its own.
        await Until(() => Replies().Count > 0, "a reply");
        return JsonNode.Parse(Assert.Single(Replies()).Payload)!.AsObject();
    }

    private static void AssertFailed(
        JsonObject reply, string action, string requestId, string message)
    {
        Assert.Equal("error", reply["status"]!.GetValue<string>());
        Assert.Equal(requestId, reply["request_id"]!.GetValue<string>());
        Assert.Equal(
            $"the plugin failed while handling {action}: {message}",
            reply["error"]!.GetValue<string>());
    }

    private static async Task AssertNextIsAnswered(
        PluginClient c, List<(string Topic, string Payload)> published)
    {
        var reply = await Deliver(c, published, """{"action":"ping","request_id":"next"}""");
        Assert.Equal("ok", reply["status"]!.GetValue<string>());
        Assert.Equal("next", reply["request_id"]!.GetValue<string>());
    }

    [Fact]
    public async Task AThrowingManagementCommandHandlerStillGetsAReply()
    {
        var (c, published) = NewClient();
        var fail = true;
        c.OnManagementCommand += (action, _) =>
        {
            if (fail) throw new InvalidOperationException("custom handler blew up");
            return Task.FromResult<JsonObject?>(
                new JsonObject { ["request_id"] = "f", ["status"] = "ok" });
        };
        AssertFailed(
            await Deliver(c, published, """{"action":"boom_sync","request_id":"s1"}"""),
            "boom_sync", "s1", "custom handler blew up");
        await AssertNextIsAnswered(c, published);
        fail = false;
        var fine = await Deliver(c, published, """{"action":"fine","request_id":"f"}""");
        Assert.Equal("ok", fine["status"]!.GetValue<string>());
    }

    [Fact]
    public async Task AnAsyncManagementCommandHandlerThatThrowsStillGetsAReply()
    {
        var (c, published) = NewClient();
        c.OnManagementCommand += async (_, _) =>
        {
            await Task.Yield();
            throw new InvalidOperationException("async handler blew up");
        };
        AssertFailed(
            await Deliver(c, published, """{"action":"boom_async","request_id":"a1"}"""),
            "boom_async", "a1", "async handler blew up");
        await AssertNextIsAnswered(c, published);
    }

    [Fact]
    public async Task AThrowingSetConfigHandlerStillGetsAReply()
    {
        var path = Path.GetTempFileName();
        try
        {
            var (c, published) = NewClient();
            typeof(PluginClient).GetField("_mgmt", Private)!
                .SetValue(c, new ManagementOptions { ConfigPath = path });
            c.OnSetConfig = _ => throw new InvalidOperationException("set_config blew up");
            AssertFailed(
                await Deliver(
                    c, published, """{"action":"set_config","request_id":"c1","config":{"a":1}}"""),
                "set_config", "c1", "set_config blew up");
            await AssertNextIsAnswered(c, published);
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public async Task ALongFailureMessageIsCutShort()
    {
        var (c, published) = NewClient();
        c.OnManagementCommand += (_, _) => throw new InvalidOperationException(new string('x', 5000));
        var reply = await Deliver(c, published, """{"action":"long","request_id":"l1"}""");
        var error = reply["error"]!.GetValue<string>();
        Assert.StartsWith("the plugin failed while handling long: xxx", error);
        Assert.Equal(
            "the plugin failed while handling long: ".Length + PluginClient.MaxFailureMessage + 1,
            error.Length);
        await AssertNextIsAnswered(c, published);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AThrowingActionHandlerStillGetsAnErrorReply(bool async)
    {
        // Already caught nearer the handler; its text is kept.
        var (c, published) = NewClient();
        c.OnAction = async
            ? async (_, _, _) =>
            {
                await Task.Yield();
                throw new InvalidOperationException("action blew up");
            }
        : (_, _, _) => throw new InvalidOperationException("action blew up");
        var reply = await Deliver(c, published, """{"action":"boom","request_id":"r1"}""");
        Assert.Equal("error", reply["status"]!.GetValue<string>());
        Assert.Equal("r1", reply["request_id"]!.GetValue<string>());
        Assert.Equal("action failed: action blew up", reply["error"]!.GetValue<string>());
        await AssertNextIsAnswered(c, published);
    }

    [Fact]
    public async Task AThrowingApiAccessHookStillGetsAReply()
    {
        // As in the Rust and JS SDKs: the grant is kept, the reply is ok, the
        // exception is logged.
        var (c, published) = NewClient();
        c.OnApiAccess = (_, _, _) => throw new InvalidOperationException("hook blew up");
        var reply = await Deliver(
            c, published, """{"action":"api_access","request_id":"k1","url":"http://h/api/v1","key":"k"}""");
        Assert.Equal("ok", reply["status"]!.GetValue<string>());
        Assert.Equal("k1", reply["request_id"]!.GetValue<string>());
        Assert.Equal("http://h/api/v1", c.ApiAccess?.Url);
        await AssertNextIsAnswered(c, published);
    }

    // ── streaming ────────────────────────────────────────────────────────

    private static Capabilities Streaming() => new()
    {
        Actions = new[] { new PluginAction { Id = "chat", Label = "Chat", Stream = true } },
    };

    private static int ActiveStreams(PluginClient c)
    {
        var lk = typeof(PluginClient).GetField("_streamsLock", Private)!.GetValue(c)!;
        var map = (System.Collections.IDictionary)typeof(PluginClient)
            .GetField("_activeStreams", Private)!.GetValue(c)!;
        lock (lk) return map.Count;
    }

    private static async Task Until(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException(what);
            await Task.Delay(10);
        }
    }

    [Fact]
    public async Task AThrowingStreamingActionEndsWithAnErrorEventAndIsNoLongerActive()
    {
        var (c, published) = NewClient(Streaming());
        c.OnAction = async (_, _, _) =>
        {
            await Task.Yield();
            throw new InvalidOperationException("stream blew up");
        };
        var accepted = await Deliver(c, published, """{"action":"chat","request_id":"s1"}""");
        Assert.Equal("accepted", accepted["status"]!.GetValue<string>());
        var topic = accepted["stream_topic"]!.GetValue<string>();

        await Until(() => ActiveStreams(c) == 0, "the stream to be removed");
        List<string> events;
        lock (published)
            events = published.Where(p => p.Topic == topic).Select(p => p.Payload).ToList();
        var error = JsonNode.Parse(events.First(e => e.Length > 0))!.AsObject();
        Assert.Equal("error", error["stage"]!.GetValue<string>());
        Assert.Contains("stream blew up", error["message"]!.GetValue<string>());
        Assert.Equal("", events[^1]); // the retained frame cleared

        await AssertNextIsAnswered(c, published);
    }

    [Fact]
    public async Task AStreamWhoseLastEventCannotBeSentIsStillNoLongerActive()
    {
        var (c, published) = NewClient(Streaming());
        c.OnAction = (_, _, _) => throw new InvalidOperationException("stream blew up");
        // The broker is gone by the time the stream ends.
        const string topic = "homecore/plugins/plugin.test/commands/s1/events";
        var sink = c.PublishSink!;
        c.PublishSink = (t, p, r) =>
            t == topic ? throw new InvalidOperationException("not connected") : sink(t, p, r);

        var unobserved = 0;
        EventHandler<UnobservedTaskExceptionEventArgs> count = (_, _) =>
            Interlocked.Increment(ref unobserved);
        TaskScheduler.UnobservedTaskException += count;
        try
        {
            var accepted = await Deliver(c, published, """{"action":"chat","request_id":"s1"}""");
            Assert.Equal("accepted", accepted["status"]!.GetValue<string>());
            Assert.Equal(topic, accepted["stream_topic"]!.GetValue<string>());
            await Until(() => ActiveStreams(c) == 0, "the stream to be removed");
            GC.Collect();
            GC.WaitForPendingFinalizers();
            Assert.Equal(0, Volatile.Read(ref unobserved));
        }
        finally { TaskScheduler.UnobservedTaskException -= count; }
        await AssertNextIsAnswered(c, published);
    }
}
