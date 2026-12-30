using System.Reflection;
using System.Text;
using System.Text.Json.Nodes;
using HomeCore.PluginSdk;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// A message larger than homeCore's broker accepts is refused, not sent: the
/// broker hangs up on a client that sends one.
/// </summary>
public class PublishSizeTests
{
    private static (PluginClient, List<(string Topic, string Payload)>) Client()
    {
        var sent = new List<(string, string)>();
        var c = new PluginClient(new PluginOptions { PluginId = "plugin.test" });
        c.PublishSink = (t, p, _) =>
        {
            lock (sent) sent.Add((t, p));
            return Task.CompletedTask;
        };
        return (c, sent);
    }

    // Management without a broker to subscribe on.
    private static void SetManagement(PluginClient c, ManagementOptions options) =>
        typeof(PluginClient).GetField("_mgmt", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(c, options);

    private static readonly string Big = new('x', PluginClient.MaxPublishBytes);

    [Fact]
    public void TheLimitCountsTheWholePacket()
    {
        var topic = "homecore/devices/test/lamp/state";
        var room = PluginClient.MaxPublishBytes - topic.Length - 9;
        Assert.True(PluginClient.Fits(topic, room));
        Assert.False(PluginClient.Fits(topic, room + 1));
    }

    [Fact]
    public async Task AnOversizeStateIsRefusedAndNamesItsTopic()
    {
        var (c, sent) = Client();
        var ex = await Assert.ThrowsAsync<PublishTooLargeException>(
            () => c.PublishStateAsync("test.lamp", new { blob = Big }));
        Assert.Equal("homecore/devices/test/lamp/state", ex.Topic);
        Assert.True(ex.Size > PluginClient.MaxPublishBytes);
        Assert.Empty(sent);

        // Every other publish goes the same way.
        await Assert.ThrowsAsync<PublishTooLargeException>(
            () => c.PublishStatePartialAsync("test.lamp", new { blob = Big }));
        await Assert.ThrowsAsync<PublishTooLargeException>(
            () => c.PublishEventAsync("custom", new { blob = Big }));
        await Assert.ThrowsAsync<PublishTooLargeException>(
            () => c.RegisterDeviceSchemaAsync("test.lamp", new { blob = Big }));
        await Assert.ThrowsAsync<PublishTooLargeException>(
            () => c.PublishCommandResultAsync("test.lamp", false, message: Big));
        await Assert.ThrowsAsync<PublishTooLargeException>(
            () => c.PublishPluginStatusAsync(Big));
        Assert.Empty(sent);
    }

    [Fact]
    public async Task AHeartbeatTooLargeWithItsNoticesGoesOutWithoutThem()
    {
        var (c, sent) = Client();
        SetManagement(c, new ManagementOptions());

        c.Notices.Raise(PluginNotice.Error("huge", Big, "make it smaller"));
        await c.PublishHeartbeatAsync();
        (string Topic, string Payload) beat;
        lock (sent) beat = sent.Last(m => m.Topic.EndsWith("/heartbeat", StringComparison.Ordinal));
        Assert.True(PluginClient.Fits(beat.Topic, Encoding.UTF8.GetByteCount(beat.Payload)));
        var payload = JsonNode.Parse(beat.Payload)!.AsObject();
        Assert.Empty(payload["notices"]!.AsArray());
        Assert.NotNull(payload["instance_id"]);

        // And with them again once they fit.
        c.Notices.Clear("huge");
        c.Notices.Raise(PluginNotice.Error("small", "short", "nothing"));
        await c.PublishHeartbeatAsync();
        lock (sent) beat = sent.Last(m => m.Topic.EndsWith("/heartbeat", StringComparison.Ordinal));
        Assert.Single(JsonNode.Parse(beat.Payload)!["notices"]!.AsArray());
    }

    [Fact]
    public void AnOversizeManagementAnswerBecomesAnErrorForWhoeverAsked()
    {
        var (c, _) = Client();
        var topic = "homecore/plugins/plugin.test/manage/response";
        var small = new JsonObject { ["request_id"] = "r-1", ["status"] = "ok" };
        Assert.Equal(small.ToJsonString(), c.ManagementResponseThatFits(topic, small));

        var big = new JsonObject { ["request_id"] = "r-7", ["status"] = "ok", ["data"] = Big };
        var answer = c.ManagementResponseThatFits(topic, big);
        Assert.True(PluginClient.Fits(topic, Encoding.UTF8.GetByteCount(answer)));
        var parsed = JsonNode.Parse(answer)!.AsObject();
        Assert.Equal("r-7", parsed["request_id"]!.GetValue<string>());
        Assert.Equal("error", parsed["status"]!.GetValue<string>());
        Assert.Contains("more than homeCore's broker accepts", parsed["error"]!.GetValue<string>());
    }

    [Fact]
    public async Task AnOversizeManifestIsNotSentAndWhatFollowsItStillRuns()
    {
        var (c, sent) = Client();
        var caps = new Capabilities { ConfigSchema = new JsonObject { ["description"] = Big } };
        SetManagement(c, new ManagementOptions { Capabilities = caps });
        Assert.NotNull(c.BuildManifest());

        // What every connect and EnableManagementAsync run: it must not throw,
        // or the subscriptions and OnConnected after it would be skipped.
        var publish = typeof(PluginClient).GetMethod(
            "PublishCapabilitiesAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        await (Task)publish.Invoke(c, null)!;
        Assert.Empty(sent);

        // One that fits goes out as before.
        SetManagement(c, new ManagementOptions
        {
            Capabilities = new Capabilities { ConfigSchema = new JsonObject { ["description"] = "small" } },
        });
        await (Task)publish.Invoke(c, null)!;
        Assert.Equal("homecore/plugins/plugin.test/capabilities", Assert.Single(sent).Topic);
    }

    [Fact]
    public async Task AnOversizeStreamEventIsRefusedAndTheStreamStillEnds()
    {
        var (c, sent) = Client();
        var ctx = new StreamContext(c, "r1", "scan");
        await Assert.ThrowsAsync<PublishTooLargeException>(
            () => ctx.ItemAddAsync(new JsonObject { ["blob"] = Big }));
        // A final event that is refused has not ended the stream...
        await Assert.ThrowsAsync<PublishTooLargeException>(
            () => ctx.CompleteAsync(new JsonObject { ["blob"] = Big }));
        Assert.Empty(sent);

        // ...so the SDK's own final event goes out, its message cut to fit.
        await ctx.FinalizeAsync(new InvalidOperationException(new string('é', PluginClient.MaxPublishBytes)));
        var final = JsonNode.Parse(sent[0].Payload)!.AsObject();
        Assert.Equal("error", final["stage"]!.GetValue<string>());
        Assert.Contains("(cut: the whole message was", final["message"]!.GetValue<string>());
        Assert.True(PluginClient.Fits(sent[0].Topic, Encoding.UTF8.GetByteCount(sent[0].Payload)));
        Assert.Equal("", sent[1].Payload); // the retained frame cleared
    }

    [Fact]
    public void AnOversizeLogLineIsCutToItsStart()
    {
        var topic = "homecore/plugins/plugin.test/logs";
        var line = new JsonObject
        {
            ["timestamp"] = "2026-01-01T00:00:00Z",
            ["level"] = "INFO",
            ["target"] = "plugin.test",
            ["message"] = "start " + new string('ü', PluginClient.MaxPublishBytes),
            ["fields"] = new JsonObject { ["body"] = Big },
        };
        var bytes = PluginClient.LogLineThatFits(topic, line);
        Assert.True(PluginClient.Fits(topic, bytes.Length));
        var cut = JsonNode.Parse(bytes)!.AsObject();
        Assert.StartsWith("start üü", cut["message"]!.GetValue<string>());
        Assert.Contains("(cut: this log line was", cut["message"]!.GetValue<string>());
        Assert.False(cut.ContainsKey("fields"));
        Assert.Equal("INFO", cut["level"]!.GetValue<string>());

        var small = new JsonObject { ["message"] = "hello", ["fields"] = new JsonObject { ["a"] = 1 } };
        Assert.Equal(small.ToJsonString(), Encoding.UTF8.GetString(PluginClient.LogLineThatFits(topic, small)));
    }
}
