using System.Text;
using System.Text.Json.Nodes;
using HomeCore.PluginSdk;
using Xunit;

namespace HomeCore.PluginSdk.Tests;

/// <summary>
/// What is held for the broker, made ready to be sent: the same cases as the
/// Rust SDK's outbox/settle/tests.rs.
/// </summary>
public class SettlingTests
{
    private const long Now = 1_000_000_000;
    private const string Own = "homecore/plugins/plugin.x/";
    private const string Device = "homecore/devices/x/";

    private static Unsent.Held Said(int ago, string topic, string body, bool retain = false) =>
        new(0, topic, Encoding.UTF8.GetBytes(body), retain) { Made = Now - ago * 1000L };

    private static Unsent.Held Partial(int ago, string device, string body) =>
        Said(ago, $"{Device}{device}/state/partial", body);

    private static Unsent.Held Whole(int ago, string device, string body) =>
        Said(ago, $"{Device}{device}/state", body, retain: true);

    /// <summary>What is sent of these, as the end of each topic and its payload.</summary>
    private static List<string> Sent(params Unsent.Held[] held) => SentPast(0, held);

    private static List<string> SentPast(int past, params Unsent.Held[] held) =>
        Settling.Settle(held, Now, past, out _)
            .Select(i => i.Held.Topic.Replace(Device, "").Replace(Own, "") + "=" + Encoding.UTF8.GetString(i.Payload))
            .ToList();

    private static IEnumerable<string> States(string device, params string[] bodies) =>
        bodies.Select(b => $"{device}/state/partial={b}");

    private static JsonObject Body(string sent) => (JsonObject)JsonNode.Parse(sent[(sent.IndexOf('=') + 1)..])!;

    [Fact]
    public void WhatIsLessThan30SecondsOldIsSentAsItWasSaid()
    {
        var steps = new[]
        {
            "{\"pushed\":2}", "{\"pushed\":null}", "{\"motion\":true}", "{\"motion\":false}",
            "{\"pushed\":2}", "{\"pushed\":null}",
        };
        Assert.Equal(States("a", steps), Sent(steps.Select(s => Partial(29, "a", s)).ToArray()));
        var wholes = new[] { "{\"open\":true}", "{\"open\":false}", "{\"open\":true}" };
        Assert.Equal(
            wholes.Select(w => "a/state=" + w),
            Sent(wholes.Select(s => Whole(29, "a", s)).ToArray()));
    }

    [Theory]
    [InlineData(40, 40)]
    [InlineData(31, 29)]
    public void AnOldPressIsNotToldAndWhatFollowsIs(int pressed, int cleared)
    {
        var sent = Sent(
            Partial(pressed, "a", "{\"pushed\":2,\"last_button\":2}"),
            Partial(cleared, "a", "{\"pushed\":null}"),
            Partial(5, "a", "{\"pushed\":3}"),
            Partial(5, "a", "{\"pushed\":null}"));
        Assert.DoesNotContain(sent, s => s.Contains("\"pushed\":2", StringComparison.Ordinal));
        Assert.Equal("a/state/partial={\"pushed\":3}", sent[^2]);
        Assert.Contains(sent, s => s.Contains("\"last_button\":2", StringComparison.Ordinal));
    }

    [Fact]
    public void AClearedAttributeStaysInAnOldWholeStateCleared()
    {
        var sent = Sent(Whole(40, "a", "{\"pushed\":2,\"level\":5}"), Partial(20, "a", "{\"pushed\":null}"));
        Assert.Equal("a/state={\"pushed\":null,\"level\":5}", sent[0]);
    }

    [Fact]
    public void AChangeSinceIsStillAChange()
    {
        Assert.Equal(
            States("a", "{\"motion\":false,\"level\":1}", "{\"motion\":true}"),
            Sent(Partial(40, "a", "{\"motion\":false,\"level\":1}"), Partial(20, "a", "{\"motion\":true}")));
    }

    [Fact]
    public void OldStatesAreMadeOne()
    {
        var sent = Sent(
            Partial(90, "a", "{\"on\":true,\"level\":3}"),
            Partial(80, "b", "{\"old\":1}"),
            Partial(70, "a", "{\"level\":4,\"color\":null}"),
            Whole(60, "b", "{\"whole\":true,\"n\":1}"),
            Partial(50, "b", "{\"n\":2,\"since\":2}"));
        Assert.Equal(
            new[]
            {
                "a/state/partial={\"on\":true,\"level\":4,\"color\":null}",
                "b/state={\"whole\":true,\"n\":2,\"since\":2}",
            },
            sent);
    }

    [Theory]
    [InlineData("water_detected", true)]
    [InlineData("water_detected", false)]
    [InlineData("smoke", true)]
    [InlineData("smoke", false)]
    [InlineData("co_detected", true)]
    [InlineData("co_detected", false)]
    public void ALeakIsToldHoweverLongAgoAndSoIsItsEnd(string alarm, bool whole)
    {
        var steps = new[]
        {
            $"{{\"{alarm}\":false,\"battery\":90}}", $"{{\"{alarm}\":false,\"battery\":89}}",
            $"{{\"{alarm}\":true,\"battery\":88}}", $"{{\"{alarm}\":true}}",
            $"{{\"{alarm}\":false}}", $"{{\"{alarm}\":false,\"battery\":87}}",
        };
        var sent = Sent(steps.Select(s => whole ? Whole(300, "a", s) : Partial(300, "a", s)).ToArray())
            .Select(Body).ToList();
        var told = sent.Where(b => b.ContainsKey(alarm)).Select(b => (bool)b[alarm]!).ToList();
        Assert.Equal(new[] { false, true, false }, told.Where((on, n) => n == 0 || told[n - 1] != on));
        Assert.Equal(87, (int)sent[^1]["battery"]!);
        Assert.InRange(told.Count, 3, 4); // the rest is made one
    }

    [Fact]
    public void AnOldMomentaryAttributeIsToldAsKnown()
    {
        const string press = "{\"last_press\":\"On pressed\",\"level\":1,\"_hc\":{\"momentary\":[\"last_press\"]}}";
        Assert.Equal(States("a", press), Sent(Partial(5, "a", press)));
        Assert.Equal(
            States("a", "{\"last_press\":\"On pressed\",\"level\":2,\"_hc\":{\"known\":[\"last_press\"]}}"),
            Sent(Partial(40, "a", press), Partial(35, "a", "{\"level\":2}")));
    }

    /// <summary>
    /// What a button did is not cleared either. A whole state keeps it, called
    /// known.
    /// </summary>
    [Fact]
    public void AnOldButtonPressIsToldAsKnownAndASwitchsPositionAsItIs()
    {
        var sent = Sent(
            Partial(40, "a", "{\"button_2\":\"press\",\"pushed\":2,\"last_button\":2}"),
            Partial(40, "a", "{\"pushed\":null}"),
            Partial(39, "a", "{\"button_2\":\"release\",\"released\":2}"),
            Partial(39, "a", "{\"released\":null}"),
            Partial(5, "a", "{\"button_2\":\"press\"}"));
        Assert.Equal(2, sent.Count);
        Assert.True(JsonNode.DeepEquals(
            Body(sent[0]),
            JsonNode.Parse("{\"last_button\":2,\"pushed\":null,\"button_2\":\"release\",\"released\":null,\"_hc\":{\"known\":[\"button_2\"]}}")),
            sent[0]);
        Assert.Equal("a/state/partial={\"button_2\":\"press\"}", sent[1]);

        const string state = "\"button_2\":\"hold\",\"button_3\":1,\"button_up\":\"x\",\"battery_pct\":80";
        Assert.Equal(
            new[] { $"a/state={{{state},\"_hc\":{{\"known\":[\"button_2\"]}}}}" },
            Sent(Whole(40, "a", $"{{{state}}}")));
        Assert.Equal(new[] { $"a/state={{{state}}}" }, Sent(Whole(5, "a", $"{{{state}}}")));
    }

    [Fact]
    public void WhatOldPartialsRemoveAddsUpAndOldIdsAreNotPutOnNewerChanges()
    {
        const string command = "{\"on\":true,\"correlation_id\":\"r\",\"_hc\":{\"command_id\":\"c\",\"remove\":[\"x\",\"y\",\"z\"]}}";
        const string after = "{\"y\":1,\"_hc\":{\"change\":{\"kind\":\"physical\"},\"remove\":[\"on\",\"w\"]}}";
        Assert.Equal(
            States("a", "{\"y\":1,\"_hc\":{\"change\":{\"kind\":\"physical\"},\"remove\":[\"x\",\"z\",\"on\",\"w\"]}}"),
            Sent(Partial(40, "a", command), Partial(40, "a", after)));
        // Within homeCore's wait, a confirmation is left alone: its id is what
        // confirms the command.
        const string later = "{\"on\":true,\"level\":5}";
        Assert.Equal(States("a", command, later), Sent(Partial(29, "a", command), Partial(29, "a", later)));
    }

    [Fact]
    public void OldStatesThatDoNotAddUpAreAllSent()
    {
        var big = new string('x', PluginClient.MaxPublishBytes * 2 / 3);
        Assert.Equal(2, Sent(Partial(40, "a", $"{{\"k\":\"{big}\"}}"), Partial(40, "a", $"{{\"l\":\"{big}\"}}")).Count);
        Assert.Equal(States("a", "[1]", "{\"n\":2}"), Sent(Partial(40, "a", "[1]"), Partial(40, "a", "{\"n\":2}")));
    }

    [Theory]
    [InlineData(5, 3)]
    [InlineData(300, 2)]
    public void AnActionsLastEventIsToldHoweverOldAndItsTopicCleared(int ago, int kept)
    {
        const string topic = Own + "commands/r/events";
        var sent = Sent(
            Said(ago, topic, "{\"stage\":\"progress\"}", true),
            Said(ago, topic, "{\"stage\":\"complete\"}", true),
            Said(ago, topic, "", true));
        Assert.Equal(new[] { "commands/r/events={\"stage\":\"complete\"}", "commands/r/events=" }, sent.TakeLast(2));
        Assert.Equal(kept, sent.Count);
    }

    [Fact]
    public void TheNewestOfOtherKeptTopicsAtAnyAge()
    {
        const string old = "{\"device_id\":\"x.a\",\"name\":\"Old\"}";
        const string now = "{\"device_id\":\"x.a\",\"name\":\"New\"}";
        const string gone = "{\"device_id\":\"x.a\"}";
        Assert.Equal(
            new[] { $"register={now}", "a/availability=online", "state/set={\"key\":\"k\",\"old\":null}" },
            Sent(
                Said(5, Own + "register", old), Said(5, Device + "a/availability", "offline", true),
                Said(5, Own + "state/set", "{\"key\":\"k\",\"old\":1}"), Said(5, Own + "register", now),
                Said(5, Device + "a/availability", "online", true), Said(5, Own + "state/set", "{\"old\":null}")));
        Assert.Equal(
            new[] { $"unregister={gone}", $"register={now}" },
            Sent(Said(5, Own + "register", old), Said(5, Own + "unregister", gone), Said(5, Own + "register", now)));
    }

    [Fact]
    public void AnOldEventOrCommandResultIsNotSent()
    {
        List<string> Messages(int ago) => Sent(
            Said(ago, "homecore/events/device_button", "{}"),
            Said(ago, Device + "a/cmd/result", "{}"),
            Whole(ago, "a", "{}"));
        Assert.Equal(3, Messages(29).Count);
        Assert.Single(Messages(31));
    }

    [Fact]
    public void TheOldestStepsAreMadeOneToMakeRoom()
    {
        var steps = Enumerable.Range(0, 10).Select(n => Partial(5, "a", $"{{\"n\":{n}}}")).ToArray();
        Assert.Equal(States("a", "{\"n\":7}", "{\"n\":8}", "{\"n\":9}"), SentPast(8, steps));
    }
}
