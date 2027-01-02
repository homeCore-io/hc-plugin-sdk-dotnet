# hc-plugin-sdk-dotnet

[![CI](https://github.com/homeCore-io/hc-plugin-sdk-dotnet/actions/workflows/ci.yml/badge.svg)](https://github.com/homeCore-io/hc-plugin-sdk-dotnet/actions/workflows/ci.yml)

Write a [homeCore](https://github.com/homeCore-io/homeCore) plugin in .NET.

Create a `PluginClient`, say what your devices are, handle commands. The SDK
covers the MQTT connection, registration, the management protocol, notices,
alerts, capability actions and the plugin's own screens.

The guide for plugin authors is at
https://homecore.io/docs/plugins/developing-plugins

## Your first plugin

homeCore starts a plugin with one argument, the path of its config file, and
writes a `[homecore]` table into that file with everything needed to log in to
its broker:

```toml
[homecore]
broker_host = "127.0.0.1"
broker_port = 1883
plugin_id   = "plugin.mylight"
password    = "..."
```

This SDK has no config loader, so the plugin reads the file itself. Any TOML
parser works; this uses [Tomlyn](https://www.nuget.org/packages/Tomlyn) 1.0 or
later, and logs to the console:

```bash
dotnet new console -o hc-mylight
cd hc-mylight
dotnet add reference ../hc-plugin-sdk-dotnet/HomeCoreSdk.csproj
dotnet add package Tomlyn
dotnet add package Microsoft.Extensions.Logging.Console
```

```csharp
using System.Text.Json.Nodes;
using HomeCore.PluginSdk;
using Microsoft.Extensions.Logging;
using Tomlyn;
using Tomlyn.Model;

// homeCore starts a plugin as `<binary> <config path>`.
if (args.Length < 1)
{
    Console.Error.WriteLine("usage: hc-mylight <config.toml>");
    return 2;
}
var configPath = args[0];
var config = TomlSerializer.Deserialize<TomlTable>(File.ReadAllText(configPath))!;
var hc = (TomlTable)config["homecore"]!;

using var logs = LoggerFactory.Create(b => b.AddConsole());

var client = new PluginClient(new PluginOptions
{
    PluginId = (string)hc["plugin_id"],
    BrokerHost = hc.TryGetValue("broker_host", out var host) ? (string)host : null,
    BrokerPort = hc.TryGetValue("broker_port", out var port) ? (int)(long)port : null,
    Password = hc.TryGetValue("password", out var password) ? (string)password : null,
}, logs.CreateLogger("mylight"));

client.OnConnected += async () =>
{
    await client.EnableManagementAsync(new ManagementOptions
    {
        Version = "1.0.0",
        ConfigPath = configPath,
    });
    var lamp = client.DeviceId("desk_lamp"); // "mylight.desk_lamp"
    await client.RegisterDeviceFullAsync(lamp, "Desk Lamp", deviceType: "light");
    await client.PublishAvailabilityAsync(lamp, true);
    await client.PublishStateAsync(lamp, new { on = false, brightness_pct = 0 });
};

client.OnCommand += async (deviceId, payload) =>
{
    // Do whatever the real device needs, then publish what actually happened:
    // homeCore never writes device state itself.
    var state = new JsonObject { ["on"] = payload.GetProperty("on").GetBoolean() };
    await client.PublishStateForCommandAsync(deviceId, state, payload, "mylight");
};

await client.ConnectAsync();
await client.RunAsync();
return 0;
```

Take the plugin id from `plugin_id`: homeCore minted the password for that id,
and the broker refuses any other. Keep your own settings in other tables of the
same file, and pass `ConfigPath` to `EnableManagementAsync` so homeCore's
config editor edits that same file.

`PluginOptions` left unset fall back to the `HC_BROKER_HOST` /
`HC_BROKER_PORT` / `HC_PLUGIN_PASSWORD` environment variables, which are for
running a plugin by hand without a config file.

## Installing

Targets **net10.0**, so it runs on .NET 10 and later.

### Working inside the homeCore workspace

If you cloned the whole workspace (`core/`, `plugins/`, `sdks/` side by
side, with `hc-scripts/workspace-clone.sh`), install from the checkout. Your
plugin then picks up SDK edits with no commit, tag or reinstall in between,
which is what you want while developing the two together.

```bash
# from your plugin's directory, e.g. plugins/hc-mything/
dotnet add reference ../../sdks/hc-plugin-sdk-dotnet/HomeCoreSdk.csproj
```

A project reference builds the SDK from source as part of your build, so an
edit in `sdks/hc-plugin-sdk-dotnet` takes effect on the next `dotnet build`.

### From a release

Nothing is published to NuGet yet, and NuGet can't install from git, so install
from the GitHub tag: clone it beside your plugin's project and add a project
reference.

```bash
# from the folder that holds your plugin's project folder
git clone --branch v0.4.19 https://github.com/homeCore-io/hc-plugin-sdk-dotnet
cd hc-mylight
dotnet add reference ../hc-plugin-sdk-dotnet/HomeCoreSdk.csproj
```

Keep your project in its own folder beside the SDK's, never inside it: the
SDK's project file compiles every `.cs` file under its folder, so a plugin
created there gets built into the library.

## How a plugin fits into homeCore

Everything travels over MQTT. Your plugin owns its devices' state; homeCore owns
the rules and the UI.

```
your device  ←→  your plugin  ──state──▶  homeCore  ──▶  rules, UI, history
                              ◀──cmd────
```

Four consequences worth internalising:

1. **Publish what happened, not what was asked.** A command is a request. If the
   bulb refuses, publish the state it is actually in. That is why the UI can
   show a light as off after a failed command instead of lying.
2. **Register in `OnConnected`.** It fires on every connect, so a reconnect
   re-registers and re-subscribes. See "When the connection drops" below.
3. **You only see your own devices.** Registering a device subscribes to that
   device's command topic and nothing else.
4. **Use homeCore's names and units.** A shared idea has one name, one unit:
   `on`, `brightness_pct` (0–100), `color_temp` (kelvin), `transition_ms`,
   `open` (`true` = open), `occupied`, `battery_pct`, `humidity`,
   `illuminance` (lux), temperatures in **°C**, and the rest of the table in
   `core/crates/hc-types/src/device_vocabulary.rs`. Convert from the device's
   own scale inside the plugin, both ways; showing °F is the app's job. A
   command arrives as one of two shapes — an attribute write, `{"on": true}`,
   or a declared action, `{"action": "toggle"}` — never `{"command": …}`.
   `{"on": true}` restores the last level. See "Names and units" in
   `core/docs/plugin-development.md`.

## Device ids

A device id is `<instance>.<local id>`: the instance is your plugin as
homeCore installed it (`plugin.hue` → `hue`), and the local id is yours,
unique within the plugin. Build it with `client.DeviceId(local)` and never
format one by hand:

```csharp
// From the device's permanent upstream identity (serial, MAC, hub-assigned
// number), never a display name; add the hub if you can serve more than one.
var local = DeviceIds.LocalId(bridgeId, "light", upstreamId)
    ?? throw new InvalidOperationException("no usable id");
var id = client.DeviceId(local); // "hue.<bridge>_light_<upstream>"
```

`DeviceIds.LocalId(parts)` lower-cases each part, turns anything outside
`a-z 0-9 _ -` into `_` and joins them with `_`; it returns null rather than
cut an id longer than 64. `client.DeviceId` throws `ArgumentException` for an
invalid local id.

A device's topics follow its id: it is in the plugin's branch,
`homecore/devices/<instance>/<local id>/state` (and `/cmd`, `/availability`,
…). The SDK builds and reads them, so nothing else in your plugin changes.
`DeviceIds.DeviceTopic(id, kind)` and `DeviceIds.ParseDeviceTopic(topic)` are
there if you need a topic yourself. An id that is not `<instance>.<local id>`
has no topics: every `RegisterDevice*Async`, `SubscribeCommandsAsync` and
`SubscribeStateAsync` throws `ArgumentException` for one, before anything is
sent.

## Installing it into homeCore

homeCore owns your plugin's config at `config/plugins/<plugin_id>.toml` and
starts the plugin as `<binary> <config path>`, so the path arrives as
`args[0]`.

Because the config path is the only argument, `binary` has to be an executable
that runs your plugin by itself. `/usr/bin/dotnet` won't work: it would be
started as `dotnet <config path>` and try to run the config file. Publish the
plugin, and point `binary` at the executable the publish writes (named after
the project):

```bash
# needs the .NET runtime on the machine that runs it
dotnet publish -c Release -o /opt/hc-mylight

# or bundle the runtime, so the machine needs no .NET at all
dotnet publish -c Release -r linux-x64 --self-contained -o /opt/hc-mylight
```

The first form looks for .NET in the usual places (`/usr/share/dotnet`, or
`DOTNET_ROOT` when set). Use the second when the runtime isn't installed where
it can find it, or to make the plugin a single folder to copy.

Declare the plugin in homeCore's `homecore.toml` so it gets supervised:

```toml
[[plugins]]
id      = "plugin.mylight"
binary  = "/opt/hc-mylight/hc-mylight"
config  = "config/plugins/plugin.mylight.toml"
enabled = true
```

## When the connection drops

If the broker connection is lost after `ConnectAsync` succeeded (homeCore
restarted, the network dropped), the SDK reconnects on its own, as the Python
and Node.js SDKs do:

1. `OnDisconnected` fires. The broker says the plugin is `offline` (its
   Last Will), the same as when it stops. Publishes made meanwhile do not
   fail: they are held and sent once the connection is back.
2. The SDK tries again after 1 second, doubling the wait up to 30 seconds.
   `RunAsync()` keeps waiting meanwhile.
3. Once connected, it subscribes again to your devices' commands and the
   management topic, says your alerts and manifest again, and fires
   `OnConnected`, so the plugin registers its devices and calls
   `EnableManagementAsync` as it did the first time. That replaces the
   heartbeat loop, so there is still exactly one. With management on, a
   heartbeat a second later says the plugin is back.

What the connection failed with is not lost. A publish made while there is no
connection, or sent and not yet acknowledged when it failed, goes out on the
next one, oldest first and before anything newer. What a device said in the last
30 seconds goes as it was said, step by step, so a button press in a short outage
is not lost. What is older is made one, with the newest value of each attribute;
but a leak, smoke or carbon monoxide is told however long ago it was, and so is
its end. A command's result or an event is not sent once it is 30 seconds old. Of
other retained topics (availability, alerts) the latest is sent. A publish waits for the broker's answer for a second at most; after that the
plugin goes on, and the SDK sees to it. At most 1024 are held
(the oldest go first, and the log says so), and a message that fails 3 times
on the wire is dropped and logged. Of the forwarded log lines the newest 200 of
the last 30 seconds are sent, after all the rest. Heartbeats are not held. Messages still held when the plugin stops are not sent.

A message larger than homeCore's broker accepts (`PluginClient.MaxPublishBytes`,
256 KiB with its topic) is not sent: the publish throws
`PublishTooLargeException` and the log names the topic. A heartbeat that large
goes out without its notices, a management answer becomes an error for whoever
asked, and a forwarded log line is cut.

```csharp
client.OnDisconnected += () =>
{
    log.LogWarning("lost homeCore's broker; the SDK is reconnecting");
    return Task.CompletedTask;
};
```

`StopAsync` (and SIGTERM, and Ctrl-C) is not a dropped connection: it fires no
`OnDisconnected` and starts no reconnect.

A first `ConnectAsync` that can't reach the broker throws. Let it end the
process with a non-zero code; homeCore restarts a plugin that exits, after a
short backoff (2 seconds at first).

## Connection health, diagnostics and command results

Every heartbeat says who sent it, so homeCore can tell two copies of a plugin
apart without a shell on the host:

| Field | Meaning |
|---|---|
| `instance_id` | Random, chosen once per process start |
| `pid` | The process id |
| `connects` | Broker connections accepted since start (1 = never reconnected) |
| `replaced` | Connections that ended within 5 s of being accepted — most likely another client with this id took its place |
| `dropped_commands` | Commands the plugin received but could not handle |
| `diagnostics` | Whatever your plugin puts there (below); left out when empty |

**One connection per id.** `ConnectAsync` throws `DuplicatePluginException`
if this process already has a connection with the same plugin id to the same
broker (host and port), including when it is called twice on one client. Two
clients with one id push each other off the broker every few seconds, and
commands reaching the wrong one are lost. Clients on different brokers (tests
that each start their own) can share an id. The id is free again once
`StopAsync` or disposal is done, or when `ConnectAsync` fails without
connecting.

**Notices the SDK raises itself.** More than 3 replaced connections within 5
minutes raises the error notice `connection_replaced` ("another connection
keeps taking this plugin's place"); it clears after 5 minutes without one. A
login the broker refuses while reconnecting raises the error notice
`login_refused`, and the SDK keeps retrying, 2 s after the first refusal and
doubling up to a minute apart; a successful connect clears it and resets the
pace. A broker that is merely unreachable is retried as before. A refused first
`ConnectAsync` throws, as before.

A subscription the broker refuses (a broker that checks topics, such as
homeCore's Mosquitto setup, can) is logged as an error once per topic and
raises the error notice `subscription_refused`, naming up to five refused
topics: nothing on them reaches the plugin. Every subscription the SDK makes
is checked — device commands, `SubscribeStateAsync`, and the management topic.
A topic accepted later drops out of the notice, and the notice clears when none
is left. A new connection subscribes to everything again, so its answers decide
afresh; the notice stays up until they come in.

The connection sets TCP_NODELAY (MQTTnet's default too, set explicitly), so
messages sent in quick succession go out at once instead of waiting in
batches of up to 40 ms.

**Diagnostics** are free-form facts for someone troubleshooting from a
distance. homeCore passes them through unchanged and shows them on the
plugin's page. They go out with the next heartbeat:

```csharp
client.SetDiagnostic("last_good_poll", DateTime.UtcNow.ToString("o"));
client.SetDiagnostic("event_stream", "connected");
client.SetDiagnostic("event_stream", null);                        // removes the key
client.SetDiagnostics(new JsonObject { ["bridges_reachable"] = 2 }); // replaces the whole object
```

**Dropped commands.** Call `client.DroppedCommand()` wherever you throw a
command away (a full queue, a device that isn't ready). The SDK counts one
itself when an `OnCommand` handler throws; it logs the exception, tells homeCore
the command failed (code `internal`) and carries on.

**Commands you never see.** Some are not handed to `OnCommand`, each with a
warning in the log:

- a *retained* one. The broker sends it again whenever the plugin subscribes,
  so it would run at every reconnect. homeCore never sends one; whoever did
  should clear the topic with an empty retained message.
- one that is not JSON.
- one that arrives once the plugin is stopping. homeCore is told it failed,
  code `stopping`.

**Keep handlers quick.** The plugin hears one message at a time: until
`OnCommand` or `OnState` has finished, the next waits. Hand slow work to a task
of its own. A handler that takes over a second is said in the log, once for
each kind. Actions and `OnSetConfig` run on tasks of their own, so they can run
at the same time as a command.

**Command results.** Once you have acted on a command, you can say how it
went: `ok: false` marks the command failed and shows your message to the
operator, `ok: true` confirms it even when no state changed. Pass the id of
the command you are answering (`commandId: PluginClient.CommandId(payload)`)
and homeCore settles exactly that command. Without it, homeCore settles the
oldest command to the device it still waits on, which a late answer can get
wrong. A result is optional; a state update after the command confirms it too.

```csharp
client.OnCommand += async (deviceId, payload) =>
{
    var id = PluginClient.CommandId(payload);
    try { await hub.SendAsync(deviceId, payload); }
    catch (HubUnreachableException)
    {
        await client.PublishCommandResultAsync(deviceId, false,
            code: "unreachable", message: "The hub did not answer.", commandId: id);
        return;
    }
    await client.PublishCommandResultAsync(deviceId, true, commandId: id);
};
```

It goes to the device's `cmd/result` topic as
`{"ok": bool, "code"?: string, "message"?: string, "command_id"?: string}`,
QoS 1, not retained.

**homeCore's own keys.** Every command carries two keys homeCore adds for its
own bookkeeping: `_hc` (who sent it, and the command's id) and
`correlation_id`. They are not device settings.
`PluginClient.CommandFields(payload)` gives the command without them (the list
is `PluginClient.CommandMetadataKeys`). Use it before passing a command on to
a device, or before reporting keys the device does not take; otherwise the
plugin complains about every command.

## Management: heartbeat, config, actions

Call `EnableManagementAsync` from `OnConnected` and homeCore can supervise the
plugin — heartbeat it, restart it, read and write its config, change its log
level. Without it the plugin runs but shows as offline.

```csharp
await client.EnableManagementAsync(new ManagementOptions
{
    HeartbeatIntervalSecs = 60,   // core marks a plugin offline after 90s
    Version = "1.2.0",
    ConfigPath = configPath,      // args[0], the file homeCore passed
});
```

## Notices — telling the operator what is wrong

A status of *active* answers "is the process alive". It cannot say "alive, but
unable to do its job", and that is the state operators actually get stuck in.

A notice puts your diagnosis on the plugin's card in the UI:

```csharp
if (!BridgeReachable())
{
    client.Notices.Raise(PluginNotice.Error(
        "bridge_unreachable",
        "The bridge stopped answering, so no device state is updating.",
        "Check that the bridge is powered on and on this network."));
}
else
{
    client.Notices.Clear("bridge_unreachable");
}
```

**A notice is state, not a log line.** The full set rides on every heartbeat and
homeCore replaces what it held, so a cleared notice disappears on its own —
nothing to acknowledge, nothing to expire.

The heartbeat also carries how many devices the plugin has registered. When
that set changes, a heartbeat goes out 2 s after the last device was registered
or removed, and no later than 5 s after the first of a burst, so homeCore's
count does not wait for the next regular heartbeat. Registering a device the
plugin already has sends nothing extra. A change made while there is no
connection is said on the next one.

A plugin that is asked to stop sends one last heartbeat with
`"stopping": true` first, before it marks its devices and itself offline, and
no heartbeat after it. homeCore then forgets that copy at once: if another
copy of the plugin is still running, the plugin and its devices stay as they
are and the "copies are running at once" problem ends right away. A plugin that is killed sends neither; the broker
says `offline` for it.

The trap is raising once at startup and never looking again. A plugin that
reports `no_devices_configured` at boot is still showing it after the operator
has added devices. Re-derive conditions where you already loop: after a poll,
after a reconnect, after a config change. `Notices.Set([...])` replaces the
whole set at once, which is the safest shape when a sync cycle recomputes
everything.

## Alerts — what needs attention about a device

Notices are about the plugin; **alerts** are about its devices, and live in
the house's alert list (homeCore 0.1.85). Declare the kinds you can raise on
the manifest, then say which are true of a device now — the whole list each
time; an empty one clears them:

```csharp
await client.EnableManagementAsync(new ManagementOptions
{
    Capabilities = new Capabilities
    {
        AlertKinds = new[]
        {
            new PluginAlertKind
            {
                Topic = "firmware_update",
                Label = "Firmware update available",
                Severity = AlertSeverity.Info,
                DefaultOn = false, // news, not a problem: off until someone turns it on
            },
        },
    },
});

await client.SetAlertsAsync("wled_1", new[]
{
    new PluginAlert
    {
        Topic = "firmware_update",
        Reason = "Firmware 17.0.0 is out",
        Key = "17.0.0", // "skip this one" skips this version, not the kind
        Action = new AlertAction
        {
            Label = "Update…",
            Id = "install_firmware", // one of the device's actions
            Params = JsonNode.Parse("""{"version":"17.0.0"}"""),
            Confirm = true,
        },
    },
});

// ...and once it is installed:
await client.SetAlertsAsync("wled_1", Array.Empty<PluginAlert>());
```

**An alert is current state, not an event.** homeCore replaces what it held
with each list, so one you stop sending has cleared. Set it when something
changes, not on a timer.

homeCore decides whether each is shown and where it is sent, never shows a
plugin's alert as critical (a plugin asking for `Critical` gets `error`), and
lets automations start on, check and act on them. A kind's `DefaultOn`
defaults to `true`; set it `false` for news that isn't a problem, so it stays
off until someone turns it on. `AlertAction` runs one of the device's actions
by default; `Target = AlertActionTarget.Plugin` runs one of the plugin's own.
`SetPluginAlertsAsync(...)` does the same for alerts about the plugin itself —
a login that expired, a bridge that needs its button pressed. Alerts are
retained and said again on every reconnect; set while disconnected, they are
held and published on the next connect.

## Capability actions — buttons in the UI

Declare an action and it appears as a button on your plugin's page, and becomes
callable from hc-mcp. Neither needs code written for your plugin specifically.

```csharp
await client.EnableManagementAsync(new ManagementOptions
{
    ConfigPath = configPath,
    Capabilities = new Capabilities
    {
        Actions = new[]
        {
            new PluginAction
            {
                Id = "rescan",
                Label = "Rescan devices",
                Description = "Ask the bridge for its current device list.",
            },
        },
    },
});

client.OnAction = async (action, @params, ctx) =>
{
    if (action == "rescan")
    {
        var found = await RescanAsync();
        return new JsonObject { ["found"] = found.Count };  // the result
    }
    return null;                                            // null → "not mine"
};
```

### Actions that take a while

Set `Stream = true` and your handler receives a `StreamContext` to report
through as it works. That is what drives a live progress bar and a list of
devices appearing one at a time, instead of a spinner that says nothing.

```csharp
new PluginAction
{
    Id = "discover", Label = "Discover devices", Stream = true,
    Cancelable = true, ItemKey = "serial", TimeoutMs = 30_000,
}
```

```csharp
client.OnAction = async (action, @params, ctx) =>
{
    if (action != "discover") return null;
    var hosts = Candidates();
    for (var i = 0; i < hosts.Count; i++)
    {
        if (ctx!.IsCanceled())          // cooperative — nothing interrupts you
        {
            await ctx.CanceledAsync();
            return null;
        }
        await ctx.ProgressAsync(percent: 100 * i / hosts.Count, message: $"Probing {hosts[i]}");
        var dev = await ProbeAsync(hosts[i]);
        if (dev is not null)
            await ctx.ItemAddAsync(new JsonObject { ["serial"] = dev.Serial, ["name"] = dev.Name });
    }
    await ctx!.CompleteAsync(new JsonObject { ["found"] = hosts.Count });
    return null;
};
```

Streaming handlers run on their own task, so blocking work is fine.

| Stage | Meaning |
|---|---|
| `ProgressAsync(...)` | percent / label / message / data, as often as useful |
| `ItemAddAsync/ItemUpdateAsync/ItemRemoveAsync(data)` | one thing found or changed — include the `ItemKey` field so the UI updates a row rather than appending |
| `WarningAsync(msg)` | recoverable; **the stream continues** |
| `AwaitingUserAsync(prompt)` | ask for something, then `await ctx.AwaitRespondAsync()` |
| `CompleteAsync(data)` | terminal, success |
| `ErrorAsync(msg)` | terminal, failure |
| `CanceledAsync()` | terminal, after you notice `IsCanceled()` |

Terminal stages are latched — the first wins, a second throws. If your handler
returns or throws without emitting one, the SDK sends an `error`, so the UI is
never left waiting on a stream that quietly stopped.

### Asking the operator something

```csharp
await ctx.AwaitingUserAsync("Press the pairing button on the device now.");
var answer = await ctx.AwaitRespondAsync();
```

`ProgressAsync` and `AwaitingUserAsync` also take `data:`, a `JsonObject` a
plugin's own screen reads from the stream (text as it is written, a preview to
confirm). The generic UI ignores it.

### Who called

homeCore passes the verified caller with every action as a `Caller`: `Uid`,
`Username`, `Role`, `Scopes` and `Kind` (`user`, `api_key`, `local_admin` or
`whitelist`). It is never mixed into `params`. A streaming handler reads
`ctx.Caller`; for an immediate one, set `OnActionWithCaller` in place of
`OnAction` and the SDK passes it. Plugins that set only `OnAction` keep working.

```csharp
client.OnActionWithCaller = async (action, @params, ctx, caller) =>
{
    if (action == "whoami")
        return new JsonObject { ["name"] = caller?.Username };
    return null;
};
```

Most actions still need an admin (`plugins:write`), whatever role they declare.
An action declared with `RequiresRole = RequiresRole.SignedIn` can be called by
anyone signed in, household members and read-only accounts included, so use
`caller.Scopes` to stay within what that person may do.

## REST access from homeCore

A plugin that needs homeCore's REST API asks for scopes in its manifest, and
homeCore mints it a key on every start. Nothing to paste, nothing stored in the
config file.

```csharp
new Capabilities
{
    Actions = new[] { /* ... */ },
    ApiScopes = new[] { "devices:read", "devices:command" },
}
```

The key arrives with the `api_access` management action. The SDK keeps it in
`client.ApiAccess` (`Url`, `Key`, `Scopes`; the key never shows in
`ToString()`) and calls your handler:

```csharp
client.OnApiAccess = (url, key, scopes) =>
{
    rest = new MyClient(url, key);      // url already ends in /api/v1
    return Task.CompletedTask;
};

// or, after EnableManagementAsync:
var access = await client.WaitForApiAccessAsync(TimeSpan.FromSeconds(30));
```

homeCore leaves out scopes no plugin may hold (`users:write`,
`api_keys:admin`), so check `Scopes` rather than assuming you got everything.

## Cross-device plugins

To read devices you do **not** own — a thermostat consuming sensors from other
plugins — subscribe explicitly and handle `OnState`:

```csharp
await client.SubscribeStateAsync("sensor.hallway_temp");
client.OnState = async (deviceId, state) => await RecomputeAsync(deviceId, state);
```

A state the broker delivers because you (re)subscribed — at start or after a
reconnect — is its retained copy, and can be hours old. If freshness matters,
set `OnStateWithRetain` instead; its third argument is `true` for that
retained copy and `false` for a live report:

```csharp
client.OnStateWithRetain = async (deviceId, state, retain) =>
    await RecomputeAsync(deviceId, state, isNewReading: !retain);
```

This needs a broader broker ACL than a normal plugin:
`allow_sub = ["homecore/devices/+/+/state"]`.

## Remote config

With `ConfigPath` set, homeCore can read and write your config file. The raw
TOML editor sends text, which the SDK writes verbatim.

If you declare a `ConfigSchema`, the UI renders a form and sends a structured
object instead. The SDK will not guess at TOML serialisation, so set
`OnSetConfig` to take it:

```csharp
client.OnSetConfig = async config =>
{
    await File.WriteAllTextAsync(configPath, ToToml(config));
    return true;      // false → the SDK answers with an error
};
```

## Saving to your own config file

homeCore saves your config file too, when someone changes a setting. If your
plugin also saves there (a setpoint, a token), two writers that each read the
file, change it and write it whole lose one of the changes. Hold the lock both
sides use from your read to your write:

```csharp
using (await ConfigFile.LockAsync(path, logger))
{
    var text = File.ReadAllText(path);
    ConfigFile.Write(path, Change(text));
}
```

`ConfigFile.Lock(path, logger)` is the same on the calling thread.

Each waits up to two seconds for the other side. It never fails: if the
lock can't be had (a stuck writer, a folder that can't be written) it logs a
warning and the edit goes ahead without it; `Held` says which. `Write` puts
the text in a file beside the config and moves it into place, so nobody reads
half a file; an existing file keeps its permissions and a new one is the
owner's only. Work that could hold the lock for seconds calls `Refresh()` at
least every 5 s.

The lock is a file, `.<config file name>.lock` beside the config, that
homeCore and every SDK create and delete by the same rules: the homeCore
repository's `docs/plugin-development.md`, §6. The SDK's own save of the
config (the raw editor above) takes it too.

## Your own screens

A plugin can carry web components — a page for itself, a panel for its devices
— and serve them itself. Build them into a folder with one ES module and a
`manifest.json` saying where each goes, ship the folder beside the program as
`ui/` (copy it to the output directory), and, before enabling management:

```csharp
if (Ui.FindDir() is { } dir)
    client.WithUiDir(dir, "1.2.0");
await client.EnableManagementAsync(new ManagementOptions { Version = "1.2.0" });
```

`Ui.FindDir(projectDir)` looks, in order, at `HC_PLUGIN_UI_DIR`; `ui/` beside
the program (`AppContext.BaseDirectory`, how a package installs it); and, run
from a source checkout, `<project>/ui/dist` — `projectDir` when given, else the
nearest folder above the program holding a `.csproj`. Apart from the
environment variable, a folder counts only if it holds `manifest.json`.

The SDK declares them on the manifest (`ui`, with a hash of the files as their
`build`) and answers homeCore's requests for the files; homeCore passes them to
the web app and keeps none. A plugin with screens and no actions still
publishes its manifest. A folder that isn't there, or declares nowhere the app
can put it, is said in the log and skipped — the app shows its generic screens.
Every slot goes on as declared, extra fields (`label`, `forms`, `settings`, …)
included: which slots exist is homeCore's to decide, so the SDK never keeps a
plugin from offering one newer than itself.
Each element is handed the app's `host` — the plugin's devices, commands,
actions, settings and the app's look; its types are `core/sdk/ui`
(`@homecore/plugin-ui`). `plugins/hc-ecowitt/ui` in core is a complete one.

The `build` is the same in every homeCore SDK for the same folder: the first 8
bytes of SHA-256 over every file, sorted by path, each fed as its path, a 0
byte and its contents.

## API reference

### Devices

| Method | Purpose |
|---|---|
| `DeviceId(local)` | `<instance>.<local>` for one of this plugin's devices; throws on an invalid local id |
| `DeviceIds.LocalId(parts...)` | A safe local id from parts, or null |
| `RegisterDeviceFullAsync(id, name, deviceType:, area:, capabilities:)` | Register. Everything optional but id and name |
| `RegisterDeviceTypedAsync(id, name, deviceType, area)` | Register against a built-in type |
| `RegisterDeviceAsync(id, name, capabilities, area)` | Register with an explicit JSON Schema |
| `RegisterDeviceSchemaAsync(id, schema)` | Publish a schema separately |
| `UnregisterDeviceAsync(id)` | Retire it and clear its retained topics |
| `PublishAvailabilityAsync(id, bool)` | online / offline |

Registering also subscribes to that device's commands. In the Rust SDK those are
two separate calls and forgetting the second is the classic first-plugin bug;
here it is one.

### State

| Method | Purpose |
|---|---|
| `PublishStateAsync(id, state)` | Full state, retained |
| `PublishStatePartialAsync(id, patch)` | Only the keys given; a null stays a null |
| `PluginClient.RemovalPatch(names)` | A partial that removes names you no longer publish |
| `PublishStateForCommandAsync(id, state, cmd, fallbackSource)` | Full state, with provenance from the command |
| `PublishStatePartialForCommandAsync(...)` | The partial equivalent |

Use the `ForCommand` forms when responding to a command: they carry who caused
the change, so the UI and the audit log can say so.

They also carry the command's id, which homeCore takes as proof that the command
was done. So use them for what came *of* the command, not for everything the device
reports in the seconds after it: a lock told to lock that answered "jammed", or only
reported its battery, counted as locked. The SDK leaves the id out when the state
contradicts an attribute the command sets, or has none of them. For an action
(`{"action": …}`) it can't tell, and believes you; when the change doesn't show the
action was done, publish it with `PublishStatePartialAsync(id, patch, PluginClient.AskedByCommand(client.ChangeFromCommand(cmd)))`. A command done that
shows in other attributes than it named needs its command result.

homeCore takes any state as a sign of life and shows the device online from then on.
For a device that is to read offline with new values, publish the state first and
its offline after it. The debug log says when a state brings one back.

### Plugin

| Member | Purpose |
|---|---|
| `EnableManagementAsync(ManagementOptions)` | Heartbeat, remote management, action manifest |
| `WithUiDir(dir, version)` | Carry and serve the plugin's own screens |
| `EnableLogForwarding(minLevel)` | Send your logs to homeCore's live log stream |
| `ForwardLogAsync(level, message, target:, fields:)` | Forward one line directly |
| `PublishPluginStatusAsync(status)` | active / degraded / offline |
| `PublishEventAsync(type, payload)` | A structured event on the bus |
| `Notices` | `.Raise()`, `.Clear()`, `.Set()`, `.Snapshot()` |
| `SetAlertsAsync(deviceId, alerts)` | The alerts true of a device now; empty clears |
| `SetPluginAlertsAsync(alerts)` | The same, about the plugin itself |
| `EnableDevicePersistence(path)` | Remember registered devices across restarts |
| `ReconcileDevicesAsync(live)` | Unregister everything not in the live set |
| `StopAsync()` | `OnStop`, every device offline, the plugin offline, disconnect |
| `ApiAccess` / `WaitForApiAccessAsync(timeout)` | REST access homeCore granted, or null |
| `PublishCommandResultAsync(deviceId, ok, code:, message:)` | How a command went, on `cmd/result` |
| `DroppedCommand()` / `DroppedCommands` | Count a command you could not handle / the total |
| `SetDiagnostic(key, value)` / `SetDiagnostics(obj)` / `Diagnostics` | The heartbeat's `diagnostics`; `null` removes a key |
| `Connects` / `Replaced` | Accepted connections / ones another client took over |

### Events and handlers

| Member | When |
|---|---|
| `OnConnected` | Connected, the first time and after every reconnect. Register devices, enable management |
| `OnDisconnected` | The connection dropped; the SDK is reconnecting |
| `OnCommand` | A command for one of your devices |
| `OnAction` | A capability action; `ctx` is non-null only when streaming |
| `OnActionWithCaller` | The same, with the `Caller`; used in place of `OnAction` when set |
| `OnState` | A device you subscribed to changed |
| `OnStateWithRetain` | The same, and whether it was the broker's retained copy; used in place of `OnState` when set |
| `OnSetConfig` | A structured config write |
| `OnApiAccess` | homeCore sent REST access (every start) |
| `OnStop` | Stopping. Leave what you control safe; 1 second |
| `OnManagementCommand` | Legacy escape hatch, tried before `OnAction` |

**Stopping.** homeCore and a plugin runtime stop a plugin with SIGTERM, and
kill it 2 seconds later. After `ConnectAsync`, SIGTERM and Ctrl-C run
`StopAsync()`: your `OnStop`, then every registered device offline, the plugin
offline, and a disconnect. Then the process exits. Called directly,
`StopAsync()` ends `RunAsync()` and leaves the process running. It also runs when
the token given to `RunAsync` is cancelled, and when the homeCore that started the
plugin has died; the process then ends.

## Log forwarding

Send this plugin's logs to homeCore's live log stream, so they appear alongside
core's own instead of only in the plugin's stdout. Register the provider on any
logging builder and everything the plugin logs is forwarded. `AddConsole()`
comes from a package the SDK doesn't reference, so add it to your plugin:

```bash
dotnet add package Microsoft.Extensions.Logging.Console
```

```csharp
client.EnableLogForwarding(LogLevel.Information);

using var factory = LoggerFactory.Create(b =>
{
    b.AddConsole();
    b.AddHomeCore(client, LogLevel.Information);
});
var log = factory.CreateLogger("mylight.bridge");

log.LogInformation("connected to {Host}", host);
```

Forwarding is **off until you enable it** — linking this SDK does not start
shipping your logs to a topic anything can subscribe to. An operator can raise
or lower the forwarded level at runtime from the UI (`set_log_level`); that
affects forwarding only, not your own console or file sinks.

`ForwardLogAsync` is the direct route for code with no `ILogger` to hand.

### Secrets

The log topic is one anything can subscribe to, so fields whose **names** look
secret — anything containing `password`, `secret`, `token`, `key`, `psk`,
`passcode`, `credential`, or `auth` — are published as `<redacted>`.

**.NET needs more care here than Rust does.** In Rust,
`tracing::info!(api_key = %k, "connecting")` keeps the value out of the message
text, so redacting the field is enough. .NET's structured logging renders every
template argument *into* the message, so this:

```csharp
log.LogInformation("connecting with {ApiKey}", key);
```

would publish the key in the message even with the field masked. Masking that
looks like protection but is not, so the SDK also removes the values of
secret-named fields from the rendered message.

That is a backstop, not a licence. A secret you interpolate yourself —
`log.LogInformation($"connecting with {key}")` — has no field name to be
recognised by, and nothing can find it. Values shorter than six characters are
left alone, because replacing every `"1"` in a sentence would turn the line into
nonsense.

The honest rule stays: do not log secrets.

## Device persistence

When a device disappears from your upstream — a bulb deleted from the bridge, a
Z-Wave node excluded, an entry removed from config — its homeCore record has to
go too. Otherwise it lingers forever, still shown in the UI and still accepting
commands nothing will execute.

Knowing what disappeared means knowing what existed *before*, and a plugin that
has just restarted knows nothing. So the SDK can mirror every
register/unregister to a small JSON file:

```csharp
// Once, at startup, before registering anything.
client.EnableDevicePersistence(Path.Combine(configDir, ".published-device-ids.json"));
```

Then, after a sync where you know the full live set:

```csharp
var report = await client.ReconcileDevicesAsync(bridge.Devices().Select(d => d.Id));
// report.StaleUnregistered — gone upstream, now gone from homeCore
// report.UnknownInLive     — ids you passed but never registered
```

Devices registered in *earlier runs* are retired too, which is the point: a
fresh process that has registered nothing can still clean up what the previous
one left behind.

The plugin id is inserted into the filename
(`.published-device-ids.plugin.hue.json`), because real deployments keep every
plugin's config in one directory and every plugin derives this path the same
way — unscoped, they would share one file and retire each other's devices.

**Only reconcile after a sync you trust.** On a partial fetch this unregisters
live devices behind a temporarily unreachable upstream — which looks exactly
like the bug it exists to prevent, except the devices were fine. Track an
"everything succeeded" flag across your per-source loop and pass the live set
only when it holds.

`report.Failed` lists the devices that could not be removed. They stay in the list, and
the next reconcile tries them again.

Plugins whose upstream reports irregularly — battery sensors that go quiet for
hours — should enable persistence but skip auto-reconcile. An operator can clear
zombies with `DELETE /api/v1/plugins/{id}/devices`.

## Parity with the Rust SDK

Almost everything the Rust SDK does is here: registration, state, availability, the
management protocol, notices, alerts, capability actions including streaming,
cross-device state subscription, log forwarding, and the plugin's own screens.

One thing is in the Rust and Node.js SDKs only so far: **files sent to an action** (`POST
/plugins/{id}/upload/{action}`, which the Rust SDK receives as `upload_chunk`
pieces and hands the action as `file_path`).

The whole process of building a plugin, screens and cards included, is in
the homeCore repository's `docs/plugin-development.md` and on the docs site:
https://homecore.io/docs/plugins/developing-plugins

## Development

```bash
dotnet build --configuration Release
dotnet test tests/HomeCore.PluginSdk.Tests.csproj
```

The library targets net10.0; the test project targets the current runtime, so
`dotnet test` works on a machine that has only the latest .NET installed.

`examples/DiscoveryPlugin.cs` demonstrates notices and both kinds of capability
action. Its header says how to run it from a project beside the SDK's folder.

## License

Dual-licensed under **MIT** or **Apache-2.0**, at your option.
