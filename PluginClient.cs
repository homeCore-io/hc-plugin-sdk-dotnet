// homeCore Plugin SDK for .NET
//
// Provides PluginClient for connecting to the homeCore MQTT broker,
// publishing device state, registering devices, and handling commands.
//
// Usage:
//   var client = new PluginClient(new PluginOptions { PluginId = "plugin.mydevice" });
//   client.OnCommand += (deviceId, payload) => { /* handle command */ };
//   await client.ConnectAsync();
//   await client.RegisterDeviceTypedAsync("my_device_1", "My Device", "switch");
//   await client.PublishStateAsync("my_device_1", new { on = true });
//   await client.RunAsync(); // blocks until cancellation or StopAsync
//
// SIGTERM (how homeCore and a plugin runtime stop a plugin) and Ctrl-C run
// StopAsync, which marks every device offline, and then exit the process.

using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MQTTnet;
using MQTTnet.Adapter;
using MQTTnet.Client;
using MQTTnet.Protocol;

namespace HomeCore.PluginSdk;

/// <summary>
/// Configuration options for <see cref="PluginClient"/>.
/// </summary>
public sealed class PluginOptions
{
    /// <summary>Plugin identifier used as MQTT client ID and for topic routing.</summary>
    public required string PluginId { get; init; }

    /// <summary>MQTT broker hostname. Falls back to HC_BROKER_HOST env var, then "127.0.0.1".</summary>
    public string? BrokerHost { get; init; }

    /// <summary>MQTT broker port. Falls back to HC_BROKER_PORT env var, then 1883.</summary>
    public int? BrokerPort { get; init; }

    /// <summary>MQTT password. Falls back to HC_PLUGIN_PASSWORD env var.</summary>
    public string? Password { get; init; }

    internal string EffectiveBrokerHost =>
        BrokerHost
        ?? Environment.GetEnvironmentVariable("HC_BROKER_HOST")
        ?? "127.0.0.1";

    internal int EffectiveBrokerPort =>
        BrokerPort
        ?? (int.TryParse(Environment.GetEnvironmentVariable("HC_BROKER_PORT"), out var p) ? p : 1883);

    internal string EffectivePassword =>
        Password
        ?? Environment.GetEnvironmentVariable("HC_PLUGIN_PASSWORD")
        ?? "";
}

/// <summary>
/// Management protocol options for <see cref="PluginClient.EnableManagementAsync"/>.
/// </summary>
public sealed class ManagementOptions
{
    /// <summary>Heartbeat interval in seconds (default 60).</summary>
    public int HeartbeatIntervalSecs { get; init; } = 60;

    /// <summary>Plugin version string included in heartbeats.</summary>
    public string? Version { get; init; }

    /// <summary>Path to the plugin config file (enables get_config/set_config).</summary>
    public string? ConfigPath { get; init; }

    /// <summary>
    /// The action manifest. Declared actions become buttons on the plugin's
    /// page in hc-web and calls hc-mcp can make.
    /// </summary>
    public Capabilities? Capabilities { get; init; }
}

/// <summary>
/// Delegate for handling inbound device commands.
/// </summary>
public delegate Task CommandHandler(string deviceId, JsonElement payload);

/// <summary>
/// Delegate for handling management commands (set_log_level, custom actions).
/// </summary>
public delegate Task<JsonObject?> ManagementCommandHandler(string action, JsonElement command);

/// <summary>
/// Handles a capability action declared in the manifest.
/// </summary>
/// <param name="action">The action id.</param>
/// <param name="params">Everything the command carried but the envelope.</param>
/// <param name="ctx">
/// Present only for streaming actions. Report through it and return null.
/// </param>
/// <returns>
/// The result of an immediate action, or null to say "not mine" — the SDK then
/// answers with <c>unknown action</c>.
/// </returns>
public delegate Task<JsonObject?> ActionHandler(string action, JsonElement @params, StreamContext? ctx);

/// <summary>
/// An <see cref="ActionHandler"/> that also hears who called.
/// </summary>
/// <param name="action">The action id.</param>
/// <param name="params">Everything the command carried but the envelope and the caller.</param>
/// <param name="ctx">Present only for streaming actions.</param>
/// <param name="caller">
/// Who homeCore verified made the request, or null when the homeCore that
/// sent it is too old to say. The same value as <see cref="StreamContext.Caller"/>.
/// </param>
public delegate Task<JsonObject?> CallerActionHandler(
    string action, JsonElement @params, StreamContext? ctx, Caller? caller);

/// <summary>
/// homeCore has sent this plugin REST access: its API base
/// <paramref name="url"/>, a bearer <paramref name="key"/>, and the
/// <paramref name="scopes"/> the key carries.
/// </summary>
public delegate Task ApiAccessHandler(string url, string key, IReadOnlyList<string> scopes);

/// <summary>Handles a state update for a device this plugin does not own.</summary>
public delegate Task StateHandler(string deviceId, JsonElement state);

/// <summary>
/// Handles a state update for a device this plugin does not own, and says
/// whether it was the broker's retained copy.
/// </summary>
/// <param name="deviceId">The device whose state this is.</param>
/// <param name="state">The state as the owning plugin published it.</param>
/// <param name="retain">
/// True when the broker delivered the state it had stored, because this plugin
/// (re)subscribed — at start or after a reconnect — rather than because the
/// device has just reported. A retained state can be hours old. False for a
/// live report.
/// </param>
public delegate Task RetainedStateHandler(string deviceId, JsonElement state, bool retain);

/// <summary>
/// Handles a structured <c>set_config</c> payload.
/// </summary>
/// <remarks>
/// homeCore sends config as raw text when the operator edits TOML directly, and
/// as an object when the plugin declared a <c>ConfigSchema</c> and the UI
/// rendered a form. The SDK writes the text form verbatim; it cannot turn an
/// object into TOML, so handle this if you declare a schema.
/// </remarks>
/// <returns>True if you handled and persisted it.</returns>
public delegate Task<bool> SetConfigHandler(JsonElement config);

/// <summary>
/// Connected homeCore plugin client.
/// Publishes device state, registers devices, subscribes to commands,
/// and optionally runs the management protocol (heartbeat + remote config).
/// </summary>
public sealed class PluginClient : IAsyncDisposable
{
    private readonly PluginOptions _options;
    private readonly IMqttClient _mqtt;
    private readonly ILogger _logger;
    private readonly DateTime _startedAt = DateTime.UtcNow;

    private ManagementOptions? _mgmt;
    private CancellationTokenSource? _heartbeatCts;
    private int _heartbeatLoops;

    // What ConnectAsync connected with, so a dropped connection can be
    // reconnected; whether a reconnect loop is running; and whether the
    // plugin is stopping, when a disconnect is expected.
    private MqttClientOptions? _mqttOptions;
    private int _reconnecting;
    private volatile bool _closing;

    // Devices this plugin has registered. Drives the heartbeat's device_count,
    // decides which command topics we subscribe to, and — once persistence is
    // enabled — survives a restart so ReconcileDevicesAsync can tell what has
    // since disappeared.
    private readonly DeviceTracker _devices;

    // After the set of registered devices changes, a heartbeat goes out this
    // long after the last change of a burst, so homeCore's count of the
    // plugin's devices does not wait for the next regular beat; and no later
    // than the second number after the first change, however long the changes
    // keep coming. The same two numbers in the Rust, Python and Node.js SDKs.
    // Properties only so the tests can shorten them.
    internal TimeSpan DeviceChangeQuiet { get; set; } = TimeSpan.FromSeconds(2);
    internal TimeSpan DeviceChangeMaxWait { get; set; } = TimeSpan.FromSeconds(5);

    // After a reconnect a heartbeat goes out this long after: the broker has
    // said "offline" for the plugin (its Last Will). Not at once, as a broker
    // that still held the old connection says it while it takes the new one.
    // As the Rust SDK does.
    internal TimeSpan ReconnectedBeat { get; set; } = TimeSpan.FromSeconds(1);

    // The heartbeat owed for a burst of device changes: its timer, and when
    // the burst began (Environment.TickCount64), or null when none is owed.
    private readonly object _deviceBeatLock = new();
    private readonly Timer _deviceBeatTimer;
    private long? _deviceBeatFirst;
    // A burst ended with no connection: the heartbeat goes out on the next one.
    private volatile bool _deviceBeatOwed;
    // Held while any heartbeat is made and sent, so that once stopping has
    // begun the only one that follows is the stopping one: never a heartbeat
    // after the plugin said it is offline.
    private readonly SemaphoreSlim _beatGate = new(1, 1);

    /// <summary>Whether an extra heartbeat is waiting for its time, for tests.</summary>
    internal bool DeviceBeatPending
    {
        get { lock (_deviceBeatLock) return _deviceBeatFirst is not null; }
    }

    // Other plugins' devices whose state this plugin follows (SubscribeStateAsync),
    // asked for again on every connect: the session is clean, so a reconnected
    // broker has forgotten them.
    private readonly HashSet<string> _stateDevices = new(StringComparer.Ordinal);
    // Devices of its own whose commands it has asked for on this connection.
    private readonly HashSet<string> _commandsAsked = new(StringComparer.Ordinal);
    // Held from changing any of these, or the set of devices, until the
    // subscription that follows is on its way: a topic dropped while a
    // reconnect asks for everything again must not be asked for after all.
    private readonly object _followLock = new();
    // The same for the alerts held and their publishes.
    private readonly object _alertsLock = new();
    private readonly Dictionary<string, StreamContext> _activeStreams = new();
    private readonly object _streamsLock = new();

    // The alerts last set, by topic, said again on every connect.
    private readonly AlertTracker _alerts = new();

    // Publishes a failed connection took with it, sent again on the next one.
    private readonly Unsent _unsent;

    // The plugin's own screens, when it carries them: what the manifest
    // declares, and the folder the files are served from.
    private PluginUi? _ui;
    private string? _uiDir;

    // Tests capture publishes here rather than needing a broker.
    internal Func<string, string, bool, Task>? PublishSink { get; set; }

    private bool _logForwardEnabled;
    private LogLevel _logForwardMinLevel = LogLevel.Information;

    /// <summary>This SDK's version, reported in every heartbeat.</summary>
    public const string SdkVersion = "0.4.19";

    /// <summary>
    /// The wire protocol this SDK speaks, which is core's hc-types version.
    /// Core compares it against its own to decide whether the two agree on the
    /// shape of a device, an event and a command.
    /// </summary>
    public const string ProtocolVersion = "0.1.5";

    /// <summary>The plugin identifier.</summary>
    public string PluginId => _options.PluginId;

    /// <summary>
    /// The device id for one of this plugin's devices: its instance and the
    /// local id (<c>abc</c> → <c>hue.abc</c> for <c>plugin.hue</c>).
    /// </summary>
    /// <remarks>
    /// Build the local id with <see cref="DeviceIds.LocalId"/> from the
    /// device's permanent upstream identity (serial, MAC, hub-assigned
    /// number), never a display name. Such a device's topics are in the
    /// plugin's branch, <c>homecore/devices/&lt;instance&gt;/&lt;local&gt;/…</c>.
    /// </remarks>
    /// <exception cref="ArgumentException">
    /// <paramref name="local"/> is outside <c>a-z 0-9 _ -</c> or longer than
    /// 64, or the plugin id names no valid instance.
    /// </exception>
    public string DeviceId(string local)
    {
        if (!DeviceIds.ValidInstance(DeviceIds.InstanceOf(PluginId)))
            throw new ArgumentException(
                $"plugin id \"{PluginId}\" names no valid instance, so its devices can have no ids " +
                $"(plugin.<a-z 0-9 ->, at most {DeviceIds.InstanceMax}, not plugin.core)", nameof(local));
        return DeviceIds.DeviceIdFor(PluginId, local)
            ?? throw new ArgumentException(
                $"not a valid local device id: \"{local}\" (a-z 0-9 _ -, at most 64)", nameof(local));
    }

    /// <summary>
    /// Fired when a command arrives for one of this plugin's devices, on its
    /// command topic (<c>homecore/devices/&lt;instance&gt;/&lt;local&gt;/cmd</c>
    /// for <c>&lt;instance&gt;.&lt;local&gt;</c>, <c>homecore/devices/{id}/cmd</c>
    /// for an id without an instance).
    /// </summary>
    public event CommandHandler? OnCommand;

    /// <summary>Fired when a management command arrives that is not handled internally.
    /// Return a JsonObject response or null to use the default "unknown action" response.</summary>
    public event ManagementCommandHandler? OnManagementCommand;

    /// <summary>
    /// Fired after the MQTT connection is established: by
    /// <see cref="ConnectAsync"/>, and again after every reconnect. Register
    /// devices and call <see cref="EnableManagementAsync"/> here.
    /// </summary>
    public event Func<Task>? OnConnected;

    /// <summary>
    /// Fired when the broker connection is lost, before the SDK starts
    /// reconnecting. Not fired when the plugin is stopping. Publishes fail
    /// until <see cref="OnConnected"/> fires again.
    /// </summary>
    public event Func<Task>? OnDisconnected;

    /// <summary>The wait before the first reconnect attempt; it doubles up to <see cref="ReconnectDelayMax"/>.</summary>
    internal TimeSpan ReconnectDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>The longest wait between reconnect attempts.</summary>
    internal TimeSpan ReconnectDelayMax { get; set; } = TimeSpan.FromSeconds(30);

    // Connects, replaced connections and a refused login, for the heartbeat
    // and the connection notices. While the broker refuses the login the
    // reconnect wait is ConnectionHealth.RefusedBackoff: 2 s doubling to a
    // minute, as the Rust SDK does.
    private readonly ConnectionHealth _connection;
    // The broker's answers to our subscriptions, and the subscription_refused
    // notice. Every subscription the SDK makes goes through SubscribeTopicAsync.
    private readonly SubscriptionAnswers _subscriptions;
    // The LiveIds key (id@host:port) this client holds, while it holds one.
    private string? _claimKey;
    private long _droppedCommands;
    // Free-form, plugin-specific facts for whoever is troubleshooting, sent on
    // every heartbeat. See SetDiagnostic.
    private JsonObject _diagnostics = new();
    private readonly object _diagnosticsLock = new();

    /// <summary>Heartbeat loops running now. One once management is enabled.</summary>
    internal int HeartbeatLoops => Volatile.Read(ref _heartbeatLoops);

    /// <summary>Handles capability actions. See <see cref="ActionHandler"/>.</summary>
    public ActionHandler? OnAction { get; set; }

    /// <summary>
    /// Handles capability actions and hears who called. When set, it is used
    /// in place of <see cref="OnAction"/>; plugins that set only
    /// <see cref="OnAction"/> keep working as before.
    /// </summary>
    /// <remarks>
    /// homeCore says who made each request: <see cref="Caller.Uid"/>,
    /// <see cref="Caller.Username"/>, <see cref="Caller.Role"/>,
    /// <see cref="Caller.Scopes"/> and <see cref="Caller.Kind"/>. It is never
    /// mixed into the params. A streaming handler can also read it as
    /// <see cref="StreamContext.Caller"/>.
    /// </remarks>
    public CallerActionHandler? OnActionWithCaller { get; set; }

    /// <summary>
    /// homeCore has sent REST access (see <see cref="ApiAccessHandler"/>).
    /// </summary>
    /// <remarks>
    /// Arrives after every start (the key is reminted each time, and the old
    /// one revoked), so replace whatever client you built from the last one.
    /// Runs on the MQTT message loop: keep it quick. <see cref="ApiAccess"/>
    /// holds the same values whether or not this is set.
    /// </remarks>
    public ApiAccessHandler? OnApiAccess { get; set; }

    // REST access from core, once it has sent it (see OnApiAccess).
    private ApiAccess? _apiAccess;
    private readonly TaskCompletionSource<ApiAccess> _apiAccessReady =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// The REST access homeCore granted, or null until it arrives. Only a
    /// plugin whose manifest declares <see cref="Capabilities.ApiScopes"/> is
    /// sent one.
    /// </summary>
    public ApiAccess? ApiAccess => Volatile.Read(ref _apiAccess);

    /// <summary>
    /// Wait until homeCore has sent REST access, or <paramref name="timeout"/>
    /// passes.
    /// </summary>
    /// <remarks>
    /// The access arrives on the management topic, so await this after
    /// <see cref="EnableManagementAsync"/>.
    /// </remarks>
    /// <returns>The access, or null on timeout.</returns>
    /// <exception cref="OperationCanceledException"><paramref name="ct"/> was canceled.</exception>
    public async Task<ApiAccess?> WaitForApiAccessAsync(
        TimeSpan timeout, CancellationToken ct = default)
    {
        try
        {
            await _apiAccessReady.Task.WaitAsync(timeout, ct);
        }
        catch (TimeoutException)
        {
            // Not yet; the caller decides what that means.
        }
        return ApiAccess;
    }

    /// <summary>
    /// A device subscribed to with <see cref="SubscribeStateAsync"/> changed.
    /// Only for cross-device consumers.
    /// </summary>
    public StateHandler? OnState { get; set; }

    /// <summary>
    /// <see cref="OnState"/>, also told whether the state was the broker's
    /// retained copy. Used in place of <see cref="OnState"/> when set.
    /// </summary>
    /// <remarks>
    /// After a subscribe or a reconnect the broker hands over the last state
    /// it stored, which can be hours old: a consumer that judges how fresh a
    /// reading is should not take that delivery as a new report. See
    /// <see cref="RetainedStateHandler"/>.
    /// </remarks>
    public RetainedStateHandler? OnStateWithRetain { get; set; }

    /// <summary>
    /// Part of the state of a device subscribed to with
    /// <see cref="SubscribeStateAsync"/> changed: only the keys given.
    /// </summary>
    /// <remarks>
    /// Apply it to the last whole state <see cref="OnState"/> gave. A key whose
    /// value is null is still there, with no value; keys listed in
    /// <c>_hc.remove</c> are gone (see <see cref="RemovalPatch"/>), and
    /// <c>_hc</c> is never an attribute. Partials are not retained: on
    /// (re)subscribing only the whole state comes back, so a consumer that
    /// needs the current value at once reads it from homeCore's API.
    /// </remarks>
    public StateHandler? OnStatePartial { get; set; }

    /// <summary>Accepts a structured config write. See <see cref="SetConfigHandler"/>.</summary>
    public SetConfigHandler? OnSetConfig { get; set; }

    /// <summary>
    /// Called once when the plugin is stopping, before it says goodbye. Leave
    /// what you control safe here (turn off a heater you were running, close a
    /// session). It gets 1 second, since homeCore kills a plugin 2 seconds
    /// after asking it to stop. Your devices are marked offline after it ends.
    /// </summary>
    public Func<Task>? OnStop { get; set; }

    /// <summary>How long <see cref="OnStop"/> may take.</summary>
    internal static readonly TimeSpan StopHookLimit = TimeSpan.FromSeconds(1);

    /// <summary>From the signal to exiting, whatever happens: inside homeCore's 2 seconds.</summary>
    internal static readonly TimeSpan StopDeadline = TimeSpan.FromMilliseconds(1800);

    private Task? _stopping;
    private readonly object _stopLock = new();
    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<PosixSignalRegistration> _signals = new();

    /// <summary>
    /// Conditions this plugin is currently reporting about itself. Raised and
    /// cleared by your code, republished in full on every heartbeat.
    /// </summary>
    public PluginNotices Notices { get; }

    public PluginClient(PluginOptions options, ILogger? logger = null)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _logger = logger ?? NullLogger.Instance;
        Supervised.NoteParent();
        _deviceBeatTimer = new Timer(_ => DeviceBeatDue(), null, Timeout.Infinite, Timeout.Infinite);
        _devices = new DeviceTracker(_logger, OnDevicesChanged);
        _unsent = new Unsent(_options.PluginId, _logger);

        var factory = new MqttFactory();
        _mqtt = factory.CreateMqttClient();

        // Notices ride on the heartbeat, so a change publishes one immediately —
        // otherwise a condition raised at startup would not reach the UI until
        // the next beat, up to a minute later.
        Notices = new PluginNotices(() =>
        {
            if (_mgmt is not null && _mqtt.IsConnected)
                _ = PublishHeartbeatAsync();
        });
        _connection = new ConnectionHealth(Notices);
        _subscriptions = new SubscriptionAnswers(Notices, _logger);

        _mqtt.ApplicationMessageReceivedAsync += HandleMessageAsync;
        _mqtt.DisconnectedAsync += HandleDisconnectedAsync;
    }

    // ── Connection ────────────────────────────────────────────────────────

    /// <summary>Connect to the homeCore MQTT broker.</summary>
    /// <remarks>
    /// Throws when the broker can't be reached. Once connected, a lost
    /// connection is reconnected on its own: <see cref="OnDisconnected"/>
    /// fires, then <see cref="OnConnected"/> again once the SDK is back.
    /// Throws <see cref="DuplicatePluginException"/> when this process already
    /// has a connection with this plugin id to the same broker (host and
    /// port), this client's own included: two clients with one id knock each
    /// other off the broker every few seconds. Clients on different brokers
    /// can share an id. The id is free again once <see cref="StopAsync"/> or
    /// disposal is done.
    /// </remarks>
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        var key = LiveIds.Claim(
            _options.PluginId, _options.EffectiveBrokerHost, _options.EffectiveBrokerPort);
        Interlocked.Exchange(ref _claimKey, key);
        try
        {
            await ConnectOnceAsync(ct);
        }
        catch (MqttConnectingFailedException ex) when (ConnectionHealth.IsLoginRefused(ex))
        {
            _connection.LoginRefused(ex.ResultCode.ToString());
            ReleaseId();
            throw;
        }
        catch
        {
            // Not connected: free the id so the caller can try again. A
            // failure after connecting (in OnConnected, say) leaves the
            // connection up, and it keeps the id.
            if (!_mqtt.IsConnected) ReleaseId();
            throw;
        }
    }

    private void ReleaseId()
    {
        if (Interlocked.Exchange(ref _claimKey, null) is { } key)
            LiveIds.Release(key);
    }

    private async Task ConnectOnceAsync(CancellationToken ct)
    {
        Supervised.Watch(_options.PluginId, _logger, StopAsync);
        WatchStopSignals();
        var mqttOptions = BuildMqttOptions();
        await _mqtt.ConnectAsync(mqttOptions, ct);
        _connection.Connected();
        _mqttOptions = mqttOptions;
        _logger.LogInformation(
            "Plugin {PluginId} connected to homeCore's broker at {Host}:{Port}; subscribing to its topics and publishing its alerts",
            PluginId, _options.EffectiveBrokerHost, _options.EffectiveBrokerPort);
        await AfterConnectAsync(ct);
        // Dropped again before _mqttOptions was set, when nothing reconnects.
        if (!_mqtt.IsConnected && !_closing) StartReconnecting();
    }

    /// <summary>The options every connect uses, the first and each reconnect.</summary>
    internal MqttClientOptions BuildMqttOptions()
    {
        var builder = new MqttClientOptionsBuilder()
            .WithTcpServer(_options.EffectiveBrokerHost, _options.EffectiveBrokerPort)
            .WithClientId(_options.PluginId)
            .WithCleanSession(true)
            // A dead connection is noticed within twice this. Longer than the
            // 30 s something is news for, and a link that came back on the same
            // connection would deliver a press from a minute ago.
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(15))
            // What the broker says for this plugin when its connection ends
            // without a goodbye: the same retained "offline" on its status
            // topic that StopAsync publishes. Without it, a plugin that was
            // killed, crashed, or lost its network read as running, its
            // devices online, until its heartbeats were missed. The next
            // heartbeat after it reconnects says it is back.
            .WithWillTopic($"homecore/plugins/{_options.PluginId}/status")
            .WithWillPayload("offline")
            .WithWillQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .WithWillRetain(true);

        var password = _options.EffectivePassword;
        if (!string.IsNullOrEmpty(password))
            builder.WithCredentials(_options.PluginId, password);

        var options = builder.Build();
        // Without TCP_NODELAY, messages sent faster than ~20/s wait in batches
        // of up to 40 ms (Nagle's algorithm meeting the broker's delayed ACK).
        // MQTTnet 4 already defaults NoDelay to true, and its builder has no
        // setting for it; it is set here so it never rests on that default.
        ((MqttClientTcpOptions)options.ChannelOptions).NoDelay = true;
        return options;
    }

    /// <summary>
    /// Subscribe to one topic and read the broker's answer: a refusal is
    /// logged and raises <c>subscription_refused</c>, an acceptance clears it
    /// for that topic. Every subscription the SDK makes goes through here.
    /// </summary>
    private async Task SubscribeTopicAsync(string topic, CancellationToken ct = default)
    {
        var result = await _mqtt.SubscribeAsync(
            new MqttTopicFilterBuilder()
                .WithTopic(topic)
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .Build(),
            ct);
        _subscriptions.Observe(result);
    }

    /// <summary>
    /// The broker's answers so far, for tests: the topics it refused on this
    /// connection.
    /// </summary>
    internal SubscriptionAnswers Subscriptions => _subscriptions;

    /// <summary>
    /// What every connect does, the first and each reconnect: subscribe to
    /// what the broker forgot, say the alerts and manifest again, and run
    /// <see cref="OnConnected"/>.
    /// </summary>
    private async Task AfterConnectAsync(CancellationToken ct)
    {
        // Every topic is asked for again below, so forget what the last
        // connection refused; subscription_refused stays up until the new
        // answers say otherwise.
        _subscriptions.NewConnection();

        // Re-subscribe to the devices we already knew about. On a reconnect the
        // broker has forgotten our subscriptions, and OnConnected may register
        // the same devices again — idempotent, but this covers lazy
        // registration. There is deliberately no `homecore/devices/+/cmd`
        // wildcard here: it delivered every other plugin's commands to this one.
        // And the other devices whose state this plugin follows. Each is
        // looked at as its turn comes, so what the plugin drops meanwhile
        // stays dropped.
        var asked = new List<Task>();
        List<string> followed;
        lock (_followLock)
        {
            _commandsAsked.Clear();
            followed = _stateDevices.Order(StringComparer.Ordinal).ToList();
        }
        foreach (var deviceId in _devices.Snapshot().Order(StringComparer.Ordinal))
            lock (_followLock)
                if (_devices.Contains(deviceId))
                    asked.Add(AskAgainAsync(AskForCommandsAsync(deviceId), $"the commands of {deviceId}"));
        foreach (var deviceId in followed)
            lock (_followLock)
                if (_stateDevices.Contains(deviceId))
                    asked.Add(AskAgainAsync(AskForStateAsync(deviceId), $"the state of {deviceId}"));
        await Task.WhenAll(asked);

        // Say the alerts again: a restarted core's broker has forgotten them.
        await RepublishAlertsAsync();

        if (_mgmt is not null)
        {
            await AskAgainAsync(
                SubscribeTopicAsync($"homecore/plugins/{PluginId}/manage/cmd", ct), "homeCore's management commands");
            await PublishCapabilitiesAsync();
        }

        if (OnConnected is { } hooks)
            foreach (var hook in hooks.GetInvocationList().Cast<Func<Task>>())
                await hook();

        // The set of devices changed while there was no connection: say the
        // new count now rather than at the next regular heartbeat.
        if (_deviceBeatOwed) await SendDeviceBeatAsync();

        // After all the rest: what was logged while it was away.
        await SendHeldLinesAsync();
    }

    /// <summary>
    /// One of the subscriptions of a new connection. One that fails is said
    /// and does not stop the rest, unless the connection is gone again.
    /// </summary>
    private async Task AskAgainAsync(Task asking, string what)
    {
        try { await asking; }
        catch (Exception ex) when (_mqtt.IsConnected)
        {
            _logger.LogError(
                "Plugin {PluginId} could not subscribe to {What} after connecting: {Error}. None of it reaches the plugin until the next reconnect",
                PluginId, what, ex.Message);
        }
    }

    /// <summary>
    /// Subscribe to a device's commands, once per connection: a plugin that
    /// registers its devices on every connect asked for each twice. Called
    /// with <c>_followLock</c> held.
    /// </summary>
    private async Task AskForCommandsAsync(string deviceId)
    {
        if (!_mqtt.IsConnected || !_commandsAsked.Add(deviceId)) return;
        var topic = DeviceIds.DeviceTopic(deviceId, "cmd");
        var granted = false;
        try
        {
            await SubscribeTopicAsync(topic);
            granted = !_subscriptions.Refused.Contains(topic);
        }
        finally
        {
            // Or asking once more would do nothing.
            if (!granted)
                lock (_followLock) _commandsAsked.Remove(deviceId);
        }
    }

    /// <summary>Subscribe to a device's state, whole and partial.</summary>
    private Task AskForStateAsync(string deviceId) => Task.WhenAll(
        SubscribeTopicAsync(DeviceIds.DeviceTopic(deviceId, "state")),
        SubscribeTopicAsync(DeviceIds.DeviceTopic(deviceId, "state/partial")));

    // ── State Publishing ──────────────────────────────────────────────────

    /// <summary>
    /// A partial that takes attribute names out of the device's stored state:
    /// <c>{"_hc": {"remove": [...]}}</c>, for <see cref="PublishStatePartialAsync"/>.
    /// For names a plugin no longer publishes (moved to the shared vocabulary):
    /// homeCore keeps a null in a partial as a null, so sending the old name as
    /// null would leave it there.
    /// </summary>
    public static JsonObject RemovalPatch(params string[] names)
    {
        var list = new JsonArray();
        foreach (var n in names) list.Add(n);
        return new JsonObject { ["_hc"] = new JsonObject { ["remove"] = list } };
    }

    /// <summary>Publish full device state (retained).</summary>
    public Task PublishStateAsync(string deviceId, object state, JsonObject? change = null)
    {
        var payload = WithChangeMetadata(state, change);
        SayIfBroughtOnline(deviceId);
        return PublishAsync(DeviceIds.DeviceTopic(deviceId, "state"), payload, retain: true);
    }

    /// <summary>
    /// Publish partial device state (not retained): only the keys given. A null is
    /// kept as a null (a value the device can't read now); to take keys out, send
    /// <see cref="RemovalPatch"/>.
    /// </summary>
    public Task PublishStatePartialAsync(string deviceId, object patch, JsonObject? change = null)
    {
        var payload = WithChangeMetadata(patch, change);
        SayIfBroughtOnline(deviceId);
        return PublishAsync(DeviceIds.DeviceTopic(deviceId, "state/partial"), payload, retain: false);
    }

    /// <summary>
    /// Publish full device state caused by an inbound command. homeCore takes it
    /// as proof that the command was done, unless the state says otherwise: see
    /// <see cref="PublishStatePartialForCommandAsync"/>.
    /// </summary>
    public Task PublishStateForCommandAsync(
        string deviceId, object state, JsonElement commandPayload, string? fallbackSource = null)
    {
        var (change, _) = ChangeReported(deviceId, commandPayload, state, fallbackSource);
        return PublishStateAsync(deviceId, state, change);
    }

    /// <summary>
    /// Publish partial device state caused by an inbound command: this is what
    /// came of it.
    /// </summary>
    /// <remarks>
    /// It carries the command's id, which homeCore takes as proof that the
    /// command was done. So don't credit a command with everything the device
    /// reports in the seconds after it: a lock told to lock that reported
    /// <c>jammed</c>, or only its battery, counted as locked. The id is left
    /// out when the patch contradicts an attribute the command sets, or has
    /// none of them; who asked is said all the same. For an action
    /// (<c>{"action": …}</c>) that can't be told, and the plugin is believed:
    /// use <see cref="AskedByCommand"/> when the change doesn't show the action
    /// was done. A command done that shows in other attributes than it named
    /// needs its result: <see cref="PublishCommandResultAsync"/>.
    /// </remarks>
    public Task PublishStatePartialForCommandAsync(
        string deviceId, object patch, JsonElement commandPayload, string? fallbackSource = null)
    {
        var (change, done) = ChangeReported(deviceId, commandPayload, patch, fallbackSource);
        var payload = WithChangeMetadata(patch, change);
        if (done) payload = WithCommandId(payload, commandPayload);
        SayIfBroughtOnline(deviceId);
        return PublishAsync(DeviceIds.DeviceTopic(deviceId, "state/partial"), payload, retain: false);
    }

    // ── Availability ──────────────────────────────────────────────────────

    /// <summary>Publish device availability (retained).</summary>
    /// <remarks>
    /// homeCore takes any state published for a device as a sign of life, and
    /// shows the device online from then on. So a device that is to read offline
    /// with new values gets its state first and its offline after it.
    /// </remarks>
    public Task PublishAvailabilityAsync(string deviceId, bool online)
    {
        var topic = DeviceIds.DeviceTopic(deviceId, "availability");
        if (online) _saidOffline.TryRemove(deviceId, out _);
        else _saidOffline[deviceId] = true;
        return PublishRawAsync(topic, online ? "online" : "offline", retain: true);
    }

    /// <summary>Devices last said to be offline.</summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, bool> _saidOffline = new();

    /// <summary>
    /// A state is published for a device this plugin last called offline. Said
    /// once for each time it went offline.
    /// </summary>
    private void SayIfBroughtOnline(string deviceId)
    {
        if (_saidOffline.TryRemove(deviceId, out _))
            _logger.LogDebug(
                "Plugin {PluginId} publishes a state for {DeviceId}, which it last said is offline: homeCore shows it online from here on, though the broker still keeps its offline. Publish its availability after the state, whichever it is",
                PluginId, deviceId);
    }

    // ── Command Results ───────────────────────────────────────────────────

    /// <summary>
    /// Say how a command to <paramref name="deviceId"/> went, once you have
    /// acted on it.
    /// </summary>
    /// <remarks>
    /// Publishes <c>{"ok", "code"?, "message"?, "command_id"?}</c> to
    /// the device's <c>cmd/result</c> topic (QoS 1, not retained).
    /// Pass the answered command's <paramref name="commandId"/> (read with
    /// <see cref="CommandId"/> before queuing it): homeCore then settles
    /// exactly that command, and ignores an answer for one it no longer waits
    /// on. Without it, homeCore settles the oldest command to the device it
    /// still waits on, which a late answer can get wrong.
    /// <c>ok: false</c> marks the command failed, with
    /// <paramref name="message"/> shown to the operator; <c>ok: true</c>
    /// confirms it even when the device's state did not change. Optional — a
    /// state update after the command also confirms it.
    /// </remarks>
    /// <param name="deviceId">The device the command was for.</param>
    /// <param name="ok">Whether the command was carried out.</param>
    /// <param name="code">Short machine-readable reason, e.g. <c>unreachable</c>.</param>
    /// <param name="message">Plain-language explanation for the operator.</param>
    /// <param name="commandId">The answered command's id (<see cref="CommandId"/>).</param>
    public Task PublishCommandResultAsync(
        string deviceId, bool ok, string? code = null, string? message = null,
        string? commandId = null)
    {
        var result = new JsonObject { ["ok"] = ok };
        if (code is not null) result["code"] = code;
        if (message is not null) result["message"] = message;
        if (commandId is not null) result["command_id"] = commandId;
        return PublishRawAsync(DeviceIds.DeviceTopic(deviceId, "cmd/result"), result.ToJsonString(), retain: false);
    }

    // ── Connection Health ─────────────────────────────────────────────────

    /// <summary>
    /// Count a command this plugin received but could not queue or handle.
    /// </summary>
    /// <remarks>
    /// Call it wherever a command is thrown away — a full queue, a device
    /// that isn't ready — so the heartbeat's <c>dropped_commands</c> tells the
    /// operator commands are being lost. The SDK calls it itself when an
    /// <see cref="OnCommand"/> handler throws.
    /// </remarks>
    /// <returns>The new total.</returns>
    public long DroppedCommand() => Interlocked.Increment(ref _droppedCommands);

    /// <summary>Commands dropped since the process started.</summary>
    public long DroppedCommands => Interlocked.Read(ref _droppedCommands);

    /// <summary>
    /// Random, chosen once per process start and sent on every heartbeat as
    /// <c>instance_id</c>: two values for one plugin id mean two processes.
    /// </summary>
    public static string InstanceId => ConnectionHealth.InstanceId;

    /// <summary>Accepted broker connections since start (1 = never reconnected).</summary>
    public long Connects => _connection.Connects;

    /// <summary>
    /// Connections that ended within 5 s of being accepted — most likely
    /// knocked off by another client using this plugin's id.
    /// </summary>
    public long Replaced => _connection.Replaced;

    /// <summary>
    /// Set one entry of the heartbeat's <c>diagnostics</c>; <c>null</c>
    /// removes it.
    /// </summary>
    /// <remarks>
    /// Free-form, plugin-specific facts that help someone troubleshoot from a
    /// distance: when the plugin last heard from its hub, whether its event
    /// stream is up. homeCore passes them through unchanged and shows them on
    /// the plugin's page. They go out with the next heartbeat. Strings,
    /// numbers and booleans convert to <see cref="JsonNode"/> implicitly.
    /// </remarks>
    public void SetDiagnostic(string key, JsonNode? value)
    {
        lock (_diagnosticsLock)
        {
            if (value is null) _diagnostics.Remove(key);
            else _diagnostics[key] = value.DeepClone();
        }
    }

    /// <summary>Replace the whole <c>diagnostics</c> object.</summary>
    public void SetDiagnostics(JsonObject diagnostics)
    {
        var copy = (JsonObject)diagnostics.DeepClone();
        lock (_diagnosticsLock) _diagnostics = copy;
    }

    /// <summary>A copy of what the next heartbeat will carry as <c>diagnostics</c>.</summary>
    public JsonObject Diagnostics
    {
        get
        {
            lock (_diagnosticsLock) return (JsonObject)_diagnostics.DeepClone();
        }
    }

    // ── Plugin Status ─────────────────────────────────────────────────────

    /// <summary>Publish plugin status: "active", "degraded", or "offline" (retained).</summary>
    public Task PublishPluginStatusAsync(string status) =>
        PublishRawAsync($"homecore/plugins/{PluginId}/status", status, retain: true);

    // ── Alerts ────────────────────────────────────────────────────────────

    /// <summary>
    /// Say which of the plugin's alerts are true of a device now — the whole
    /// list; an empty one clears them. Each names a kind declared in
    /// <see cref="Capabilities.AlertKinds"/>; homeCore decides whether it is
    /// shown and where it is sent.
    /// </summary>
    /// <remarks>
    /// Retained, and said again on every reconnect, so set it when something
    /// changes, not on a timer. Set while disconnected, it is held and
    /// published on the next connect.
    /// </remarks>
    public Task SetAlertsAsync(string deviceId, IEnumerable<PluginAlert> alerts) =>
        PublishAlertsAsync(DeviceIds.DeviceTopic(deviceId, "alerts"), alerts);

    /// <summary>
    /// The same as <see cref="SetAlertsAsync"/> for the plugin's alerts about
    /// itself — a login that expired, a bridge that needs its button pressed.
    /// </summary>
    public Task SetPluginAlertsAsync(IEnumerable<PluginAlert> alerts) =>
        PublishAlertsAsync($"homecore/plugins/{PluginId}/alerts", alerts);

    private async Task PublishAlertsAsync(string topic, IEnumerable<PluginAlert> alerts)
    {
        var payload = AlertWire.Serialize(alerts);
        Task sending;
        lock (_alertsLock)
        {
            _alerts.Hold(topic, payload);
            if (PublishSink is null && !_mqtt.IsConnected) return; // said on connect
            sending = PublishRawAsync(topic, payload, retain: true);
        }
        await sending;
        _alerts.Delivered(topic, payload);
    }

    private async Task RepublishAlertsAsync()
    {
        foreach (var (topic, _) in _alerts.Snapshot())
        {
            try
            {
                string payload;
                Task sending;
                // Looked at as its turn comes: an alert cleared since the
                // list was read was said again after its clearing.
                lock (_alertsLock)
                {
                    if (_alerts.Held(topic) is not { } held) continue;
                    payload = held;
                    sending = PublishRawAsync(topic, payload, retain: true);
                }
                await sending;
                _alerts.Delivered(topic, payload);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex,
                    "Plugin {PluginId} could not publish its alerts on {Topic} again after connecting: {Error}. A homeCore that restarted does not show them until the next connect or the next change",
                    PluginId, topic, ex.Message);
            }
        }
    }

    // ── Events ────────────────────────────────────────────────────────────

    /// <summary>Publish a structured event to homecore/events/{eventType}.</summary>
    public Task PublishEventAsync(string eventType, object payload) =>
        PublishAsync($"homecore/events/{eventType}", payload, retain: false);

    // ── Device Registration ───────────────────────────────────────────────

    /// <summary>Register a device with a JSON capability schema.</summary>
    /// <param name="deviceId">The device id, best built with <see cref="DeviceId"/>.</param>
    /// <param name="name">The display name.</param>
    /// <param name="capabilities">The device's JSON capability schema.</param>
    /// <param name="area">The area it is in, if known.</param>
    /// <exception cref="ArgumentException">
    /// <paramref name="deviceId"/> is not <c>&lt;instance&gt;.&lt;local id&gt;</c>;
    /// nothing is sent.
    /// </exception>
    public Task RegisterDeviceAsync(
        string deviceId, string name, object capabilities, string? area = null)
    {
        DeviceIds.Require(deviceId);
        var payload = new JsonObject
        {
            ["device_id"] = deviceId,
            ["plugin_id"] = PluginId,
            ["name"] = name,
            ["capabilities"] = JsonSerializer.SerializeToNode(capabilities),
        };
        if (area is not null) payload["area"] = area;
        return RegisterAsync(deviceId, payload);
    }

    /// <summary>Register a device by type name (homeCore resolves capabilities from catalog).</summary>
    /// <param name="deviceId">The device id, best built with <see cref="DeviceId"/>.</param>
    /// <param name="name">The display name.</param>
    /// <param name="deviceType">A built-in device type.</param>
    /// <param name="area">The area it is in, if known.</param>
    /// <exception cref="ArgumentException">
    /// <paramref name="deviceId"/> is not <c>&lt;instance&gt;.&lt;local id&gt;</c>;
    /// nothing is sent.
    /// </exception>
    public Task RegisterDeviceTypedAsync(
        string deviceId, string name, string deviceType, string? area = null)
    {
        DeviceIds.Require(deviceId);
        var payload = new JsonObject
        {
            ["device_id"] = deviceId,
            ["plugin_id"] = PluginId,
            ["name"] = name,
            ["device_type"] = deviceType,
        };
        if (area is not null) payload["area"] = area;
        return RegisterAsync(deviceId, payload);
    }

    /// <summary>Register a device with all optional fields.</summary>
    /// <param name="deviceId">The device id, best built with <see cref="DeviceId"/>.</param>
    /// <param name="name">The display name.</param>
    /// <param name="deviceType">A built-in device type.</param>
    /// <param name="area">The area it is in, if known.</param>
    /// <param name="capabilities">The device's JSON capability schema.</param>
    /// <exception cref="ArgumentException">
    /// <paramref name="deviceId"/> is not <c>&lt;instance&gt;.&lt;local id&gt;</c>;
    /// nothing is sent.
    /// </exception>
    public Task RegisterDeviceFullAsync(
        string deviceId, string name,
        string? deviceType = null, string? area = null, object? capabilities = null)
    {
        DeviceIds.Require(deviceId);
        var payload = new JsonObject
        {
            ["device_id"] = deviceId,
            ["plugin_id"] = PluginId,
            ["name"] = name,
        };
        if (deviceType is not null) payload["device_type"] = deviceType;
        if (area is not null) payload["area"] = area;
        if (capabilities is not null) payload["capabilities"] = JsonSerializer.SerializeToNode(capabilities);
        return RegisterAsync(deviceId, payload);
    }

    /// <summary>Publish a registration, then track the device and subscribe to its commands.</summary>
    private async Task RegisterAsync(string deviceId, JsonObject payload)
    {
        await PublishAsync($"homecore/plugins/{PluginId}/register", payload, retain: false);
        await TrackDeviceAsync(deviceId);
    }

    /// <summary>Publish a device capability schema (retained).</summary>
    public Task RegisterDeviceSchemaAsync(string deviceId, object schema) =>
        PublishAsync(DeviceIds.DeviceTopic(deviceId, "schema"), schema, retain: true);

    /// <summary>
    /// Receive commands for one device.
    /// </summary>
    /// <remarks>
    /// Every <c>RegisterDevice*</c> call does this for you, so you rarely need
    /// it. Reach for it only when homeCore knows about a device this plugin did
    /// not register.
    /// </remarks>
    /// <exception cref="ArgumentException">
    /// <paramref name="deviceId"/> is not <c>&lt;instance&gt;.&lt;local id&gt;</c>.
    /// </exception>
    public Task SubscribeCommandsAsync(string deviceId)
    {
        DeviceIds.Require(deviceId);
        lock (_followLock)
        {
            _devices.Add(deviceId);
            return AskForCommandsAsync(deviceId);
        }
    }

    /// <summary>Stop receiving commands for one device.</summary>
    public Task UnsubscribeCommandsAsync(string deviceId)
    {
        lock (_followLock)
        {
            _devices.Remove(deviceId);
            _commandsAsked.Remove(deviceId);
            return _mqtt.IsConnected
                ? _mqtt.UnsubscribeAsync(DeviceIds.DeviceTopic(deviceId, "cmd"))
                : Task.CompletedTask;
        }
    }

    /// <summary>
    /// Remember across restarts which devices this plugin registered.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Call once at startup, before registering anything. The plugin id is
    /// inserted into the filename, so plugins sharing a config directory cannot
    /// share a snapshot and retire each other's devices.
    /// </para>
    /// <para>
    /// Without this, <see cref="ReconcileDevicesAsync"/> can only see devices
    /// registered in the <i>current</i> process, so anything dropped while the
    /// plugin was down lingers in homeCore forever.
    /// </para>
    /// </remarks>
    /// <param name="path">
    /// Typically <c>&lt;configDir&gt;/.published-device-ids.json</c>.
    /// </param>
    public void EnableDevicePersistence(string path) =>
        _devices.EnablePersistence(DeviceTracker.ScopedSnapshotPath(path, PluginId));

    /// <summary>
    /// Unregister every device this plugin knows about that is not in
    /// <paramref name="live"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The "set what is live this cycle, let the SDK clean up the rest"
    /// workflow. Combined with <see cref="EnableDevicePersistence"/> it also
    /// retires devices registered in earlier runs.
    /// </para>
    /// <para>
    /// <b>Only call this after a sync you trust.</b> On a partial fetch it will
    /// unregister live devices behind a temporarily unreachable upstream —
    /// which looks exactly like the bug it exists to prevent, but worse,
    /// because the devices were fine. Track an "everything succeeded" flag
    /// across your per-source loop and pass the live set only when it holds.
    /// </para>
    /// <para>
    /// Ids in <paramref name="live"/> that were never registered are reported
    /// in <see cref="ReconcileReport.UnknownInLive"/> and otherwise ignored —
    /// register them first if you meant to keep them.
    /// </para>
    /// </remarks>
    public async Task<ReconcileReport> ReconcileDevicesAsync(IEnumerable<string> live)
    {
        var liveSet = live as HashSet<string> ?? new HashSet<string>(live);
        var known = _devices.Snapshot();

        var stale = known.Except(liveSet).OrderBy(x => x, StringComparer.Ordinal).ToList();
        var unknown = liveSet.Except(known).OrderBy(x => x, StringComparer.Ordinal).ToList();

        var unregistered = new List<string>(stale.Count);
        var failed = new List<string>();
        foreach (var deviceId in stale)
        {
            try
            {
                await UnregisterDeviceAsync(deviceId);
                unregistered.Add(deviceId);
                _logger.LogInformation(
                    "Plugin {PluginId} removed device {DeviceId} from homeCore: it was registered before but its system no longer reports it",
                    PluginId, deviceId);
            }
            catch (Exception ex)
            {
                // One failure must not stop the rest.
                failed.Add(deviceId);
                _logger.LogWarning(
                    "Plugin {PluginId} could not remove device {DeviceId} from homeCore, though its system no longer reports it: {Error}. It stays in the plugin's list and is tried again at the next check",
                    PluginId, deviceId, ex.Message);
            }
        }

        if (unknown.Count > 0)
        {
            _logger.LogDebug(
                "ReconcileDevices saw {Count} live ids not registered with the SDK; "
                + "register them first if they should be kept", unknown.Count);
        }

        return new ReconcileReport
        {
            StaleUnregistered = unregistered,
            UnknownInLive = unknown,
            Failed = failed,
        };
    }

    /// <summary>
    /// Receive <i>state</i> updates for a device this plugin does not own.
    /// </summary>
    /// <remarks>
    /// For cross-device consumers — a thermostat reading sensors that belong to
    /// other plugins. Whole states arrive on <see cref="OnState"/>, or on
    /// <see cref="OnStateWithRetain"/> with the MQTT retain flag, and the
    /// partial updates most plugins send between them on
    /// <see cref="OnStatePartial"/>. The broker ACL
    /// has to allow it: such a plugin needs
    /// <c>allow_sub = ["homecore/devices/+/+/state"]</c>, broader than a
    /// typical plugin's.
    /// </remarks>
    /// <exception cref="ArgumentException">
    /// <paramref name="deviceId"/> is not <c>&lt;instance&gt;.&lt;local id&gt;</c>.
    /// </exception>
    public async Task SubscribeStateAsync(string deviceId)
    {
        DeviceIds.Require(deviceId);
        Task asking;
        lock (_followLock)
        {
            _stateDevices.Add(deviceId);
            // Kept until UnsubscribeStateAsync and asked for again on every
            // connect, so it can be called before ConnectAsync too.
            if (!_mqtt.IsConnected) return;
            asking = AskForStateAsync(deviceId);
        }
        await asking;
    }

    /// <summary>Stop receiving state for a device.</summary>
    public async Task UnsubscribeStateAsync(string deviceId)
    {
        var topic = DeviceIds.DeviceTopic(deviceId, "state");
        var partial = DeviceIds.DeviceTopic(deviceId, "state/partial");
        Task dropping;
        lock (_followLock)
        {
            _stateDevices.Remove(deviceId);
            if (!_mqtt.IsConnected) return;
            dropping = Task.WhenAll(_mqtt.UnsubscribeAsync(topic), _mqtt.UnsubscribeAsync(partial));
        }
        await dropping;
    }

    /// <summary>
    /// Record a device as ours and subscribe to its command topic.
    /// </summary>
    /// <remarks>
    /// Registration and subscription are one step here on purpose. In the Rust
    /// SDK they are separate calls, and forgetting the second is the classic
    /// first-plugin bug: the device appears in homeCore, its state updates, and
    /// every command silently goes nowhere.
    /// </remarks>
    private Task TrackDeviceAsync(string deviceId) => SubscribeCommandsAsync(deviceId);

    /// <summary>Unregister a device: clear retained topics and publish unregister message.</summary>
    public async Task UnregisterDeviceAsync(string deviceId)
    {
        var alerts = DeviceIds.DeviceTopic(deviceId, "alerts");
        Task clearing;
        lock (_alertsLock)
        {
            // Or they would be said again at every connect, of a device that
            // is gone.
            _alerts.Forget(alerts);
            clearing = ClearRetainedAsync(alerts);
        }
        await clearing;
        await ClearRetainedAsync(DeviceIds.DeviceTopic(deviceId, "state"));
        await ClearRetainedAsync(DeviceIds.DeviceTopic(deviceId, "availability"));
        await ClearRetainedAsync(DeviceIds.DeviceTopic(deviceId, "schema"));
        await PublishAsync(
            $"homecore/plugins/{PluginId}/unregister",
            new { device_id = deviceId },
            retain: false);
        await UnsubscribeCommandsAsync(deviceId);
    }

    // ── Management Protocol ───────────────────────────────────────────────

    /// <summary>
    /// Enable the management protocol: heartbeat publisher + command listener
    /// for get_config, set_config, set_log_level, and ping.
    /// Call after ConnectAsync, before RunAsync.
    /// </summary>
    public async Task EnableManagementAsync(ManagementOptions options, CancellationToken ct = default)
    {
        _mgmt = options;
        if (options.Capabilities is not null) options.Capabilities.PluginId = PluginId;

        // Subscribe to management command topic.
        await SubscribeTopicAsync($"homecore/plugins/{PluginId}/manage/cmd", ct);

        await PublishCapabilitiesAsync();

        // Start heartbeat publisher, and beat once now rather than making the
        // operator wait a full interval to see the plugin at all. OnConnected
        // calls this again after every reconnect, so replace the loop a
        // previous call started rather than adding one.
        var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Interlocked.Exchange(ref _heartbeatCts, cts)?.Cancel();
        _ = Task.Run(() => HeartbeatLoopAsync(options, cts.Token), cts.Token);
        await PublishHeartbeatAsync();

        _logger.LogInformation(
            "Plugin {PluginId} answers homeCore's management commands and sends a heartbeat every {Interval}s",
            PluginId, options.HeartbeatIntervalSecs);
    }

    /// <summary>
    /// Carry and serve the plugin's own screens: the built UI folder
    /// <paramref name="dir"/> (its <c>manifest.json</c> says where each
    /// component goes). They are declared on the manifest under
    /// <paramref name="version"/> — the plugin's — with a hash of the files as
    /// their <c>build</c>, and served from <paramref name="dir"/> when homeCore
    /// asks; homeCore passes them through to the app and keeps none.
    /// </summary>
    /// <remarks>
    /// A folder that isn't there, or offers nothing, is said in the log and
    /// skipped — the app then shows its generic screens. Call it before
    /// <see cref="EnableManagementAsync"/>:
    /// <code>
    /// if (Ui.FindDir() is { } dir) client.WithUiDir(dir, "1.2.0");
    /// </code>
    /// </remarks>
    public PluginClient WithUiDir(string dir, string version)
    {
        try
        {
            var ui = Ui.Load(dir, version);
            _logger.LogInformation(
                "Plugin {PluginId} offers its own screens to the app from {Dir} (build {Build})",
                PluginId, dir, ui.Build);
            _ui = ui;
            _uiDir = dir;
        }
        catch (UiException ex)
        {
            _logger.LogWarning(
                "No plugin UI offered by plugin {PluginId}: its UI folder {Dir} could not be used ({Error}). The app shows its generic screens for this plugin",
                PluginId, dir, ex.Message);
        }
        return this;
    }

    // ── Event Loop ────────────────────────────────────────────────────────

    /// <summary>
    /// Block until the plugin is stopped, or until <paramref name="ct"/> is
    /// cancelled, which stops it as <see cref="StopAsync"/> does. The MQTT
    /// client handles messages via events.
    /// </summary>
    public async Task RunAsync(CancellationToken ct = default)
    {
        _logger.LogInformation(
            "Plugin {PluginId} running: handling its messages until it is stopped", PluginId);
        try
        {
            await _stopped.Task.WaitAsync(ct);
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation(
                "Plugin {PluginId} shutting down: the cancellation token given to RunAsync was cancelled", PluginId);
            // OnStop included: it used to return here, and the program ended
            // with nothing left safe and every device reading online.
            await Task.WhenAny(StopAsync(), Task.Delay(StopDeadline));
        }
    }

    // ── Stopping ──────────────────────────────────────────────────────────

    /// <summary>
    /// Stop: run <see cref="OnStop"/>, mark every registered device offline,
    /// report the plugin offline, disconnect, and let <see cref="RunAsync"/>
    /// return.
    /// </summary>
    /// <remarks>
    /// Run on SIGTERM (how homeCore and a plugin runtime stop a plugin) and on
    /// Ctrl-C, which then exit the process, so a stopped plugin's devices read
    /// offline at once rather than showing their last state as if nothing had
    /// happened. Called directly, it leaves the process running. Safe to call
    /// more than once: every call returns the same task.
    /// </remarks>
    public Task StopAsync()
    {
        lock (_stopLock)
            return _stopping ??= StopOnceAsync();
    }

    private async Task StopOnceAsync()
    {
        _closing = true;
        await CancelDeviceBeatAsync();
        // First of all that is said: homeCore then takes the goodbyes below
        // as this copy's, not the plugin's, when another copy still runs.
        await PublishStoppingHeartbeatAsync();
        if (_unsent.Count is > 0 and var unsent)
            _logger.LogWarning(
                "Plugin {PluginId} is stopping with {Count} messages it could not send while it had no connection to homeCore's broker. They are not sent; homeCore does not get them",
                PluginId, unsent);
        if (OnStop is { } hook)
        {
            try
            {
                var run = Task.Run(hook);
                if (await Task.WhenAny(run, Task.Delay(StopHookLimit)) != run)
                    _logger.LogWarning(
                        "Plugin {PluginId}'s own OnStop hook ran past its 1 s limit; marking its devices offline and stopping without waiting for it",
                        PluginId);
                else
                    await run;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "Plugin {PluginId}'s own OnStop hook threw while the plugin was stopping: {Error}. It stops anyway, marking its devices offline",
                    PluginId, ex.Message);
            }
        }
        _heartbeatCts?.Cancel();
        if (PublishSink is null && !_mqtt.IsConnected)
            _logger.LogInformation(
                "Plugin {PluginId} stopping as asked. It has no connection to homeCore's broker, which has said the plugin is offline already",
                PluginId);
        else
            await SayGoodbyeAsync();
        if (_mqtt.IsConnected)
            await WithinAsync(
                Quietly(_mqtt.DisconnectAsync(), "disconnecting from the broker"),
                DisconnectLimit, "disconnect");
        ReleaseId();
        _stopped.TrySetResult();
    }

    /// <summary>
    /// Every device offline, then the plugin. All sent at once and waited for
    /// together: one after the other's acknowledgement, over a network, the
    /// devices of a large plugin were not all marked when its time to stop was
    /// up.
    /// </summary>
    private async Task SayGoodbyeAsync()
    {
        var ids = _devices.Snapshot().OrderBy(x => x, StringComparer.Ordinal).ToList();
        var said = ids
            .Select(id => Quietly(PublishAvailabilityAsync(id, false), $"marking device {id} offline"))
            .ToList();
        said.Add(Quietly(PublishPluginStatusAsync("offline"), "reporting the plugin offline"));
        if (await WithinAsync(Task.WhenAll(said), GoodbyeLimit, "have its goodbye acknowledged"))
            _logger.LogInformation(
                "Plugin {PluginId} stopping as asked: its {Count} devices and the plugin itself are marked offline in homeCore before it disconnects",
                PluginId, ids.Count);
    }

    /// <summary>How long the stop waits for the broker to acknowledge the goodbye, as in the Node.js SDK.</summary>
    private static readonly TimeSpan GoodbyeLimit = TimeSpan.FromMilliseconds(700);

    /// <summary>How long the stop waits for the DISCONNECT to go.</summary>
    private static readonly TimeSpan DisconnectLimit = TimeSpan.FromMilliseconds(300);

    /// <summary>
    /// Wait for a step of the stop, which never throws, no longer than
    /// <paramref name="limit"/>: a broker that has stopped answering must not
    /// hold it up. Whether it was done in time.
    /// </summary>
    private async Task<bool> WithinAsync(Task step, TimeSpan limit, string what)
    {
        if (await Task.WhenAny(step, Task.Delay(limit)) == step) return true;
        _logger.LogWarning(
            "Plugin {PluginId} could not {What} within {Limit} ms: the broker is not answering. It stops without waiting for it",
            PluginId, what, limit.TotalMilliseconds);
        return false;
    }

    private async Task Quietly(Task task, string what)
    {
        try { await task; }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Plugin {PluginId} failed at {Step} while stopping: {Error}. It carries on stopping",
                PluginId, what, ex.Message);
        }
    }

    /// <summary>SIGTERM and Ctrl-C stop the plugin and then exit. Watched once.</summary>
    private void WatchStopSignals()
    {
        lock (_stopLock)
        {
            if (_signals.Count > 0) return;
            foreach (var signal in new[] { PosixSignal.SIGTERM, PosixSignal.SIGINT })
            {
                try
                {
                    _signals.Add(PosixSignalRegistration.Create(signal, ctx =>
                    {
                        // Ours to end, once the goodbye is out.
                        ctx.Cancel = true;
                        _ = Task.Run(async () =>
                        {
                            await Task.WhenAny(StopAsync(), Task.Delay(StopDeadline));
                            Environment.Exit(0);
                        });
                    }));
                }
                catch (PlatformNotSupportedException)
                {
                    // Not on this platform: the runtime's default stands.
                }
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        _closing = true;
        foreach (var registration in _signals)
            registration.Dispose();
        _heartbeatCts?.Cancel();
        await CancelDeviceBeatAsync();
        await _deviceBeatTimer.DisposeAsync();
        try
        {
            if (_mqtt.IsConnected)
                await _mqtt.DisconnectAsync();
            _mqtt.Dispose();
        }
        finally
        {
            ReleaseId();
        }
    }

    // ── Internal: Reconnecting ────────────────────────────────────────────

    private Task HandleDisconnectedAsync(MqttClientDisconnectedEventArgs e)
    {
        // A failed attempt inside the reconnect loop also lands here, with
        // ClientWasConnected false: the loop is already handling it.
        if (!e.ClientWasConnected || _closing || _mqttOptions is null)
            return Task.CompletedTask;
        if (_connection.Disconnected())
            _logger.LogWarning(
                "Plugin {PluginId} was disconnected within {Seconds}s of connecting; another client " +
                "may be using the client id {ClientId}, such as a second copy of this plugin",
                PluginId, ConnectionHealth.ReplacedWithin.TotalSeconds, PluginId);
        _logger.LogWarning(
            "Plugin {PluginId} lost its connection to homeCore's broker at {Host}:{Port} ({Reason}); reconnecting",
            PluginId, _options.EffectiveBrokerHost, _options.EffectiveBrokerPort, e.Reason);
        StartReconnecting();
        return Task.CompletedTask;
    }

    private void StartReconnecting()
    {
        if (Interlocked.Exchange(ref _reconnecting, 1) == 1) return;
        _ = Task.Run(ReconnectLoopAsync);
    }

    /// <summary>
    /// Try to connect again, waiting longer after each failure, until it works
    /// or the plugin stops; then do what every connect does.
    /// </summary>
    private async Task ReconnectLoopAsync()
    {
        if (OnDisconnected is { } hook)
        {
            try { await hook(); }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "Plugin {PluginId}'s own OnDisconnected hook threw after the connection dropped: {Error}. Reconnecting anyway",
                    PluginId, ex.Message);
            }
        }

        var delay = ReconnectDelay;
        var connected = false;
        while (!_closing)
        {
            await Task.Delay(delay);
            if (_closing) break;
            try
            {
                await _mqtt.ConnectAsync(_mqttOptions!);
                if (_closing)
                {
                    // StopAsync ran while this attempt was in flight: it has
                    // said goodbye and given the id back, and nobody wants
                    // this connection. Close it rather than come back to life.
                    await Quietly(_mqtt.DisconnectAsync(), "closing a connection made just as it stopped");
                    break;
                }
                _connection.Connected();
                connected = true;
                break;
            }
            catch (MqttConnectingFailedException ex) when (ConnectionHealth.IsLoginRefused(ex))
            {
                // The broker answered and said no. Keep trying, slowly: 2 s
                // doubling to a minute, until a login is accepted.
                delay = _connection.LoginRefused(ex.ResultCode.ToString());
                _logger.LogError(
                    "homeCore's broker at {Host}:{Port} refused the login of plugin {PluginId} ({Code}). Check the plugin's broker password in homeCore; trying again in {Delay}s, more slowly each time",
                    _options.EffectiveBrokerHost, _options.EffectiveBrokerPort, PluginId, ex.ResultCode, delay.TotalSeconds);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    "Plugin {PluginId} could not reconnect to homeCore's broker at {Host}:{Port} ({Error}); trying again in {Delay}s",
                    PluginId, _options.EffectiveBrokerHost, _options.EffectiveBrokerPort, ex.Message, delay.TotalSeconds);
                delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, ReconnectDelayMax.Ticks));
            }
        }
        Interlocked.Exchange(ref _reconnecting, 0);
        // Stopping began just after the connect: StopAsync saw the connection
        // and closes it; there is nothing to subscribe or announce.
        if (!connected || _closing) return;

        _logger.LogInformation(
            "Plugin {PluginId} reconnected to homeCore's broker at {Host}:{Port}; subscribing to its topics again and republishing its alerts",
            PluginId, _options.EffectiveBrokerHost, _options.EffectiveBrokerPort);
        // What the last connection failed with goes first. Not awaited: while
        // any of it is held, what follows joins the line behind it.
        FlushUnsent();
        try
        {
            await AfterConnectAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Plugin {PluginId} reconnected, but subscribing to its topics again or republishing failed: {Error}. Some commands or settings may not reach it until the next reconnect",
                PluginId, ex.Message);
        }
        // Also when a hook of the plugin's threw.
        await SendHeldLinesAsync();
        _ = BeatAgainSoonAsync();
        // Dropped again before the flag was cleared, when no disconnect
        // started a loop of its own.
        if (!_mqtt.IsConnected && !_closing)
            StartReconnecting();
    }

    // ── Internal: Message Routing ─────────────────────────────────────────

    private async Task HandleMessageAsync(MqttApplicationMessageReceivedEventArgs e)
    {
        var topic = e.ApplicationMessage.Topic;

        // A device's topics: homecore/devices/{instance}/{local}/…
        if (DeviceIds.ParseDeviceTopic(topic) is { } device)
        {
            var deviceId = device.DeviceId;
            switch (device.Kind)
            {
                case "cmd":
                    // Belt and braces alongside the per-device subscription: a
                    // broker that hands us a topic we did not ask for must not
                    // turn into this plugin acting on another plugin's device.
                    if (!_devices.Contains(deviceId)) return;
                    await TakeCommandAsync(deviceId, e.ApplicationMessage);
                    return;

                // A device owned by someone else, for cross-device consumers.
                case "state" when OnStateWithRetain is not null || OnState is not null:
                    if (StateOf(deviceId, e.ApplicationMessage, "OnState") is not { } state) return;
                    try
                    {
                        await TimedAsync("states", () => $"a message on {topic}", () =>
                            OnStateWithRetain is { } withRetain
                                ? withRetain(deviceId, state, e.ApplicationMessage.Retain)
                                : OnState?.Invoke(deviceId, state) ?? Task.CompletedTask);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex,
                            "Plugin {PluginId}'s OnState handler failed on a state update of device {DeviceId}: {Error}. That update is skipped; the plugin carries on",
                            PluginId, deviceId, ex.Message);
                    }
                    return;

                case "state/partial" when OnStatePartial is not null:
                    if (StateOf(deviceId, e.ApplicationMessage, "OnStatePartial") is not { } patch) return;
                    try
                    {
                        if (patch.ValueKind == JsonValueKind.Object && OnStatePartial is { } partial)
                            await TimedAsync(
                                "states", () => $"a message on {topic}", () => partial(deviceId, patch));
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex,
                            "Plugin {PluginId}'s OnStatePartial handler failed on a partial state update of device {DeviceId}: {Error}. That update is skipped; the plugin carries on",
                            PluginId, deviceId, ex.Message);
                    }
                    return;

                default:
                    return;
            }
        }
        if (topic.StartsWith("homecore/devices/", StringComparison.Ordinal))
        {
            // Nothing this plugin subscribes to has another shape; a broker
            // that hands one over anyway is worth knowing about.
            _logger.LogWarning(
                "Plugin {PluginId} is ignoring a message on {Topic}: it is under homecore/devices/ but is not a device topic "
                + "(homecore/devices/<instance>/<local id>/<kind>), such as the flat topics of homeCore before 0.3. "
                + "Whoever sends it should use the device's own topic", PluginId, topic);
            return;
        }

        var parts = topic.Split('/');

        // homecore/plugins/{id}/manage/cmd
        if (_mgmt is not null
            && parts.Length == 5
            && parts[0] == "homecore"
            && parts[1] == "plugins"
            && parts[3] == "manage"
            && parts[4] == "cmd")
        {
            JsonElement cmd;
            try
            {
                cmd = JsonDocument.Parse(e.ApplicationMessage.PayloadSegment).RootElement;
                if (cmd.ValueKind != JsonValueKind.Object) throw new JsonException("it is not an object");
            }
            catch (JsonException ex)
            {
                _logger.LogWarning(
                    "Plugin {PluginId} did not answer a management command on {Topic}: the payload is not a JSON object ({Error}). Whoever sent it gets no answer, so its request times out",
                    PluginId, topic, ex.Message);
                return;
            }
            var action = cmd.TryGetProperty("action", out var a) && a.ValueKind == JsonValueKind.String
                ? a.GetString()! : "";
            if (AnsweredAtOnce.Contains(action))
            {
                await AnswerAsync(cmd, topic);
                return;
            }
            // The plugin's own work, on a task of its own: an action that
            // takes a minute (a firmware install) kept every later command
            // waiting, and the `cancel` for it. The message's bytes are not
            // ours once this returns.
            var own = cmd.Clone();
            _ = Task.Run(() => AnswerAsync(own, topic));
        }
    }

    /// <summary>
    /// The management commands the SDK answers itself, in the order they
    /// arrive: a later grant of REST API access must not be handled before an
    /// earlier one.
    /// </summary>
    private static readonly HashSet<string> AnsweredAtOnce = new(StringComparer.Ordinal)
    {
        "ping", "ui_file", "get_config", "api_access", "set_log_level", "cancel", "respond",
    };

    /// <summary>Handle a management command and send its answer. Never throws.</summary>
    private async Task AnswerAsync(JsonElement cmd, string topic)
    {
        try
        {
            var response = await HandleManagementCommandAsync(cmd);
            var responseTopic = $"homecore/plugins/{PluginId}/manage/response";
            await PublishRawAsync(
                responseTopic,
                ManagementResponseThatFits(responseTopic, response),
                retain: false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex,
                "Plugin {PluginId} could not handle a management command on {Topic} or send its answer: {Error}. homeCore's request gets no answer and times out",
                PluginId, topic, ex.Message);
        }
    }

    /// <summary>
    /// A command for one of this plugin's devices: hand it to
    /// <see cref="OnCommand"/>, or say why not. The same rules and words as
    /// the Rust SDK's.
    /// </summary>
    private async Task TakeCommandAsync(string deviceId, MqttApplicationMessage message)
    {
        // A command is for now: homeCore never keeps one. But a rule's MQTT
        // step, or any other client, can publish one retained, and it was then
        // run again at every reconnect and every start of the plugin. The
        // broker marks only that replay as retained, never a command as it is
        // sent, so nothing live is dropped.
        if (message.Retain)
        {
            _logger.LogWarning(
                "Not running the command on {Topic}: it is a retained message, kept by the broker and sent again because this plugin subscribed, not a command sent now. Whoever published it retained should clear the topic (an empty retained message) and send commands unretained",
                message.Topic);
            return;
        }
        JsonElement command;
        try
        {
            command = JsonDocument.Parse(message.PayloadSegment).RootElement;
        }
        catch (JsonException ex)
        {
            _logger.LogWarning(
                "Ignoring a command on {Topic}: the payload is not JSON ({Error}). The device was not told anything; whoever sent it must send a JSON object",
                message.Topic, ex.Message);
            return;
        }
        if (_closing)
        {
            // What OnStop left safe stays so, and whoever sent the command
            // hears that it was not taken.
            _logger.LogWarning(
                "Plugin {PluginId} did not take a command for device {DeviceId}: it is stopping. homeCore is told the command failed; send it again once the plugin is running",
                PluginId, deviceId);
            await RefuseCommandAsync(
                deviceId, command, "stopping", "The plugin is stopping and did not take this command");
            return;
        }
        await DispatchCommandAsync(deviceId, command);
    }

    /// <summary>A handler that holds up the message loop for longer than this is said.</summary>
    internal TimeSpan SlowHandler { get; set; } = TimeSpan.FromSeconds(1);

    // The kinds of handler whose holding up the message loop has been said.
    private readonly HashSet<string> _slowSaid = new(StringComparer.Ordinal);

    /// <summary>
    /// Call one of the plugin's own handlers, which the message loop waits
    /// for. One that takes too long is said, once for each
    /// <paramref name="kind"/>; <paramref name="what"/> names the message, and
    /// is asked only then.
    /// </summary>
    private async Task TimedAsync(string kind, Func<string> what, Func<Task> handler)
    {
        var started = Stopwatch.GetTimestamp();
        try
        {
            await handler();
        }
        finally
        {
            var took = Stopwatch.GetElapsedTime(started);
            bool say;
            lock (_slowSaid) say = took > SlowHandler && _slowSaid.Add(kind);
            if (say)
                _logger.LogWarning(
                    "Plugin {PluginId}'s handler for {Kind} took {Seconds:0.0} s over {What}. The plugin hears one message at a time, so every later command waited meanwhile. The plugin should hand such work to a task of its own. Said once for each handler until the plugin restarts",
                    PluginId, kind, took.TotalSeconds, what());
        }
    }

    /// <summary>
    /// A command as the log names it: its device, and its action or the
    /// attributes it sets. Not their values, which can be a lock's code.
    /// </summary>
    private static string CommandName(string deviceId, JsonElement command)
    {
        var fields = CommandFields(command);
        var asks = fields.TryGetValue("action", out var action) && action.ValueKind == JsonValueKind.String
            ? $"action {action.GetString()}"
            : string.Join(", ", fields.Keys);
        return $"a command to device {deviceId} ({asks})";
    }

    /// <summary>
    /// Answer a command the plugin did not carry out. A failure to answer is
    /// logged: the message loop must go on.
    /// </summary>
    private async Task RefuseCommandAsync(
        string deviceId, JsonElement command, string code, string message)
    {
        try
        {
            await PublishCommandResultAsync(deviceId, false, code, message, CommandId(command));
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Plugin {PluginId} could not tell homeCore that a command to device {DeviceId} failed ({Code}): {Error}. homeCore finds out when its wait for an answer runs out",
                PluginId, deviceId, code, ex.Message);
        }
    }

    /// <summary>
    /// The state in a message on another device's state topic; null when there
    /// is none to hand on.
    /// </summary>
    private JsonElement? StateOf(string deviceId, MqttApplicationMessage message, string hook)
    {
        if (message.PayloadSegment.Count == 0)
        {
            _logger.LogDebug("State cleared on {Topic}: the device is gone", message.Topic);
            return null;
        }
        try
        {
            return JsonDocument.Parse(message.PayloadSegment).RootElement;
        }
        catch (JsonException ex)
        {
            _logger.LogWarning(
                "Plugin {PluginId} ignored a state message for device {DeviceId} on {Topic}: the payload is not JSON ({Error}). The plugin's {Hook} is not told of it",
                PluginId, deviceId, message.Topic, ex.Message, hook);
            return null;
        }
    }

    /// <summary>
    /// Hand a command to <see cref="OnCommand"/>. A handler that throws is
    /// logged, and the command counted as dropped and answered as failed, so
    /// the rule or person that sent it hears now.
    /// </summary>
    internal async Task DispatchCommandAsync(string deviceId, JsonElement payload)
    {
        if (OnCommand is not { } handlers) return;
        try
        {
            // One at a time: invoked together, only the last one's task is
            // returned, and what the others throw later goes unheard.
            await TimedAsync("commands", () => CommandName(deviceId, payload), async () =>
            {
                foreach (var handler in handlers.GetInvocationList().Cast<CommandHandler>())
                    await handler(deviceId, payload);
            });
        }
        catch (Exception ex)
        {
            var total = DroppedCommand();
            _logger.LogWarning(ex,
                "Plugin {PluginId}'s OnCommand handler failed on a command for device {DeviceId}: {Error}. The command was dropped ({Total} dropped so far) and homeCore is told it failed; the plugin carries on with the next one",
                PluginId, deviceId, ex.Message, total);
            await RefuseCommandAsync(
                deviceId, payload, "internal", "The plugin failed while handling this command");
        }
    }

    // ── Internal: Management ──────────────────────────────────────────────

    /// <summary>
    /// Answer a management command, whatever the plugin's handler does.
    /// </summary>
    /// <remarks>
    /// A handler that throws where nothing nearer catches it
    /// (<see cref="OnManagementCommand"/>, <see cref="OnSetConfig"/>) is
    /// logged and answered with an error naming the action and carrying the
    /// exception's message, as the Rust SDK does for a panic, rather than
    /// leaving core to wait out its timeout with no reply. Paths that already
    /// turn an exception into a reply (actions, <c>api_access</c>) keep theirs.
    /// </remarks>
    private async Task<JsonObject> HandleManagementCommandAsync(JsonElement cmd)
    {
        try
        {
            return await DispatchManagementCommandAsync(cmd);
        }
        catch (Exception ex)
        {
            var action = Text(cmd, "action");
            var requestId = Text(cmd, "request_id");
            _logger.LogError(ex,
                "Plugin {PluginId}'s handler for the management action {Action} (request {RequestId}) threw: {Error}. homeCore is answered with the error",
                PluginId, action, requestId, ex.Message);
            // Throwing is how a .NET handler says what went wrong, so the
            // message goes with the reply, kept short.
            var message = ex.Message.Length > MaxFailureMessage
                ? ex.Message[..MaxFailureMessage] + "…"
                : ex.Message;
            return ErrorResponse(
                requestId, $"the plugin failed while handling {action}: {message}");
        }

        static string Text(JsonElement o, string key) =>
            o.ValueKind == JsonValueKind.Object
            && o.TryGetProperty(key, out var v) && v.ValueKind == JsonValueKind.String
                ? v.GetString() ?? "" : "";
    }

    /// <summary>
    /// The answer to a management command as the text to publish on
    /// <paramref name="topic"/>. One too large for homeCore's broker (a
    /// handler returning a whole file) is replaced by an error saying so, so
    /// whoever asked hears why instead of waiting out a timeout.
    /// </summary>
    internal string ManagementResponseThatFits(string topic, JsonObject response)
    {
        var json = response.ToJsonString();
        var length = Encoding.UTF8.GetByteCount(json);
        if (Fits(topic, length)) return json;
        _logger.LogError(
            "Not sending plugin {PluginId}'s answer to a management command on {Topic}: at {Size} bytes it is more than homeCore's broker accepts ({Limit}), and would cost the connection. Whoever asked gets an error instead; the plugin must answer with less",
            PluginId, topic, WireSize(topic, length), MaxPublishBytes);
        var requestId = response["request_id"] is JsonValue id && id.TryGetValue<string>(out var text)
            ? text : "";
        return ErrorResponse(
            requestId,
            $"the plugin's answer is {length} bytes, more than homeCore's broker accepts ({MaxPublishBytes}); it was not sent")
            .ToJsonString();
    }

    /// <summary>How much of an exception's message a failure reply carries.</summary>
    internal const int MaxFailureMessage = 500;

    private async Task<JsonObject> DispatchManagementCommandAsync(JsonElement cmd)
    {
        var action = cmd.TryGetProperty("action", out var a) ? a.GetString() ?? "" : "";
        var requestId = cmd.TryGetProperty("request_id", out var r) ? r.GetString() ?? "" : "";

        switch (action)
        {
            case "ping":
                return new JsonObject
                {
                    ["request_id"] = requestId,
                    ["status"] = "ok",
                };

            case "ui_file":
                return HandleUiFile(cmd, requestId);

            case "get_config":
                if (_mgmt?.ConfigPath is { } path)
                {
                    try
                    {
                        var content = await File.ReadAllTextAsync(path);
                        return new JsonObject
                        {
                            ["request_id"] = requestId,
                            ["status"] = "ok",
                            ["data"] = content,
                        };
                    }
                    catch (Exception ex)
                    {
                        return ErrorResponse(requestId, $"failed to read config: {ex.Message}");
                    }
                }
                return ErrorResponse(requestId, "no config path configured");

            case "set_config":
                return await HandleSetConfigAsync(cmd, requestId);

            case "api_access":
                return await HandleApiAccessAsync(cmd, requestId);

            case "set_log_level":
            {
                var level = cmd.TryGetProperty("level", out var lv) ? lv.GetString() ?? "info" : "info";
                // Applies to forwarding immediately. It cannot reach into the
                // host's own ILoggerFactory, so a plugin that also logs to
                // stdout keeps whatever level it was configured with there.
                if (LogForwarding.Named(level) is not { } named)
                    return ErrorResponse(requestId, $"unknown level: {level}");
                _logForwardMinLevel = named;
                _logger.LogInformation(
                    "Plugin {PluginId} now forwards log lines to homeCore from level {Level}, as homeCore asked; its own log outputs keep their level",
                    PluginId, level);
                return new JsonObject
                {
                    ["request_id"] = requestId,
                    ["status"] = "ok",
                    ["note"] = "forwarding level changed; the plugin's own sinks are unaffected",
                };
            }

            case "cancel":
            {
                var target = cmd.TryGetProperty("target_request_id", out var t)
                    ? t.GetString() ?? "" : "";
                StreamContext? ctx;
                lock (_streamsLock) _activeStreams.TryGetValue(target, out ctx);
                if (ctx is null)
                    return ErrorResponse(requestId, "no active stream for target_request_id");
                ctx.Cancel();
                return Ok(requestId);
            }

            case "respond":
            {
                var target = cmd.TryGetProperty("target_request_id", out var t)
                    ? t.GetString() ?? "" : "";
                StreamContext? ctx;
                lock (_streamsLock) _activeStreams.TryGetValue(target, out ctx);
                if (ctx is null)
                    return ErrorResponse(
                        requestId, "no active awaiting_user stream for target_request_id");
                var response = cmd.TryGetProperty("response", out var rv)
                    ? JsonNode.Parse(rv.GetRawText()) as JsonObject ?? new JsonObject()
                    : new JsonObject();
                ctx.DeliverResponse(response);
                return Ok(requestId);
            }

            default:
                // A legacy escape hatch, kept so existing plugins keep working.
                if (OnManagementCommand is not null)
                {
                    var result = await OnManagementCommand.Invoke(action, cmd);
                    if (result is not null) return result;
                }
                return await DispatchActionAsync(action, requestId, cmd);
        }
    }

    /// <summary>
    /// Write a <c>set_config</c> payload.
    /// </summary>
    /// <remarks>
    /// Core sends a string when the operator edited raw TOML, and an object when
    /// the plugin declared a config schema and the UI rendered a form. It also
    /// forwards the request body verbatim when that body has no top-level
    /// <c>config</c> key, so the raw editor arrives as
    /// <c>{"raw": "&lt;text&gt;"}</c>. Strings are written as-is; anything else
    /// is <see cref="OnSetConfig"/>'s to handle, because turning an object into
    /// TOML is not something this SDK can do — writing its JSON into a .toml
    /// file, which is what it used to do, is not the same thing.
    /// </remarks>
    private async Task<JsonObject> HandleSetConfigAsync(JsonElement cmd, string requestId)
    {
        if (_mgmt?.ConfigPath is not { } path)
            return ErrorResponse(requestId, "no config path configured");

        if (!cmd.TryGetProperty("config", out var cfg))
            return ErrorResponse(requestId, "missing 'config' field");

        // Unwrap the raw-editor shape core forwards.
        if (cfg.ValueKind == JsonValueKind.Object
            && cfg.TryGetProperty("raw", out var raw)
            && raw.ValueKind == JsonValueKind.String)
        {
            cfg = raw;
        }

        if (cfg.ValueKind != JsonValueKind.String)
        {
            if (OnSetConfig is not null && await OnSetConfig.Invoke(cfg))
                return Ok(requestId);
            return ErrorResponse(
                requestId,
                "structured config received; set OnSetConfig to accept it, "
                + "or edit the raw form instead");
        }

        // With the lock homeCore takes for its own edits of this file, and
        // moved into place whole: written straight over the file, this could
        // land between homeCore's read and its write and be undone, and a
        // reader could see half of it.
        try
        {
            using (await ConfigFile.LockAsync(path, _logger))
                ConfigFile.Write(path, cfg.GetString()!, _logger);
            return Ok(requestId);
        }
        catch (Exception ex)
        {
            return ErrorResponse(requestId, $"failed to write config: {ex.Message}");
        }
    }

    /// <summary>
    /// Keep the REST access core sent and tell the plugin.
    /// </summary>
    /// <remarks>
    /// Core sends the fields at the top level of the management payload; a
    /// nested <c>params</c> object is accepted too. The key is never logged.
    /// </remarks>
    private async Task<JsonObject> HandleApiAccessAsync(JsonElement cmd, string requestId)
    {
        var body = cmd.TryGetProperty("params", out var p) && p.ValueKind == JsonValueKind.Object
            ? p : cmd;
        static string? Text(JsonElement o, string key) =>
            o.TryGetProperty(key, out var v) && v.ValueKind == JsonValueKind.String
                ? v.GetString() : null;
        var url = Text(body, "url");
        var key = Text(body, "key");
        if (string.IsNullOrEmpty(url) || string.IsNullOrEmpty(key))
            return ErrorResponse(requestId, "api_access needs a url and a key");
        var scopes = body.TryGetProperty("scopes", out var s)
            ? Caller.Strings(s) : Array.Empty<string>();

        var access = new ApiAccess(url.TrimEnd('/'), key, scopes);
        Volatile.Write(ref _apiAccess, access);
        _logger.LogInformation(
            "homeCore gave plugin {PluginId} access to its REST API at {Url}, with scopes: {Scopes}",
            PluginId, access.Url, scopes.Count == 0 ? "none" : string.Join(", ", scopes));

        if (OnApiAccess is { } hook)
        {
            try
            {
                await hook(access.Url, key, scopes);
            }
            catch (Exception ex)
            {
                // A plugin bug must not take down the message loop.
                _logger.LogError(ex,
                    "Plugin {PluginId}'s own OnApiAccess hook threw: {Error}. The SDK still keeps the access and answers homeCore",
                    PluginId, ex.Message);
            }
        }
        _apiAccessReady.TrySetResult(access);
        return Ok(requestId);
    }

    /// <summary>
    /// Route a management command that is not a built-in to
    /// <see cref="OnActionWithCaller"/> or <see cref="OnAction"/>.
    /// </summary>
    private async Task<JsonObject> DispatchActionAsync(
        string action, string requestId, JsonElement cmd)
    {
        var declared = _mgmt?.Capabilities?.Actions.FirstOrDefault(a => a.Id == action);

        // Params are everything that is not protocol envelope. `caller` is who
        // core verified made the request; it is never a param.
        var paramsObj = new JsonObject();
        foreach (var prop in cmd.EnumerateObject())
        {
            if (prop.Name is "action" or "request_id" or "target_request_id" or "caller") continue;
            paramsObj[prop.Name] = JsonNode.Parse(prop.Value.GetRawText());
        }
        var paramsElement = JsonDocument.Parse(paramsObj.ToJsonString()).RootElement;
        var caller = Caller.FromCommand(cmd);

        if (declared is { Stream: true })
            return StartStream(declared, requestId, paramsElement, caller);

        if (OnActionWithCaller is null && OnAction is null)
            return ErrorResponse(requestId, $"unknown action: {action}");

        try
        {
            var result = await InvokeActionAsync(action, paramsElement, null, caller);
            if (result is null)
                return ErrorResponse(requestId, $"unknown action: {action}");
            result["request_id"] = requestId;
            result["status"] ??= "ok";
            return result;
        }
        catch (Exception ex)
        {
            // A plugin bug must not take down the message loop.
            _logger.LogWarning(ex,
                "Plugin {PluginId}'s action {Action} (request {RequestId}) threw: {Error}. homeCore is answered with the error",
                PluginId, action, requestId, ex.Message);
            return ErrorResponse(requestId, $"action failed: {ex.Message}");
        }
    }

    /// <summary>
    /// Call whichever action handler the plugin set, preferring the one that
    /// hears the caller.
    /// </summary>
    private Task<JsonObject?> InvokeActionAsync(
        string action, JsonElement @params, StreamContext? ctx, Caller? caller)
    {
        if (OnActionWithCaller is { } withCaller)
            return withCaller(action, @params, ctx, caller);
        if (OnAction is { } plain)
            return plain(action, @params, ctx);
        return Task.FromResult<JsonObject?>(null);
    }

    /// <summary>Run a streaming action and answer <c>accepted</c> straight away.</summary>
    private JsonObject StartStream(
        PluginAction declared, string requestId, JsonElement @params, Caller? caller = null)
    {
        if (string.IsNullOrEmpty(requestId))
            return ErrorResponse("", "streaming action requires request_id");

        var ctx = new StreamContext(this, requestId, declared.Id, caller);
        // One look and one entry: two requests at once must not both find it
        // free.
        lock (_streamsLock)
        {
            var busy = declared.Concurrency == Concurrency.Single
                ? _activeStreams.FirstOrDefault(kv => kv.Value.ActionId == declared.Id).Key
                : null;
            if (busy is not null)
                return new JsonObject
                {
                    ["request_id"] = requestId,
                    ["status"] = "busy",
                    ["active_request_id"] = busy,
                };
            _activeStreams[requestId] = ctx;
        }

        // Runs on its own task, so a slow action never stalls the message loop.
        // Whatever happens, exactly one terminal stage must land and the
        // retained topic must be cleared.
        _ = Task.Run(async () =>
        {
            Exception? failure = null;
            try
            {
                await InvokeActionAsync(declared.Id, @params, ctx, caller);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex,
                    "Plugin {PluginId}'s streaming action {Action} (request {RequestId}) threw: {Error}. Its stream is ended with the error",
                    PluginId, declared.Id, requestId, ex.Message);
                failure = ex;
            }
            finally
            {
                try
                {
                    await ctx.FinalizeAsync(failure);
                }
                catch (Exception ex)
                {
                    // Disconnected, most likely. Nothing awaits this task, so
                    // the exception would go unobserved, and the stream must
                    // not be left behind as active.
                    _logger.LogWarning(ex,
                        "Plugin {PluginId} could not send the final event of the stream for action {Action} (request {RequestId}), most likely because it is disconnected: {Error}. Whoever is watching may see no end to it",
                        PluginId, declared.Id, requestId, ex.Message);
                }
                finally
                {
                    lock (_streamsLock) _activeStreams.Remove(requestId);
                }
            }
        });

        return new JsonObject
        {
            ["request_id"] = requestId,
            ["status"] = "accepted",
            ["stream_topic"] = ctx.Topic,
        };
    }

    private static JsonObject Ok(string requestId) =>
        new() { ["request_id"] = requestId, ["status"] = "ok" };

    private async Task HeartbeatLoopAsync(ManagementOptions options, CancellationToken ct)
    {
        Interlocked.Increment(ref _heartbeatLoops);
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(options.HeartbeatIntervalSecs));
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                try
                {
                    await PublishHeartbeatAsync();
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // Disconnected, most likely. Keep beating: the reconnect
                    // will bring the broker back.
                    _logger.LogDebug("Heartbeat not sent: {Error}", ex.Message);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Replaced, or shutting down.
        }
        finally
        {
            Interlocked.Decrement(ref _heartbeatLoops);
        }
    }

    /// <summary>
    /// A device joined or left the set: owe homeCore a heartbeat soon. The
    /// device count rides on the heartbeat, so without this homeCore works
    /// from the old count until the next regular beat. One beat per burst:
    /// 2 s after the last change, 5 s after the first at the latest.
    /// </summary>
    private void OnDevicesChanged()
    {
        // Not before management is on (EnableManagementAsync beats at once,
        // with the count as it is then), and not once the plugin is stopping.
        if (_mgmt is null || _closing) return;
        lock (_deviceBeatLock)
        {
            var now = Environment.TickCount64;
            _deviceBeatFirst ??= now;
            var due = Math.Min(
                now + (long)DeviceChangeQuiet.TotalMilliseconds,
                _deviceBeatFirst.Value + (long)DeviceChangeMaxWait.TotalMilliseconds);
            try
            {
                _deviceBeatTimer.Change(Math.Max(due - now, 0), Timeout.Infinite);
            }
            catch (ObjectDisposedException)
            {
                // The client was disposed: there is nobody to tell.
                _deviceBeatFirst = null;
            }
        }
    }

    /// <summary>The timer fired: the burst is over.</summary>
    private void DeviceBeatDue()
    {
        lock (_deviceBeatLock)
        {
            if (_deviceBeatFirst is null) return; // cancelled meanwhile
            _deviceBeatFirst = null;
        }
        _ = SendDeviceBeatAsync();
    }

    /// <summary>
    /// Send the heartbeat that follows a change to the set of devices, or
    /// leave it for the next connection when there is none.
    /// </summary>
    private async Task SendDeviceBeatAsync()
    {
        try
        {
            if (_closing || _mgmt is null) return;
            if (PublishSink is null && !_mqtt.IsConnected)
            {
                _deviceBeatOwed = true;
                _logger.LogDebug(
                    "Plugin {PluginId}'s device set changed while it had no connection to homeCore's broker; a heartbeat with the new count is sent on the next connection",
                    PluginId);
                return;
            }
            _deviceBeatOwed = false;
            await PublishHeartbeatAsync();
        }
        catch (Exception ex)
        {
            // Nothing awaits this task. The connection dropped, most likely.
            _deviceBeatOwed = true;
            _logger.LogWarning(
                "Plugin {PluginId} could not send the heartbeat that follows a change to its devices: {Error}. homeCore keeps the old device count until the next regular heartbeat or the next connection, whichever comes first",
                PluginId, ex.Message);
        }
    }

    /// <summary>Say the plugin is back; see <see cref="ReconnectedBeat"/>.</summary>
    private async Task BeatAgainSoonAsync()
    {
        try
        {
            await Task.Delay(ReconnectedBeat);
            // Gone again: the next connection sends its own.
            if (_mqtt.IsConnected) await PublishHeartbeatAsync();
        }
        catch (Exception ex)
        {
            // Nothing awaits this task.
            _logger.LogDebug(
                "Plugin {PluginId} could not send the heartbeat that says it is back: {Error}. The next connection or the next regular heartbeat says so",
                PluginId, ex.Message);
        }
    }

    /// <summary>
    /// Drop the owed heartbeat, and wait out one being sent right now. Called
    /// with <c>_closing</c> set, so none starts after it.
    /// </summary>
    private async Task CancelDeviceBeatAsync()
    {
        lock (_deviceBeatLock)
        {
            _deviceBeatFirst = null;
            try { _deviceBeatTimer.Change(Timeout.Infinite, Timeout.Infinite); }
            catch (ObjectDisposedException) { /* already disposed: nothing is armed */ }
        }
        _deviceBeatOwed = false;
        // Briefly: a send that hangs on a dead connection must not hold up
        // the goodbye, which has 1.8 s in all.
        if (await _beatGate.WaitAsync(TimeSpan.FromMilliseconds(100)))
            _beatGate.Release();
        else
            _logger.LogDebug(
                "Plugin {PluginId} is stopping while a heartbeat is still being sent; not waiting for it",
                PluginId);
    }

    /// <summary>How long the stop waits for its last heartbeat to go.</summary>
    private static readonly TimeSpan StoppingBeatLimit = TimeSpan.FromMilliseconds(300);

    /// <summary>
    /// The last heartbeat, saying this copy is stopping, sent before it marks
    /// its devices and itself offline. homeCore forgets the copy at once
    /// and, with another copy of the plugin still running, leaves the plugin
    /// and its devices as they are.
    /// Never throws, and waits no longer than <see cref="StoppingBeatLimit"/>:
    /// the stop goes on without it.
    /// </summary>
    private async Task PublishStoppingHeartbeatAsync()
    {
        // No heartbeats from this plugin, so none to end them.
        if (_mgmt is null) return;
        if (PublishSink is null && !_mqtt.IsConnected)
        {
            _logger.LogInformation(
                "Plugin {PluginId} did not send its last heartbeat, the one that says it is stopping: it has no connection to homeCore's broker. It stops anyway",
                PluginId);
            return;
        }
        try
        {
            var beat = PublishHeartbeatAsync(stopping: true);
            if (await Task.WhenAny(beat, Task.Delay(StoppingBeatLimit)) != beat)
            {
                _logger.LogWarning(
                    "Plugin {PluginId} did not get its last heartbeat, the one that says it is stopping, out within {Limit} ms: the broker is not taking it. It stops without waiting for it; homeCore may take the offline that follows as the whole plugin stopping",
                    PluginId, StoppingBeatLimit.TotalMilliseconds);
                // Nothing awaits it from here on: its failure is said, once.
                _ = beat.ContinueWith(
                    t => _logger.LogDebug("The stopping heartbeat failed later: {Error}", t.Exception?.GetBaseException().Message),
                    TaskContinuationOptions.OnlyOnFaulted);
                return;
            }
            await beat;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Plugin {PluginId} could not send its last heartbeat, the one that says it is stopping: {Error}. It stops anyway; homeCore takes the offline that follows as the whole plugin stopping",
                PluginId, ex.Message);
        }
    }

    /// <summary>
    /// Publish one heartbeat now. Once the plugin is stopping, only the one
    /// that says so (<paramref name="stopping"/>) goes out.
    /// </summary>
    internal async Task PublishHeartbeatAsync(bool stopping = false)
    {
        if (_mgmt is null) return;
        await _beatGate.WaitAsync();
        try
        {
            // One after the plugin's goodbye would say it is running again.
            if (_closing && !stopping) return;
            await MakeHeartbeatAsync(stopping);
        }
        finally
        {
            _beatGate.Release();
        }
    }

    private async Task MakeHeartbeatAsync(bool stopping)
    {
        if (_mgmt is null) return;
        // Let a quiet spell clear connection_replaced before it is reported.
        _connection.Tick();
        var deviceCount = _devices.Count;

        var payload = new JsonObject
        {
            ["timestamp"] = DateTime.UtcNow.ToString("o"),
            ["version"] = _mgmt.Version,
            ["sdk_version"] = SdkVersion,
            ["protocol_version"] = ProtocolVersion,
            ["uptime_secs"] = (long)(DateTime.UtcNow - _startedAt).TotalSeconds,
            ["device_count"] = deviceCount,
            // Full current set every beat. Core replaces rather than merges, so
            // a cleared condition disappears on its own and nothing expires.
            ["notices"] = Notices.ToWire(),
            // Who this is, so two copies of one plugin can be told apart.
            ["instance_id"] = ConnectionHealth.InstanceId,
            ["pid"] = Environment.ProcessId,
            ["connects"] = _connection.Connects,
            ["replaced"] = _connection.Replaced,
            ["dropped_commands"] = DroppedCommands,
        };
        // Left out when there is nothing to say, as the Rust SDK does.
        var diagnostics = Diagnostics;
        if (diagnostics.Count > 0)
            payload["diagnostics"] = diagnostics;
        // Only in the last heartbeat of a plugin that is stopping.
        if (stopping)
            payload["stopping"] = true;
        var topic = $"homecore/plugins/{PluginId}/heartbeat";
        var json = payload.ToJsonString();
        if (!HeartbeatFits(topic, Encoding.UTF8.GetByteCount(json)))
        {
            payload["notices"] = new JsonArray();
            json = payload.ToJsonString();
        }
        // Not held when there is no connection: a heartbeat says the plugin
        // is alive now, and an old one sent later says nothing.
        await PublishRawAsync(topic, json, retain: false, hold: false);
    }

    // Whether the last heartbeat was too large, so it is said once.
    private bool _heartbeatTooLarge;

    /// <summary>
    /// Whether a heartbeat of <paramref name="length"/> bytes fits in a
    /// message. A heartbeat carries every notice the plugin has raised, so
    /// enough long ones made it too large for the broker, which hangs up on
    /// such a message, at every beat. Said once when it stops fitting and once
    /// when it fits again, not at every beat.
    /// </summary>
    private bool HeartbeatFits(string topic, int length)
    {
        var size = WireSize(topic, length);
        var fits = size <= MaxPublishBytes;
        if (!fits && !_heartbeatTooLarge)
            _logger.LogError(
                "Not sending a heartbeat of {Size} bytes on {Topic}: homeCore's broker accepts at most {Limit}, and a larger one would cost the connection. The plugin's notices are what make it this large; heartbeats go out without them, so homeCore shows none of this plugin's notices, until they fit again",
                size, topic, MaxPublishBytes);
        else if (fits && _heartbeatTooLarge)
            _logger.LogInformation(
                "Heartbeats on {Topic} fit in a message again ({Size} bytes) and carry the plugin's notices as before",
                topic, size);
        _heartbeatTooLarge = !fits;
        return fits;
    }

    /// <summary>
    /// Publish the action manifest, retained.
    /// </summary>
    /// <remarks>
    /// Retained because homeCore may start, or restart, after this plugin —
    /// otherwise a late-joining core never learns the plugin has actions.
    /// </remarks>
    private async Task PublishCapabilitiesAsync()
    {
        if (BuildManifest() is not { } manifest) return;
        try
        {
            await PublishRawInternalAsync(
                $"homecore/plugins/{PluginId}/capabilities",
                manifest.ToJsonString(),
                retain: true);
        }
        catch (PublishTooLargeException)
        {
            // Said, naming the topic and the sizes. Sending it would cost
            // the connection, on every reconnect; the plugin carries on
            // without its actions and screens in homeCore until it fits.
        }
    }

    /// <summary>
    /// The capability manifest, or <c>null</c> when there is nothing to
    /// declare. A plugin with screens but no actions still needs one: the
    /// <c>ui</c> rides on it.
    /// </summary>
    internal JsonObject? BuildManifest()
    {
        if (_mgmt is null) return null;
        var caps = _mgmt.Capabilities;
        if (caps is null && _ui is null) return null;
        caps ??= new Capabilities();
        caps.PluginId = PluginId;
        var manifest = caps.ToJson();
        if (_ui is not null) manifest["ui"] = _ui.ToJson();
        return manifest;
    }

    /// <summary>A piece of one of the UI's files, for homeCore to pass on.</summary>
    private JsonObject HandleUiFile(JsonElement cmd, string requestId)
    {
        if (_uiDir is null)
            return ErrorResponse(requestId, "no such file: this plugin serves no UI");
        // As serde_json's as_u64 reads them for the Rust SDK.
        static ulong? U64(JsonElement c, string key) =>
            c.TryGetProperty(key, out var v) && v.ValueKind == JsonValueKind.Number
                && v.TryGetUInt64(out var n) ? n : null;
        var file = cmd.TryGetProperty("file", out var f) && f.ValueKind == JsonValueKind.String
            ? f.GetString()! : "";
        var offset = U64(cmd, "offset") ?? 0;
        var max = (int)Math.Clamp(U64(cmd, "max") ?? 128 * 1024, 1UL, 160 * 1024);
        try
        {
            var (data, done) = Ui.Piece(_uiDir, file, offset, max);
            return new JsonObject
            {
                ["request_id"] = requestId,
                ["status"] = "ok",
                ["data"] = Convert.ToBase64String(data),
                ["done"] = done,
            };
        }
        catch (UiException ex)
        {
            return ErrorResponse(requestId, ex.Message);
        }
    }

    // ── Log forwarding ────────────────────────────────────────────────────

    /// <summary>
    /// Publish one log line to homeCore's live log stream.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Usually you do not call this: register
    /// <see cref="MqttLoggerProvider"/> on your logging builder
    /// (<c>builder.AddHomeCore(client)</c>) and everything the plugin logs is
    /// forwarded. This is the direct route for code that has no
    /// <see cref="ILogger"/> to hand.
    /// </para>
    /// <para>
    /// QoS 0 and not retained: logs are a stream, and a reconnecting plugin
    /// should not replay its last line as though it were new. Publishing is
    /// best-effort — a logging call must never throw or block, so a broker
    /// error is swallowed rather than surfaced.
    /// </para>
    /// <para>
    /// Field names that look secret are redacted; the message string is
    /// published as-is. Pass secrets as fields, not interpolated into the text.
    /// </para>
    /// </remarks>
    public async Task ForwardLogAsync(
        string level,
        string message,
        string? target = null,
        JsonObject? fields = null)
    {
        if (!_logForwardEnabled) return;
        if (LogForwarding.ParseLevel(level) < _logForwardMinLevel) return;

        var line = new JsonObject
        {
            ["timestamp"] = DateTime.UtcNow.ToString("o"),
            ["level"] = level,
            ["target"] = target ?? PluginId,
            ["message"] = message,
        };
        // `fields` is skipped when null on the core side, so omit rather than
        // send an empty object.
        if (fields is not null) line["fields"] = fields;

        byte[] bytes;
        try { bytes = LogLineThatFits($"homecore/plugins/{PluginId}/logs", line); }
        catch { return; } // Never let logging take down the caller.
        await SendLogLineAsync(bytes);
    }

    /// <summary>Log lines made while there is no connection.</summary>
    private readonly HeldLines _heldLines = new();

    /// <summary>Send what was logged while there was no connection.</summary>
    private async Task SendHeldLinesAsync()
    {
        foreach (var line in _heldLines.Take(Environment.TickCount64)) await SendLogLineAsync(line);
    }

    private async Task SendLogLineAsync(byte[] line)
    {
        if (!_mqtt.IsConnected)
        {
            _heldLines.Add(line, Environment.TickCount64);
            return;
        }
        try
        {
            var msg = new MqttApplicationMessageBuilder()
                .WithTopic($"homecore/plugins/{PluginId}/logs")
                .WithPayload(line)
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce)
                .WithRetainFlag(false)
                .Build();
            await _mqtt.PublishAsync(msg);
        }
        catch
        {
            // Never let logging take down the caller.
        }
    }

    /// <summary>How much of a line's message is kept when the whole line is too large.</summary>
    internal const int CutLogMessageChars = 4000;

    /// <summary>
    /// The line as the bytes to publish on <paramref name="topic"/>. A line
    /// too large for homeCore's broker (a plugin logging a whole response
    /// body) is cut instead of sent as it is, which would cost the
    /// connection: the start of its message, without its fields, and a note
    /// of how large it was. Nothing is logged about it from here, because
    /// this runs inside the logger; the note in the line is the record.
    /// </summary>
    internal static byte[] LogLineThatFits(string topic, JsonObject line)
    {
        var bytes = Encoding.UTF8.GetBytes(line.ToJsonString());
        if (Fits(topic, bytes.Length)) return bytes;
        var message = line["message"]?.GetValue<string>() ?? "";
        var start = message.Length > CutLogMessageChars ? message[..CutLogMessageChars] : message;
        // Not half of a character that takes two.
        if (start.Length > 0 && char.IsHighSurrogate(start[^1])) start = start[..^1];
        line["message"] =
            $"{start}… (cut: this log line was {WireSize(topic, bytes.Length)} bytes, more than the {MaxPublishBytes} homeCore's broker accepts; the plugin's own log has all of it)";
        line.Remove("fields");
        return Encoding.UTF8.GetBytes(line.ToJsonString());
    }

    /// <summary>
    /// Turn on log forwarding and set the minimum level.
    /// </summary>
    /// <remarks>
    /// Off until called, so a plugin does not start shipping logs to the broker
    /// merely by linking this SDK. The level is also what
    /// <c>set_log_level</c> adjusts at runtime, so an operator can turn a
    /// misbehaving plugin up to debug from the UI without restarting it.
    /// </remarks>
    public void EnableLogForwarding(LogLevel minLevel = LogLevel.Information)
    {
        _logForwardEnabled = true;
        _logForwardMinLevel = minLevel;
    }

    /// <summary>The level below which lines are not forwarded.</summary>
    public LogLevel LogForwardMinLevel => _logForwardMinLevel;

    /// <summary>Publish a raw payload. Used by <see cref="StreamContext"/>.</summary>
    internal Task PublishRawInternalAsync(string topic, string payload, bool retain) =>
        PublishRawAsync(topic, payload, retain);

    // ── Internal: Publish Helpers ─────────────────────────────────────────

    private Task PublishAsync(string topic, object payload, bool retain)
    {
        var json = JsonSerializer.Serialize(payload);
        return PublishRawAsync(topic, json, retain);
    }

    /// <summary>
    /// The largest MQTT message this client sends, counted as the whole
    /// packet. Matches homeCore's broker, which hangs up on a client that
    /// sends a larger one. Publishing more throws
    /// <see cref="PublishTooLargeException"/> and sends nothing.
    /// </summary>
    public const int MaxPublishBytes = 256 * 1024;

    /// <summary>
    /// A publish of <paramref name="payloadLength"/> bytes to
    /// <paramref name="topic"/> as a packet: with its fixed header (at most
    /// 5), topic length (2) and packet id (2).
    /// </summary>
    internal static int WireSize(string topic, int payloadLength) =>
        payloadLength + Encoding.UTF8.GetByteCount(topic) + 9;

    /// <summary>Whether such a publish fits under <see cref="MaxPublishBytes"/>.</summary>
    internal static bool Fits(string topic, int payloadLength) =>
        WireSize(topic, payloadLength) <= MaxPublishBytes;

    /// <summary>
    /// Refuse a publish that does not fit: say so, naming the topic and the
    /// sizes, and throw, so nothing hands the broker a message it hangs up
    /// on, which costs the connection and everything sent with it.
    /// </summary>
    internal void CheckFits(string topic, int payloadLength)
    {
        if (Fits(topic, payloadLength)) return;
        var size = WireSize(topic, payloadLength);
        _logger.LogError(
            "Not sending a message of {Size} bytes on {Topic}: homeCore's broker accepts at most {Limit}, and a larger one would cost the connection. The caller gets an error; the message must be made smaller",
            size, topic, MaxPublishBytes);
        throw new PublishTooLargeException(topic, size);
    }

    /// <summary>
    /// Whether a publish that cannot go out now is kept for the next
    /// connection: only once the plugin has connected, when a lost connection
    /// is reconnected on its own, and not while it is stopping.
    /// </summary>
    private bool HoldsUnsent => _mqttOptions is not null && !_closing;

    /// <summary>Send what is held, if there is a connection to send it on.</summary>
    private void FlushUnsent()
    {
        if (_closing || !_mqtt.IsConnected) return;
        _ = _unsent.FlushAsync(SendAsync, () => _mqtt.IsConnected && !_closing);
    }

    /// <summary>How many publishes wait for the next connection, for tests.</summary>
    internal int UnsentCount => _unsent.Count;

    private Task SendAsync(Unsent.Held held)
    {
        var msg = new MqttApplicationMessageBuilder()
            .WithTopic(held.Topic)
            .WithPayload(held.Payload)
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .WithRetainFlag(held.Retain)
            .Build();
        return _mqtt.PublishAsync(msg);
    }

    /// <summary>
    /// Publish at QoS 1. Too large for the broker, it throws and sends
    /// nothing. With no connection, or when the connection fails before the
    /// broker has acknowledged it, the message is held and sent on the next
    /// connection, in order (see <see cref="Unsent"/>), unless
    /// <paramref name="hold"/> is false; the task then completes without it
    /// having reached the broker.
    /// </summary>
    private async Task PublishRawAsync(string topic, string payload, bool retain, bool hold = true)
    {
        var bytes = Encoding.UTF8.GetBytes(payload);
        CheckFits(topic, bytes.Length);
        if (PublishSink is not null)
        {
            await PublishSink(topic, payload, retain);
            return;
        }
        var held = new Unsent.Held(_unsent.NextSeq(), topic, bytes, retain);
        if (hold && HoldsUnsent)
        {
            if (!_mqtt.IsConnected)
            {
                _unsent.Add(held);
                // Connected in between: nothing else would send it.
                FlushUnsent();
                return;
            }
            // The broker has stopped taking anything. Whoever is waiting for
            // it sends this after what it waits for.
            if (Volatile.Read(ref _stalled) > 0)
            {
                _unsent.Add(held);
                // It may have sent what it found, and gone, just before.
                if (Volatile.Read(ref _stalled) == 0) FlushUnsent();
                return;
            }
            // Something older is still waiting: behind it, not ahead.
            if (_unsent.AddIfHolding(held))
            {
                FlushUnsent();
                return;
            }
        }
        var sending = SendAsync(held);
        if (hold && HoldsUnsent && await Task.WhenAny(sending, Task.Delay(Stalled)) != sending)
        {
            Interlocked.Increment(ref _stalled);
            _ = SeeItSentAsync(sending, held);
            return;
        }
        try
        {
            await sending;
        }
        catch (Exception) when (hold && HoldsUnsent && !_mqtt.IsConnected)
        {
            // The connection failed with this sent and not acknowledged. The
            // broker may have it; sent again, homeCore gets it at least once.
            held.Sent = 1;
            _unsent.Add(held);
            FlushUnsent();
        }
    }

    /// <summary>
    /// How long a publish waits for the broker to acknowledge it before the
    /// plugin goes on without: a connection can be dead for a minute before
    /// anyone can tell, and a plugin that publishes in the loop that also
    /// runs its heater must not wait for that.
    /// </summary>
    private static readonly TimeSpan Stalled = TimeSpan.FromSeconds(1);

    /// <summary>Publishes the broker has not acknowledged for that long.</summary>
    private int _stalled;

    private async Task SeeItSentAsync(Task sending, Unsent.Held held)
    {
        _logger.LogDebug(
            "The broker has not acknowledged plugin {PluginId}'s message on {Topic} for {Seconds} s. The plugin goes on; what it publishes meanwhile is held, and sent after it",
            PluginId, held.Topic, Stalled.TotalSeconds);
        try
        {
            await sending;
        }
        catch (Exception ex)
        {
            _logger.LogDebug(
                "Plugin {PluginId}'s message on {Topic} was not acknowledged ({Error}); it is sent again",
                PluginId, held.Topic, ex.Message);
            held.Sent = 1;
            if (HoldsUnsent) _unsent.Add(held);
        }
        Interlocked.Decrement(ref _stalled);
        FlushUnsent();
    }

    private Task ClearRetainedAsync(string topic) =>
        PublishRawAsync(topic, "", retain: true);

    // ── Internal: Change Metadata ─────────────────────────────────────────

    private object WithChangeMetadata(object payload, JsonObject? change)
    {
        if (change is null) return payload;

        // Serialize payload to JsonNode, inject _hc.change, return.
        // Into the patch's own _hc, if it has one: replacing it lost a
        // removal list (_hc.remove) sent with a change.
        var node = JsonSerializer.SerializeToNode(payload);
        if (node is JsonObject obj)
        {
            if (obj["_hc"] is not JsonObject hc)
            {
                hc = new JsonObject();
                obj["_hc"] = hc;
            }
            hc["change"] = JsonNode.Parse(change.ToJsonString());
            return obj;
        }
        return payload;
    }

    /// <summary>
    /// A command's own id, <c>_hc.command_id</c>, as homeCore stamped it;
    /// <c>null</c> for a command from a homeCore older than command ids. Read
    /// it before queuing the command, and pass it to
    /// <see cref="PublishCommandResultAsync"/>, so homeCore settles exactly
    /// this command.
    /// </summary>
    public static string? CommandId(JsonElement command) =>
        command.ValueKind == JsonValueKind.Object
        && command.TryGetProperty("_hc", out var hc)
        && hc.ValueKind == JsonValueKind.Object
        && hc.TryGetProperty("command_id", out var id)
        && id.ValueKind == JsonValueKind.String
            ? id.GetString()
            : null;

    /// <summary>
    /// The keys homeCore adds to every command for its own bookkeeping:
    /// <c>_hc</c> (who sent it, and the command's id) and
    /// <c>correlation_id</c>. They are not device attributes.
    /// </summary>
    public static readonly IReadOnlyList<string> CommandMetadataKeys = new[] { "_hc", "correlation_id" };

    /// <summary>
    /// What a command asks of the device: its properties without homeCore's
    /// own keys (<see cref="CommandMetadataKeys"/>). Use this, not the raw
    /// payload, when looking for keys the device cannot take or when passing
    /// a command on to a device; otherwise the plugin complains about every
    /// command. Read <see cref="CommandId"/> from the raw payload first.
    /// Empty for anything that is not an object.
    /// </summary>
    public static Dictionary<string, JsonElement> CommandFields(JsonElement command)
    {
        var fields = new Dictionary<string, JsonElement>();
        if (command.ValueKind != JsonValueKind.Object) return fields;
        foreach (var p in command.EnumerateObject())
            if (!CommandMetadataKeys.Contains(p.Name)) fields[p.Name] = p.Value.Clone();
        return fields;
    }

    /// <summary>
    /// <paramref name="change"/> (from <see cref="ChangeFromCommand"/>) saying
    /// who asked, without the command's ids: for a change that follows from a
    /// command but does not show that it was done, such as a lock that jams on
    /// being told to lock. Give it to <see cref="PublishStatePartialAsync"/>.
    /// homeCore then says who was behind the change, and goes on waiting for the
    /// command.
    /// </summary>
    public static JsonObject AskedByCommand(JsonObject change)
    {
        var who = (JsonObject)change.DeepClone();
        who.Remove("correlation_id");
        return who;
    }

    /// <summary>
    /// Who asked for <paramref name="command"/>, for a report that follows from
    /// it, and whether the report can show that it was done: the command's ids
    /// are in the change only then.
    /// </summary>
    private (JsonObject Change, bool Done) ChangeReported(
        string deviceId, JsonElement command, object report, string? fallbackSource)
    {
        var change = ChangeFromCommand(command, fallbackSource);
        if (ShowsItWasDone(command, report)) return (change, true);
        _logger.LogDebug(
            "The state plugin {PluginId} publishes for a command to {DeviceId} does not show that it was done, so it goes out without the command's id. homeCore waits for a state that does, or for the command's result",
            PluginId, deviceId);
        return (AskedByCommand(change), false);
    }

    /// <summary>
    /// Whether a report can be taken as showing that a command was done. Not
    /// when it says otherwise of something the command set (<c>locked: false</c>
    /// after a command to lock), nor when it says nothing of any of it (a lock's
    /// battery level). Judged as homeCore judges a report without an id:
    /// switches and words must be equal, and a number only has to be there. An
    /// action names no attribute its report could be held against, so there the
    /// plugin is believed. The same rules as the Rust SDK's (publisher.rs).
    /// </summary>
    private static bool ShowsItWasDone(JsonElement command, object report)
    {
        var asked = CommandFields(command);
        if (asked.Count == 0 || asked.ContainsKey("action")) return true;
        var said = report is JsonElement element ? element : JsonSerializer.SerializeToElement(report);
        if (said.ValueKind != JsonValueKind.Object) return true;
        var any = false;
        foreach (var (name, want) in asked)
        {
            if (!said.TryGetProperty(name, out var got)) continue;
            any = true;
            var agrees = want.ValueKind switch
            {
                JsonValueKind.True or JsonValueKind.False => got.ValueKind == want.ValueKind,
                JsonValueKind.String => got.ValueKind == JsonValueKind.String
                    && string.Equals(got.GetString(), want.GetString(), StringComparison.OrdinalIgnoreCase),
                JsonValueKind.Null => true,
                _ => got.ValueKind != JsonValueKind.Null,
            };
            if (!agrees) return false;
        }
        return any;
    }

    /// <summary><paramref name="payload"/> carrying the command's id in
    /// <c>_hc</c>, so homeCore ties the state to that command.</summary>
    private static object WithCommandId(object payload, JsonElement command)
    {
        var id = CommandId(command);
        if (id is null) return payload;
        var node = payload as JsonNode ?? JsonSerializer.SerializeToNode(payload);
        if (node is not JsonObject obj) return payload;
        if (obj["_hc"] is not JsonObject hc)
        {
            hc = new JsonObject();
            obj["_hc"] = hc;
        }
        hc["command_id"] = id;
        return obj;
    }

    /// <summary>Extract _hc.command metadata from an inbound command payload.</summary>
    public static JsonObject? ExtractCommandChange(JsonElement commandPayload)
    {
        // TryGetProperty throws for anything that is not an object.
        if (commandPayload.ValueKind == JsonValueKind.Object
            && commandPayload.TryGetProperty("_hc", out var hc)
            && hc.ValueKind == JsonValueKind.Object
            && hc.TryGetProperty("command", out var cmd)
            && cmd.ValueKind == JsonValueKind.Object)
        {
            return JsonNode.Parse(cmd.GetRawText()) as JsonObject;
        }
        return null;
    }

    /// <summary>Build a change metadata object from a command payload.</summary>
    public JsonObject ChangeFromCommand(JsonElement commandPayload, string? fallbackSource = null)
    {
        var extracted = ExtractCommandChange(commandPayload);
        if (extracted is not null) return extracted;

        return new JsonObject
        {
            ["changed_at"] = DateTime.UtcNow.ToString("o"),
            ["kind"] = "homecore",
            ["source"] = fallbackSource ?? PluginId,
        };
    }

    private static JsonObject ErrorResponse(string requestId, string error) =>
        new()
        {
            ["request_id"] = requestId,
            ["status"] = "error",
            ["error"] = error,
        };
}

/// <summary>
/// A message was not published because it is larger than homeCore's broker
/// accepts (<see cref="PluginClient.MaxPublishBytes"/>): the broker hangs up
/// on a client that sends one. Nothing was sent; make the message smaller.
/// </summary>
public sealed class PublishTooLargeException : InvalidOperationException
{
    public PublishTooLargeException(string topic, int size)
        : base($"{topic}: {size} bytes is more than homeCore's broker accepts ({PluginClient.MaxPublishBytes})")
    {
        Topic = topic;
        Size = size;
    }

    /// <summary>The topic the message was for.</summary>
    public string Topic { get; }

    /// <summary>The message's size as an MQTT packet, in bytes.</summary>
    public int Size { get; }
}
