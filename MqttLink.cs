using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Formatter;
using MQTTnet.Protocol;
using Scadex.Sdk.Drivers;
using Scadex.Sdk.Modules;
using Scadex.Sdk.Tags;

namespace Scadex.Modules.Mqtt;

/// <summary>
/// One broker connection: keeps itself connected, subscribes to the topics its
/// tags are bound to, and turns messages into tag values.
/// </summary>
internal sealed class MqttLink : IAsyncDisposable
{
    private const int MaxScannedTopics = 5000;
    private const int MaxPublishBatch = 256;
    private const int MaxPayloadBytes = 512 * 1024;
    private const long MaxQueuedPayloadBytes = 64 * 1024 * 1024;
    private static readonly TimeSpan ReconnectDelay = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan ScanIdleTimeout = TimeSpan.FromMinutes(2);

    private sealed record BoundTag(string PublicId, string Filter, string? PayloadFormat);
    // Marked: a quality the link set itself (bad on a lost link), not a value from a message.
    private sealed record Sample(BoundTag Tag, ScadexValue Value, ScadexQuality Quality, DateTimeOffset At, int Bytes = 0, bool Marked = false);
    // A refused value is sent again this long after, if nothing newer came for its tag: a device may publish a state only when it changes.
    private static readonly TimeSpan UnsentRetry = TimeSpan.FromSeconds(2);
    public sealed record ScannedTopic(string Topic, string Value, bool Retained);

    private readonly MqttServerConfig _config;
    private readonly ITagRuntime _tags;
    private readonly ILogger _log;
    private readonly IMqttClient _client;
    private readonly CancellationTokenSource _stop = new();
    private readonly SemaphoreSlim _subscriptions = new(1, 1);
    private readonly SemaphoreSlim _refreshes = new(1, 1);
    private readonly Channel<Sample> _samples;
    private long _queuedBytes;
    private long _droppedSamples;
    private volatile bool _refreshNeeded = true;
    private readonly ConcurrentDictionary<string, ScannedTopic> _scanned = new(StringComparer.Ordinal);
    private volatile BoundTag[] _bound = [];
    // The last sample queued for each tag, and those the gateway refused that are still the last: sent again, as the broker won't.
    private readonly ConcurrentDictionary<string, Sample> _latest = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, Sample> _unsent = new(StringComparer.Ordinal);
    private long _unsentRetryAt;
    private HashSet<string> _subscribedFilters = new(StringComparer.Ordinal);
    private bool _scanSubscribed;
    private bool _qualityIsBad;
    private DateTimeOffset _lastBrowseAt;
    private Task? _connection;
    private Task? _publisher;
    private readonly object _stateGate = new();
    private LinkState _state = LinkState.Connecting;

    public MqttLink(MqttServerConfig config, ITagRuntime tags, ILogger log)
    {
        _config = config;
        _tags = tags;
        _log = log;
        _samples = Channel.CreateBounded<Sample>(
            new BoundedChannelOptions(16_384) { FullMode = BoundedChannelFullMode.DropOldest, SingleReader = true },
            dropped =>
            {
                Interlocked.Add(ref _queuedBytes, -dropped.Bytes);
                Interlocked.Increment(ref _droppedSamples);
            });
        _client = new MqttClientFactory().CreateMqttClient();
        _client.ApplicationMessageReceivedAsync += args =>
        {
            OnMessage(args.ApplicationMessage);
            return Task.CompletedTask;
        };
    }

    public bool Connected => _client.IsConnected;

    /// <summary>What the connection loop has seen: connecting, connected, disconnected or stopped. Alongside <see cref="Connected"/>, which is read from the client itself.</summary>
    public LinkState State { get { lock (_stateGate) return _state; } }

    /// <summary>When <see cref="State"/> last changed.</summary>
    public DateTimeOffset StateChangedAt { get; private set; } = DateTimeOffset.UtcNow;

    public string? LastError { get; private set; }
    public DateTimeOffset? LastMessageAt { get; private set; }
    public int TagCount => _bound.Length;
    public int TopicCount => _scanned.Count;
    public long DroppedSamples => Interlocked.Read(ref _droppedSamples);
    public ConnectionMeter Meter { get; } = new();
    public IReadOnlyCollection<string> BoundTagIds => _bound.Select(tag => tag.PublicId).ToHashSet(StringComparer.Ordinal);
    public MqttServerConfig Config => _config;

    public void Start()
    {
        _connection = Task.Run(() => KeepConnectedAsync(_stop.Token));
        _publisher = Task.Run(() => PublishSamplesAsync(_stop.Token));
    }

    /// <summary>Connects once with a throwaway client, without touching the running link.</summary>
    public static async Task<(bool Success, string? Error, double LatencyMs)> TestAsync(MqttServerConfig config, CancellationToken ct)
    {
        using var client = new MqttClientFactory().CreateMqttClient();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        var watch = Stopwatch.StartNew();
        try
        {
            EnsureAccepted(await client.ConnectAsync(BuildOptions(config, $"{config.ClientId ?? "scadex"}-test-{Guid.NewGuid():N}"), timeout.Token));
            await client.DisconnectAsync(cancellationToken: CancellationToken.None);
            return (true, null, watch.Elapsed.TotalMilliseconds);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            return (false, ex is OperationCanceledException ? "Timed out connecting to the broker." : ex.Message, watch.Elapsed.TotalMilliseconds);
        }
    }

    /// <summary>
    /// Re-reads this connection's tags. Never throws: a failure is retried by the
    /// connection loop, because the change that triggered it has already been committed.
    /// The topics of tags in <paramref name="restart"/> are subscribed again, which makes the
    /// broker send their retained messages once more.
    /// </summary>
    public async Task RefreshBindingsAsync(CancellationToken ct, IReadOnlyCollection<string>? restart = null)
    {
        _refreshNeeded = true;
        try
        {
            await _refreshes.WaitAsync(ct);
            try
            {
                var owned = await _tags.ListOwnedAsync(_config.Id, ct);
                var tags = owned
                    .Where(tag => tag.Tag.Enabled)
                    .Select(tag => (tag, topic: MqttModule.BindingString(tag.Binding, "topic")))
                    .Where(item => !string.IsNullOrWhiteSpace(item.topic))
                    .Select(item => new BoundTag(item.tag.Tag.PublicId, item.topic!, MqttModule.BindingString(item.tag.Binding, "payloadFormat")))
                    .ToList();

                // One bad filter would otherwise get the whole connection dropped by the broker.
                foreach (var invalid in tags.Where(tag => !MqttTopics.IsValidFilter(tag.Filter)))
                {
                    Queue(new Sample(
                        invalid,
                        ScadexValue.Null(),
                        new ScadexQuality(ScadexQualityCode.Bad, $"'{invalid.Filter}' is not a valid MQTT topic."),
                        DateTimeOffset.UtcNow));
                }
                _bound = tags.Where(tag => MqttTopics.IsValidFilter(tag.Filter)).ToArray();
                var resubscribe = restart is { Count: > 0 }
                    ? _bound.Where(tag => restart.Contains(tag.PublicId)).Select(tag => tag.Filter).ToHashSet(StringComparer.Ordinal)
                    : null;
                await SyncSubscriptionsAsync(ct, resubscribe);
                _refreshNeeded = false;
            }
            finally
            {
                _refreshes.Release();
            }
        }
        catch (Exception ex)
        {
            if (ex is not OperationCanceledException) _log.LogWarning(ex, "Could not update the subscriptions of MQTT broker {Name}", _config.Name);
        }
    }

    /// <returns>Why the broker refused the message, or null if it was accepted.</returns>
    public async Task<string?> PublishAsync(string topic, ScadexValue value, CancellationToken ct)
    {
        var result = await _client.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(MqttPayload.Encode(value))
            .WithQualityOfServiceLevel((MqttQualityOfServiceLevel)Math.Clamp(_config.Qos, 0, 2))
            .Build(), ct);
        return result.IsSuccess ? null : $"The broker refused the write: {result.ReasonCode}";
    }

    /// <summary>The topics seen so far, scanning for them while someone is browsing.</summary>
    public async Task<IReadOnlyCollection<ScannedTopic>> BrowseAsync(CancellationToken ct)
    {
        _lastBrowseAt = DateTimeOffset.UtcNow;
        await _subscriptions.WaitAsync(ct);
        bool started;
        try
        {
            started = !_scanSubscribed && _client.IsConnected;
            if (started)
            {
                // Set first: retained messages can arrive before SubscribeAsync returns.
                _scanSubscribed = true;
                try
                {
                    await _client.SubscribeAsync(SubscribeOptions(ScanFilters()), ct);
                }
                catch
                {
                    _scanSubscribed = false;
                    throw;
                }
            }
        }
        finally
        {
            _subscriptions.Release();
        }
        // Give the broker a moment to deliver retained messages on the first look.
        if (started) await Task.Delay(TimeSpan.FromSeconds(1), ct);
        return _scanned.Values.OrderBy(topic => topic.Topic, StringComparer.Ordinal).ToList();
    }

    private IReadOnlyList<string> ScanFilters() =>
        _config.ScanTopics?.Where(MqttTopics.IsValidFilter).ToList() is { Count: > 0 } topics ? topics : ["#"];

    /// <summary>
    /// The one place the link's state changes, and the one line in the log for it. Moves the table does not allow, and any move once the
    /// link is stopped, change nothing. Moves into or out of connected are logged; the retries of a link that is down are logged quietly.
    /// </summary>
    internal void Transition(LinkState to, string reason)
    {
        LinkState from;
        lock (_stateGate)
        {
            from = _state;
            if (from == to || !LinkStates.CanMove(from, to)) return;
            _state = to;
            StateChangedAt = DateTimeOffset.UtcNow;
        }
        _log.Log(LinkStates.LevelOf(from, to), "MQTT connection {Name}: {From} -> {To} ({Reason})", _config.Name, from.Wire(), to.Wire(), reason);
    }

    private async Task KeepConnectedAsync(CancellationToken ct)
    {
        var wasConnected = false;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (_refreshNeeded) await RefreshBindingsAsync(ct);
                if (_client.IsConnected)
                {
                    wasConnected = true;
                    await StopIdleScanAsync(ct);
                }
                else
                {
                    if (wasConnected)
                    {
                        wasConnected = false;
                        _log.LogWarning("Lost the connection to MQTT broker {Name}", _config.Name);
                    }
                    if (State == LinkState.Connected) Transition(LinkState.Disconnected, "the connection was lost");
                    await MarkBadAsync(LastError ?? "Disconnected from the broker.", ct);
                    Transition(LinkState.Connecting, "trying to connect");
                    await ConnectAsync(ct);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                LastError = ex.Message;
                _log.LogDebug(ex, "Could not connect to MQTT broker {Name}", _config.Name);
                Transition(LinkState.Disconnected, "it could not connect");
                await MarkBadAsync(ex.Message, ct);
            }

            try { await Task.Delay(ReconnectDelay, ct); }
            catch (OperationCanceledException) { return; }
        }
    }

    private async Task ConnectAsync(CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        EnsureAccepted(await _client.ConnectAsync(BuildOptions(_config, _config.ClientId ?? $"scadex-{_config.Id}"), timeout.Token));
        LastError = null;
        _subscribedFilters = new HashSet<string>(StringComparer.Ordinal);
        _scanSubscribed = false;
        _log.LogInformation("Connected to MQTT broker {Name}", _config.Name);
        Transition(LinkState.Connected, "the broker accepted the connection");
        _qualityIsBad = false;
        await RefreshBindingsAsync(ct);
    }

    /// <summary>A broker's refusal (a wrong password, say) comes back as a result, not an exception.</summary>
    private static void EnsureAccepted(MqttClientConnectResult result)
    {
        if (result.ResultCode != MqttClientConnectResultCode.Success)
            throw new InvalidOperationException($"The broker refused the connection: {result.ResultCode}");
    }

    private async Task SyncSubscriptionsAsync(CancellationToken ct, IReadOnlySet<string>? resubscribe = null)
    {
        if (!_client.IsConnected) return;
        await _subscriptions.WaitAsync(ct);
        try
        {
            var wanted = _bound.Select(tag => tag.Filter).ToHashSet(StringComparer.Ordinal);
            // A SUBSCRIBE for a filter already held replaces it, and the broker resends what is retained.
            var added = wanted.Except(_subscribedFilters).Concat(resubscribe?.Where(wanted.Contains) ?? []).Distinct(StringComparer.Ordinal).ToList();
            var removed = _subscribedFilters.Except(wanted).Except(_scanSubscribed ? ScanFilters() : []).ToList();
            if (added.Count > 0) await _client.SubscribeAsync(SubscribeOptions(added), ct);
            if (removed.Count > 0)
            {
                var unsubscribe = new MqttClientUnsubscribeOptionsBuilder();
                foreach (var filter in removed) unsubscribe.WithTopicFilter(filter);
                await _client.UnsubscribeAsync(unsubscribe.Build(), ct);
            }
            _subscribedFilters = wanted;
        }
        finally
        {
            _subscriptions.Release();
        }
    }

    private async Task StopIdleScanAsync(CancellationToken ct)
    {
        if (!_scanSubscribed || DateTimeOffset.UtcNow - _lastBrowseAt < ScanIdleTimeout) return;
        await _subscriptions.WaitAsync(ct);
        try
        {
            // Keep any filter a tag still needs: unsubscribing it would cut off that tag.
            var filters = ScanFilters().Except(_subscribedFilters).ToList();
            if (filters.Count > 0)
            {
                var unsubscribe = new MqttClientUnsubscribeOptionsBuilder();
                foreach (var filter in filters) unsubscribe.WithTopicFilter(filter);
                await _client.UnsubscribeAsync(unsubscribe.Build(), ct);
            }
            _scanSubscribed = false;
        }
        finally
        {
            _subscriptions.Release();
        }
    }

    private MqttClientSubscribeOptions SubscribeOptions(IEnumerable<string> filters)
    {
        var options = new MqttClientSubscribeOptionsBuilder();
        foreach (var filter in filters)
        {
            options.WithTopicFilter(topic => topic
                .WithTopic(filter)
                .WithQualityOfServiceLevel((MqttQualityOfServiceLevel)Math.Clamp(_config.Qos, 0, 2)));
        }
        return options.Build();
    }

    private void OnMessage(MqttApplicationMessage message)
    {
        var now = DateTimeOffset.UtcNow;
        LastMessageAt = now;
        Meter.Message();
        var payload = message.Payload.ToArray();

        if (_scanSubscribed && (_scanned.Count < MaxScannedTopics || _scanned.ContainsKey(message.Topic)))
        {
            _scanned[message.Topic] = new ScannedTopic(
                message.Topic,
                MqttPayload.Decode(payload.AsSpan(0, Math.Min(payload.Length, 256)), null).Value.Value as string ?? "",
                message.Retain);
        }

        foreach (var tag in _bound)
        {
            if (!MqttTopics.Matches(message.Topic, tag.Filter)) continue;
            var (value, quality) = payload.Length > MaxPayloadBytes
                ? (ScadexValue.Null(), new ScadexQuality(ScadexQualityCode.Bad, $"The {payload.Length} byte message is too large."))
                : MqttPayload.Decode(payload, tag.PayloadFormat);

            // A long outage must not fill memory with queued messages.
            var bytes = payload.Length > MaxPayloadBytes ? 0 : payload.Length;
            if (Interlocked.Add(ref _queuedBytes, bytes) > MaxQueuedPayloadBytes)
            {
                Interlocked.Add(ref _queuedBytes, -bytes);
                Interlocked.Increment(ref _droppedSamples);
                continue;
            }
            Queue(new Sample(tag, value, quality, now, bytes));
        }
    }

    private void Queue(Sample sample)
    {
        _latest[sample.Tag.PublicId] = sample;
        _unsent.TryRemove(sample.Tag.PublicId, out _);
        _samples.Writer.TryWrite(sample);
    }

    // Its queued bytes were counted down when it was first read, so a sample sent again carries none.
    private static bool Same(Sample? a, Sample b) => a is not null && a with { Bytes = 0 } == b with { Bytes = 0 };

    /// <summary>Forwards in groups, because each publish waits for the runtime's durable batch.</summary>
    private async Task PublishSamplesAsync(CancellationToken ct)
    {
        try
        {
            var batch = new List<Sample>(MaxPublishBatch);
            while (await WaitForSamplesAsync(ct))
            {
                batch.Clear();
                while (batch.Count < MaxPublishBatch && _samples.Reader.TryRead(out var sample))
                {
                    Interlocked.Add(ref _queuedBytes, -sample.Bytes);
                    batch.Add(sample);
                }
                await Task.WhenAll(batch.Select(sample => PublishSampleAsync(sample, ct)));
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Normal shutdown.
        }
    }

    /// <summary>
    /// True when there are samples to publish. While the gateway has refused some, it waits no longer than until they are due to be sent
    /// again, and then puts back each one that is still the newest for its tag.
    /// </summary>
    private async Task<bool> WaitForSamplesAsync(CancellationToken ct)
    {
        if (_unsent.IsEmpty) return await _samples.Reader.WaitToReadAsync(ct);
        var due = TimeSpan.FromMilliseconds(Math.Max(0, Interlocked.Read(ref _unsentRetryAt) - Environment.TickCount64));
        if (due > TimeSpan.Zero)
        {
            using var waiting = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var ready = _samples.Reader.WaitToReadAsync(waiting.Token).AsTask();
            if (await Task.WhenAny(ready, Task.Delay(due, waiting.Token)) == ready)
            {
                await waiting.CancelAsync();
                return await ready;
            }
            await waiting.CancelAsync();
            try { await ready; } catch (OperationCanceledException) when (!ct.IsCancellationRequested) { }
            ct.ThrowIfCancellationRequested();
        }
        foreach (var (id, sample) in _unsent)
            if (_unsent.TryRemove(new KeyValuePair<string, Sample>(id, sample)) && Same(_latest.GetValueOrDefault(id), sample))
                _samples.Writer.TryWrite(sample with { Bytes = 0 });
        return true;
    }

    private async Task PublishSampleAsync(Sample sample, CancellationToken ct)
    {
        try
        {
            await _tags.PublishAsync(sample.Tag.PublicId, sample.Value, sample.Quality, sample.At, cancellationToken: ct);
            if (sample.Marked) Meter.Quality(sample.Tag.PublicId, sample.Quality.Code);
            else Meter.Value(sample.Tag.PublicId, sample.Quality.Code);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _log.LogWarning(ex, "Could not store a value for tag {Tag}", sample.Tag.PublicId);
            // Held only while nothing newer was queued for the tag: a newer value supersedes it.
            if (Same(_latest.GetValueOrDefault(sample.Tag.PublicId), sample))
            {
                Interlocked.Exchange(ref _unsentRetryAt, Environment.TickCount64 + (long)UnsentRetry.TotalMilliseconds);
                _unsent[sample.Tag.PublicId] = sample;
            }
        }
    }

    /// <summary>
    /// A lost link keeps each tag's last value, but it can no longer be trusted. Queued
    /// with the live samples, so a backlog can't land after it and read as Good again.
    /// </summary>
    private async Task MarkBadAsync(string detail, CancellationToken ct)
    {
        if (_qualityIsBad) return;
        _qualityIsBad = true;
        var quality = new ScadexQuality(ScadexQualityCode.Bad, detail);
        foreach (var group in _bound.Chunk(64))
        {
            await Task.WhenAll(group.Select(async tag =>
            {
                try
                {
                    var current = await _tags.GetCurrentAsync(tag.PublicId, ct);
                    Queue(new Sample(tag, current?.Update.Value ?? ScadexValue.Null(), quality, DateTimeOffset.UtcNow, Marked: true));
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _log.LogDebug(ex, "Could not mark tag {Tag} bad", tag.PublicId);
                }
            }));
        }
    }

    private static MqttClientOptions BuildOptions(MqttServerConfig config, string clientId)
    {
        var endpoint = MqttEndpoint.Parse(config.Url);
        var options = new MqttClientOptionsBuilder().WithClientId(clientId).WithCleanSession()
            .WithProtocolVersion(config.ProtocolVersion == "3.1.1" ? MqttProtocolVersion.V311 : MqttProtocolVersion.V500);
        if (endpoint.WebSocketUri is { } uri) options.WithWebSocketServer(socket => socket.WithUri(uri));
        else options.WithTcpServer(endpoint.Host, endpoint.Port);
        if (endpoint.Tls)
            options.WithTlsOptions(tls =>
            {
                tls.UseTls();
                if (config.TrustAnyCertificate) tls.WithCertificateValidationHandler(_ => true);
            });
        if (!string.IsNullOrEmpty(config.Username)) options.WithCredentials(config.Username, config.Password);
        return options.Build();
    }

    public async ValueTask DisposeAsync()
    {
        Transition(LinkState.Stopped, "the link was shut down");
        await _stop.CancelAsync();
        foreach (var task in new[] { _connection, _publisher })
        {
            if (task is null) continue;
            try { await task; } catch (OperationCanceledException) { }
        }
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            if (_client.IsConnected) await _client.DisconnectAsync(cancellationToken: timeout.Token);
        }
        catch (Exception ex)
        {
            _log.LogDebug(ex, "Error while disconnecting from MQTT broker {Name}", _config.Name);
        }
        _client.Dispose();
        _stop.Dispose();
        _subscriptions.Dispose();
        _refreshes.Dispose();
    }
}

internal sealed record MqttEndpoint(string Host, int Port, bool Tls, string? WebSocketUri)
{
    public static MqttEndpoint Parse(string url)
    {
        if (!Uri.TryCreate(url, UriKind.Absolute, out var uri) || string.IsNullOrEmpty(uri.Host))
            throw new ArgumentException($"'{url}' is not a broker URL, such as mqtt://host:1883.");
        if (!string.IsNullOrEmpty(uri.UserInfo))
            throw new ArgumentException("Put the username and password in their own fields, not in the broker URL.");
        var scheme = uri.Scheme.ToLowerInvariant();
        return scheme switch
        {
            "mqtt" or "tcp" => new(uri.Host, uri.IsDefaultPort ? 1883 : uri.Port, false, null),
            "mqtts" or "ssl" or "tls" => new(uri.Host, uri.IsDefaultPort ? 8883 : uri.Port, true, null),
            "ws" => new(uri.Host, uri.Port, false, uri.ToString()),
            "wss" => new(uri.Host, uri.Port, true, uri.ToString()),
            _ => throw new ArgumentException($"Unsupported broker scheme '{uri.Scheme}'. Use mqtt, mqtts, ws, or wss."),
        };
    }
}
