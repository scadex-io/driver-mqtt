using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Scadex.Sdk.Modules;
using Scadex.Sdk.Tags;

namespace Scadex.Modules.Mqtt.Tests;

/// <summary>A logger that keeps the level of each line.</summary>
internal sealed class LevelLogger : ILogger
{
    public List<(LogLevel Level, string Message)> Entries { get; } = [];
    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
    public bool IsEnabled(LogLevel logLevel) => true;
    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        lock (Entries) Entries.Add((logLevel, formatter(state, exception)));
    }

    public List<(LogLevel Level, string Message)> All()
    {
        lock (Entries) return [.. Entries];
    }

    /// <summary>The lines that tell of a move of a link between its states.</summary>
    public List<(LogLevel Level, string Message)> Moves() => [.. All().Where(entry => entry.Message.Contains(" -> ", StringComparison.Ordinal))];
}

/// <summary>A tag runtime for a link: the tags a connection owns, and every value published to them.</summary>
internal sealed class FakeMqttTags : ITagRuntime
{
    private long _next;
    private readonly ConcurrentDictionary<string, ModuleOwnedTag> _owned = new();
    private readonly ConcurrentDictionary<string, TagValueUpdate> _current = new();

    public ConcurrentQueue<(string Tag, ScadexValue Value, ScadexQuality Quality)> Published { get; } = new();

    /// <summary>Says which tags the runtime fails to store a value for.</summary>
    public Func<string, bool> FailsFor { get; set; } = _ => false;

    /// <summary>Owns a tag with a topic and, when given, a payload format. A binding is whatever JSON a test wants.</summary>
    public string Add(string name, string? topic, string? payloadFormat = null, string instanceId = "c1", bool enabled = true, string? displayName = null)
    {
        var binding = new Dictionary<string, object?>();
        if (topic is not null) binding["topic"] = topic;
        if (payloadFormat is not null) binding["payloadFormat"] = payloadFormat;
        return Add(name, binding, instanceId, enabled, displayName);
    }

    public string Add(string name, object binding, string instanceId = "c1", bool enabled = true, string? displayName = null)
    {
        var id = $"tag-{name}";
        _owned[id] = new ModuleOwnedTag(
            new TagMetadata((ulong)Interlocked.Increment(ref _next), id, $"Plant.{name}", "external", enabled, null, null, displayName, null, "io.scadex.driver.mqtt", instanceId),
            instanceId,
            JsonSerializer.SerializeToElement(binding));
        return id;
    }

    public void Remove(string id) => _owned.TryRemove(id, out _);

    /// <summary>Sets what the tag reads as now, without it being a publish of the driver's.</summary>
    public void SetCurrent(string id, ScadexValue value, ScadexQuality quality) =>
        _current[id] = new TagValueUpdate(1, 1, 1, value, quality, DateTimeOffset.UtcNow);

    public ValueTask<IReadOnlyList<ModuleOwnedTag>> ListOwnedAsync(string? instanceId = null, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult<IReadOnlyList<ModuleOwnedTag>>(_owned.Values.Where(tag => instanceId is null || tag.InstanceId == instanceId).ToList());

    public ValueTask<TagValueUpdate> PublishAsync(string tagPublicId, ScadexValue value, ScadexQuality quality, DateTimeOffset? sourceTimestamp = null, string? correlationId = null, CancellationToken cancellationToken = default)
    {
        if (FailsFor(tagPublicId)) throw new InvalidOperationException($"No room for {tagPublicId}.");
        Published.Enqueue((tagPublicId, value, quality));
        var update = new TagValueUpdate(1, 1, 1, value, quality, sourceTimestamp ?? DateTimeOffset.UtcNow);
        _current[tagPublicId] = update;
        return ValueTask.FromResult(update);
    }

    public ValueTask<TagCurrentState?> GetCurrentAsync(string tagPublicId, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(_owned.TryGetValue(tagPublicId, out var owned) && _current.TryGetValue(tagPublicId, out var update)
            ? new TagCurrentState(owned.Tag, update)
            : null);

    public ValueTask<TagWriteResult> WriteAsync(TagWriteCommand command, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException();

    public sealed record Reading(ScadexValue Value, ScadexQuality Quality);

    public Reading? Latest(string tagPublicId) =>
        _current.TryGetValue(tagPublicId, out var update) ? new Reading(update.Value, update.Quality) : null;

    public List<(ScadexValue Value, ScadexQuality Quality)> PublishedTo(string tagPublicId) =>
        [.. Published.Where(entry => entry.Tag == tagPublicId).Select(entry => (entry.Value, entry.Quality))];
}

/// <summary>A module state store in memory.</summary>
internal sealed class FakeMqttState : IModuleStateStore
{
    private readonly ConcurrentDictionary<string, string> _entries = new(StringComparer.Ordinal);

    public ValueTask<IReadOnlyList<ModuleStateEntry>> ListAsync(string? prefix = null, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult<IReadOnlyList<ModuleStateEntry>>(_entries
            .Where(pair => prefix is null || pair.Key.StartsWith(prefix, StringComparison.Ordinal))
            .OrderBy(pair => pair.Key, StringComparer.Ordinal)
            .Select(pair => new ModuleStateEntry(pair.Key, pair.Value, DateTimeOffset.UnixEpoch, DateTimeOffset.UnixEpoch))
            .ToList());

    public ValueTask<ModuleStateEntry?> GetAsync(string key, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(_entries.TryGetValue(key, out var json) ? new ModuleStateEntry(key, json, DateTimeOffset.UnixEpoch, DateTimeOffset.UnixEpoch) : null);

    public ValueTask PutAsync(string key, string json, CancellationToken cancellationToken = default)
    {
        _entries[key] = json;
        return ValueTask.CompletedTask;
    }

    public ValueTask DeleteAsync(string key, CancellationToken cancellationToken = default)
    {
        _entries.TryRemove(key, out _);
        return ValueTask.CompletedTask;
    }

    public IReadOnlyList<string> Keys => [.. _entries.Keys.Order(StringComparer.Ordinal)];
}

internal sealed class FakeMqttContext(string directory) : IModuleContext
{
    public FakeMqttTags FakeTags { get; } = new();
    public FakeMqttState FakeState { get; } = new();
    public LevelLogger Log { get; } = new();
    public ITagRuntime Tags => FakeTags;
    public IModuleStateStore State => FakeState;
    public ILogger Logger => Log;
    public string DataDirectory => directory;
}

internal static class MqttTestHelpers
{
    public static ScadexValue Long(long value) => ScadexValue.From(value);

    /// <summary>Waits, by polling, until the condition holds or the time is up; a test never sleeps for a fixed time to make something happen.</summary>
    public static async Task<bool> UntilAsync(Func<bool> condition, int milliseconds = 10000)
    {
        var deadline = Environment.TickCount64 + milliseconds;
        while (Environment.TickCount64 < deadline)
        {
            if (condition()) return true;
            await Task.Delay(10);
        }
        return condition();
    }

    public static JsonElement Json(object value) => JsonSerializer.SerializeToElement(value, JsonSerializerOptions.Web);

    private static readonly DateTimeOffset Now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>A connection to a broker, as the module keeps it. The protocol is 3.1.1 unless a test asks for 5.0, which is the default of a real one.</summary>
    public static MqttServerConfig Config(string url, string protocol = "3.1.1", int qos = 0, string? username = null, string? password = null, string name = "Plant broker", IReadOnlyList<string>? scanTopics = null) =>
        new("c1", name, url, username, password, null, qos, true, Now, Now, scanTopics) { ProtocolVersion = protocol };
}
