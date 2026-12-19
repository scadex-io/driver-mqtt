using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Scadex.Sdk.AspNetCore.Modules;
using Scadex.Sdk.Drivers;
using Scadex.Sdk.Modules;
using Scadex.Sdk.Tags;

namespace Scadex.Modules.Mqtt;

public sealed class MqttModule : IScadexDriverModule, IScadexApiModule, IModuleBindingListener, IModuleTagRestartHandler, IModuleWriteHandler, IDriverConnectionStates, IDriverManagedConnections
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private const string ConnectionPrefix = "connections/";
    private DateTimeOffset? _startedAt;
    private IModuleStateStore? _state;
    private ITagRuntime? _tags;
    private ILogger? _log;
    private readonly ConcurrentDictionary<string, MqttLink> _links = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _linkGate = new(1, 1);

    private static readonly DriverExperienceDescriptor Experience = new(
        "broker",
        "brokers",
        [
            new("url", "Broker URL", DriverConfigurationFieldType.Text, true, "mqtt://host:1883"),
            new("username", "Username", DriverConfigurationFieldType.Text),
            new("password", "Password", DriverConfigurationFieldType.Secret),
            new("clientId", "Client ID", DriverConfigurationFieldType.Text),
            new("protocolVersion", "MQTT version", DriverConfigurationFieldType.Select, DefaultValue: "5.0",
                Help: "Brokers made on NATS, and some older ones, speak 3.1.1 only.",
                Options: [new("5.0", "5.0"), new("3.1.1", "3.1.1")]),
            new("trustAnyCertificate", "Trust any certificate", DriverConfigurationFieldType.Boolean,
                Help: "For a broker with a self-signed certificate: connect over TLS without checking who signed it or that its name matches. The connection is still encrypted."),
            new("qos", "Default QoS", DriverConfigurationFieldType.Select, DefaultValue: "0", Options:
            [
                new("0", "At most once (0)"),
                new("1", "At least once (1)"),
                new("2", "Exactly once (2)"),
            ]),
        ]);

    public DriverExperienceDescriptor Driver => Experience;

    public ModuleManifest Manifest { get; } = new(
        "io.scadex.driver.mqtt",
        "MQTT Driver",
        ScadexModuleKind.Driver,
        "Connects MQTT brokers to the canonical SCADEx tag runtime.",
        ["api", DriverCapabilities.Connections, DriverCapabilities.TestConnection,
            DriverCapabilities.Browse, DriverCapabilities.Discover, DriverCapabilities.Read,
            DriverCapabilities.Write, DriverCapabilities.Subscribe],
        "mqtt",
        Experience);

    public async ValueTask StartAsync(IModuleContext context, CancellationToken cancellationToken)
    {
        _state = context.State;
        _tags = context.Tags;
        _log = context.Logger;
        _startedAt = DateTimeOffset.UtcNow;
        foreach (var entry in await State.ListAsync(ConnectionPrefix, cancellationToken))
        {
            // One unusable stored connection must not fault the whole module.
            try { await ApplyConnectionAsync(DeserializeServer(entry).Id, cancellationToken); }
            catch (Exception ex) when (ex is not OperationCanceledException) { _log.LogError(ex, "Could not start MQTT connection {Key}", entry.Key); }
        }
    }

    public async ValueTask StopAsync(CancellationToken cancellationToken)
    {
        await Task.WhenAll(_links.Keys.ToList().Select(RemoveLinkAsync)).WaitAsync(cancellationToken);
        _startedAt = null;
        _state = null;
        _tags = null;
    }

    /// <summary>Brings a connection's running link in line with its stored configuration.</summary>
    private async Task ApplyConnectionAsync(string id, CancellationToken ct)
    {
        await _linkGate.WaitAsync(ct);
        try
        {
            var entry = await State.GetAsync(ConnectionPrefix + id, ct);
            var config = entry is null ? null : DeserializeServer(entry);
            // A rename doesn't need to drop the connection and mark every tag Bad.
            if (config is { Enabled: true } && _links.TryGetValue(id, out var existing) && existing.Config.SameConnectionAs(config)) return;

            await RemoveLinkAsync(id);
            if (config is not { Enabled: true })
            {
                MarkConnectionBad(id, config is null ? "The connection was deleted." : "The connection is disabled.");
                return;
            }
            var link = new MqttLink(config, Tags, _log!);
            _links[id] = link;
            link.Start();
        }
        finally
        {
            _linkGate.Release();
        }
    }

    private async Task RemoveLinkAsync(string id)
    {
        if (_links.TryRemove(id, out var link)) await link.DisposeAsync();
    }

    /// <summary>With no link running, nothing else would stop these tags reading as Good. Not awaited: it can be slow.</summary>
    private void MarkConnectionBad(string id, string detail)
    {
        var tags = Tags;
        var log = _log!;
        _ = Task.Run(async () =>
        {
            try
            {
                foreach (var group in (await tags.ListOwnedAsync(id)).Where(tag => tag.Tag.Enabled).Chunk(64))
                {
                    await Task.WhenAll(group.Select(async tag =>
                    {
                        var current = await tags.GetCurrentAsync(tag.Tag.PublicId);
                        if (current?.Update.Quality.Code == Scadex.Sdk.Tags.ScadexQualityCode.Bad) return;
                        await tags.PublishAsync(
                            tag.Tag.PublicId,
                            current?.Update.Value ?? Scadex.Sdk.Tags.ScadexValue.Null(),
                            new Scadex.Sdk.Tags.ScadexQuality(Scadex.Sdk.Tags.ScadexQualityCode.Bad, detail));
                    }));
                }
            }
            catch (Exception ex)
            {
                log.LogWarning(ex, "Could not mark the tags of MQTT connection {Id} bad", id);
            }
        });
    }

    public void MapEndpoints(IModuleEndpointRouteBuilder endpoints)
    {
        endpoints.MapGet("/servers", ListServers)
            .WithName("list-servers")
            .WithSummary("List MQTT broker connections")
            .Produces(200, "application/json");

        endpoints.MapGet("/servers/{id}", GetServer)
            .WithName("get-server")
            .WithSummary("Get an MQTT broker connection")
            .Produces(200, "application/json")
            .Produces(404, "application/problem+json");

        endpoints.MapPost("/servers", CreateServer)
            .WithName("create-server")
            .WithSummary("Create an MQTT broker connection")
            .Produces(200, "application/json");

        endpoints.MapPut("/servers/{id}", UpdateServer)
            .WithName("update-server")
            .WithSummary("Update an MQTT broker connection")
            .Produces(200, "application/json")
            .Produces(404, "application/problem+json");

        endpoints.MapDelete("/servers/{id}", DeleteServer)
            .WithName("delete-server")
            .WithSummary("Delete an MQTT broker connection")
            .Produces(204);

        endpoints.MapGet("/status", GetStatus)
            .WithName("status")
            .WithSummary("Get MQTT module status")
            .WithDescription("Reports the live state of each MQTT broker connection.")
            .Produces(200, "application/json");

        endpoints.MapGet("/servers/{id}/tags", GetTags)
            .WithName("server-tags")
            .WithSummary("List tags resolved by an MQTT connection")
            .Produces(200, "application/json");

        endpoints.MapGet("/servers/{id}/browse", BrowseTopics)
            .WithName("browse-topics")
            .WithSummary("Browse MQTT topics")
            .Produces(200, "application/json");

        endpoints.MapPut("/servers/{id}/browse", SetScanTopics)
            .WithName("set-scan-topics")
            .WithSummary("Configure MQTT topic scanning")
            .Produces(200, "application/json");
    }

    public async ValueTask BindingsChangedAsync(
        IReadOnlyCollection<string> instanceIds,
        CancellationToken cancellationToken)
    {
        foreach (var id in instanceIds)
        {
            if (_links.TryGetValue(id, out var link)) await link.RefreshBindingsAsync(cancellationToken);
        }
    }

    public async ValueTask RestartTagsAsync(
        string instanceId,
        IReadOnlyCollection<string> tagPublicIds,
        CancellationToken cancellationToken)
    {
        if (_links.TryGetValue(instanceId, out var link)) await link.RefreshBindingsAsync(cancellationToken, restart: tagPublicIds);
    }

    public async ValueTask<Scadex.Sdk.Tags.TagWriteResult> WriteAsync(
        ModuleOwnedTag tag,
        Scadex.Sdk.Tags.TagWriteCommand command,
        CancellationToken cancellationToken)
    {
        var topic = BindingString(tag.Binding, "topic");
        if (string.IsNullOrWhiteSpace(topic))
            return new(false, Error: $"Tag '{tag.Tag.Path}' has no MQTT topic.");
        if (topic.Contains('+') || topic.Contains('#'))
            return new(false, Error: $"Tag '{tag.Tag.Path}' is bound to the wildcard topic '{topic}', which can't be written.");
        if (tag.InstanceId is null || !_links.TryGetValue(tag.InstanceId, out var link) || !link.Connected)
            return new(false, Error: "The MQTT broker for this tag is not connected.");

        try
        {
            var refusal = await link.PublishAsync(topic, command.Value, cancellationToken);
            return refusal is null ? new(true) : new(false, Error: refusal);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new(false, Error: ex.Message);
        }
    }

    public async ValueTask<IReadOnlyList<DriverConnection>> ListConnectionsAsync(CancellationToken cancellationToken)
    {
        var entries = await State.ListAsync(ConnectionPrefix, cancellationToken);
        return entries.Select(DeserializeServer).Select(ToDriverConnection).ToList();
    }

    public async ValueTask<DriverConnection?> GetConnectionAsync(string connectionId, CancellationToken cancellationToken)
    {
        var entry = await State.GetAsync(ConnectionPrefix + connectionId, cancellationToken);
        return entry is null ? null : ToDriverConnection(DeserializeServer(entry));
    }

    public async ValueTask<DriverConnection> CreateConnectionAsync(
        CreateDriverConnection request,
        CancellationToken cancellationToken)
    {
        var now = DateTimeOffset.UtcNow;
        var server = new MqttServerConfig(
            Guid.NewGuid().ToString(),
            request.Name,
            RequireString(request.Configuration, "url"),
            GetString(request.Configuration, "username"),
            GetString(request.Configuration, "password"),
            GetString(request.Configuration, "clientId"),
            GetInt(request.Configuration, "qos") ?? 0,
            request.Enabled ?? true,
            now,
            now)
        {
            TrustAnyCertificate = GetBool(request.Configuration, "trustAnyCertificate") ?? false,
            ProtocolVersion = ProtocolOf(request.Configuration) ?? MqttServerConfig.DefaultProtocol,
        };
        await EnsureUniqueNameAsync(server.Name, null, cancellationToken);
        await SaveAndApplyAsync(server, cancellationToken);
        return ToDriverConnection(server);
    }

    public async ValueTask<DriverConnection?> UpdateConnectionAsync(
        string connectionId,
        UpdateDriverConnection request,
        CancellationToken cancellationToken)
    {
        var entry = await State.GetAsync(ConnectionPrefix + connectionId, cancellationToken);
        if (entry is null) return null;
        var current = DeserializeServer(entry);
        // Its manager keeps it right, so all an operator can do is switch it off and on.
        var updated = current.ManagedBy is not null
            ? current with { Enabled = request.Enabled ?? current.Enabled, UpdatedAt = DateTimeOffset.UtcNow }
            : current with
            {
                Name = request.Name ?? current.Name,
                Url = GetString(request.Configuration, "url") ?? current.Url,
                Username = GetString(request.Configuration, "username") ?? current.Username,
                Password = GetString(request.Configuration, "password") ?? KeptPassword(current, GetString(request.Configuration, "url")),
                ClientId = GetString(request.Configuration, "clientId") ?? current.ClientId,
                Qos = GetInt(request.Configuration, "qos") ?? current.Qos,
                TrustAnyCertificate = GetBool(request.Configuration, "trustAnyCertificate") ?? current.TrustAnyCertificate,
                ProtocolVersion = ProtocolOf(request.Configuration) ?? current.ProtocolVersion,
                Enabled = request.Enabled ?? current.Enabled,
                UpdatedAt = DateTimeOffset.UtcNow,
            };
        await EnsureUniqueNameAsync(updated.Name, connectionId, cancellationToken);
        await SaveAndApplyAsync(updated, cancellationToken);
        return ToDriverConnection(updated);
    }

    public async ValueTask DeleteConnectionAsync(string connectionId, CancellationToken cancellationToken)
    {
        if (await State.GetAsync(ConnectionPrefix + connectionId, cancellationToken) is { } entry && DeserializeServer(entry).ManagedBy is { } manager)
            throw new ArgumentException($"This connection is kept by the module {manager}, so it can't be deleted here. Turn that module off to remove it.");
        await State.DeleteAsync(ConnectionPrefix + connectionId, cancellationToken);
        await ApplyConnectionAsync(connectionId, cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<DriverConnection> UpsertManagedConnectionAsync(
        string connectionId, string managedBy, CreateDriverConnection request, CancellationToken cancellationToken)
    {
        var entry = await State.GetAsync(ConnectionPrefix + connectionId, cancellationToken);
        var current = entry is null ? null : DeserializeServer(entry);
        if (current is not null && current.ManagedBy != managedBy)
            throw new InvalidOperationException($"The connection '{connectionId}' belongs to {(current.ManagedBy is { } other ? $"the module {other}" : "an operator")}.");
        var now = DateTimeOffset.UtcNow;
        var server = new MqttServerConfig(
            connectionId,
            request.Name,
            RequireString(request.Configuration, "url"),
            GetString(request.Configuration, "username"),
            GetString(request.Configuration, "password"),
            GetString(request.Configuration, "clientId"),
            GetInt(request.Configuration, "qos") ?? 0,
            // An operator's switch is theirs to keep.
            request.Enabled ?? current?.Enabled ?? true,
            current?.CreatedAt ?? now,
            now,
            current?.ScanTopics)
        {
            ManagedBy = managedBy,
            TrustAnyCertificate = GetBool(request.Configuration, "trustAnyCertificate") ?? false,
            ProtocolVersion = ProtocolOf(request.Configuration) ?? MqttServerConfig.DefaultProtocol,
        };
        await EnsureUniqueNameAsync(server.Name, connectionId, cancellationToken);
        await SaveAndApplyAsync(server, cancellationToken);
        return ToDriverConnection(server);
    }

    /// <inheritdoc />
    public async ValueTask DeleteManagedConnectionAsync(string connectionId, string managedBy, CancellationToken cancellationToken)
    {
        if (await State.GetAsync(ConnectionPrefix + connectionId, cancellationToken) is not { } entry) return;
        if (DeserializeServer(entry).ManagedBy != managedBy)
            throw new InvalidOperationException($"The connection '{connectionId}' isn't managed by {managedBy}.");
        await State.DeleteAsync(ConnectionPrefix + connectionId, cancellationToken);
        await ApplyConnectionAsync(connectionId, cancellationToken);
    }

    private async Task SaveAndApplyAsync(MqttServerConfig server, CancellationToken ct)
    {
        MqttEndpoint.Parse(server.Url);
        await State.PutAsync(ConnectionPrefix + server.Id, JsonSerializer.Serialize(server, JsonOptions), ct);
        await ApplyConnectionAsync(server.Id, ct);
    }

    public async ValueTask<DriverConnectionTestResult> TestConnectionAsync(
        string connectionId,
        CancellationToken cancellationToken)
    {
        var connection = await State.GetAsync(ConnectionPrefix + connectionId, cancellationToken);
        if (connection is null) return new(false, "not-found", "Connection not found.");
        var (success, error, latency) = await MqttLink.TestAsync(DeserializeServer(connection), cancellationToken);
        return success ? new(true, "ok", null, latency) : new(false, "unreachable", error, latency);
    }

    public async ValueTask<IReadOnlyList<DriverLinkedTag>> ListLinkedTagsAsync(
        string connectionId,
        CancellationToken cancellationToken)
    {
        var tags = await Tags.ListOwnedAsync(connectionId, cancellationToken);
        return tags.Select(tag => new DriverLinkedTag(
            tag.Tag.PublicId,
            tag.Tag.Path,
            tag.Tag.DisplayName ?? tag.Tag.Path.Split('.').Last(),
            tag.Tag.Enabled,
            tag.Binding)).ToList();
    }

    public async ValueTask<DriverBrowseResult> BrowseAsync(
        string connectionId,
        DriverBrowseRequest request,
        CancellationToken cancellationToken)
    {
        if (await State.GetAsync(ConnectionPrefix + connectionId, cancellationToken) is null)
            return new("not-found", [], "Connection not found.");
        if (!_links.TryGetValue(connectionId, out var link) || !link.Connected)
            return new("unavailable", [], "The broker is not connected.");

        var scanned = await link.BrowseAsync(cancellationToken);
        return new("ok", scanned.Select(topic => new DriverBrowseItem(
            topic.Topic,
            topic.Topic,
            "signal",
            false,
            null,
            JsonSerializer.SerializeToElement(new { topic = topic.Topic, payloadFormat = "raw" }, JsonOptions),
            new Dictionary<string, string>
            {
                ["value"] = topic.Value,
                ["retained"] = topic.Retained ? "true" : "false",
                ["source"] = "scan",
            })).ToList());
    }

    public async ValueTask<IReadOnlyList<DriverTagProposal>> DiscoverAsync(
        string connectionId,
        DriverDiscoverRequest request,
        CancellationToken cancellationToken)
    {
        if (await State.GetAsync(ConnectionPrefix + connectionId, cancellationToken) is null) return [];
        return request.SourceIds.Select((sourceId, index) => new DriverTagProposal(
            sourceId,
            JoinPath(request.TargetPath, SuggestedName(sourceId, index)),
            "external",
            null,
            JsonSerializer.SerializeToElement(new { topic = sourceId, payloadFormat = "raw" }, JsonOptions)))
            .ToList();
    }

    private async Task<IResult> ListServers(CancellationToken ct)
    {
        var entries = await State.ListAsync(ConnectionPrefix, ct);
        return Results.Ok(entries.Select(DeserializeServer).Select(Redacted));
    }

    private async Task<IResult> GetServer(string id, CancellationToken ct)
    {
        var entry = await State.GetAsync(ConnectionPrefix + id, ct);
        return entry is null
            ? Results.NotFound(Problem("MQTT broker connection not found."))
            : Results.Ok(Redacted(DeserializeServer(entry)));
    }

    private async Task<IResult> CreateServer(CreateServerBody body, CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow;
        var server = new MqttServerConfig(
            Guid.NewGuid().ToString(), body.Name, body.Url, body.Username, body.Password,
            body.ClientId, body.Qos ?? 0, body.Enabled ?? true, now, now);
        if (BrokerUrlProblem(server.Url) is { } badUrl) return badUrl;
        await EnsureUniqueNameAsync(server.Name, null, ct);
        await SaveAndApplyAsync(server, ct);
        return Results.Ok(Redacted(server));
    }

    private async Task<IResult> UpdateServer(string id, UpdateServerBody body, CancellationToken ct)
    {
        var entry = await State.GetAsync(ConnectionPrefix + id, ct);
        if (entry is null) return Results.NotFound(Problem("MQTT broker connection not found."));
        var current = DeserializeServer(entry);
        if (current.ManagedBy is { } manager && (body.Name is not null || body.Url is not null || body.Username is not null || body.Password is not null || body.ClientId is not null || body.Qos is not null))
            return Results.Conflict(new { title = "Managed connection", status = 409, detail = $"This connection is kept by the module {manager}; only switching it off or on is allowed." });
        if (body.Url is not null && BrokerUrlProblem(body.Url) is { } badUrl) return badUrl;
        var updated = current with
        {
            Name = body.Name ?? current.Name,
            Url = body.Url ?? current.Url,
            Username = body.Username ?? current.Username,
            Password = body.Password ?? KeptPassword(current, body.Url),
            ClientId = body.ClientId ?? current.ClientId,
            Qos = body.Qos ?? current.Qos,
            Enabled = body.Enabled ?? current.Enabled,
            UpdatedAt = DateTimeOffset.UtcNow,
        };
        await EnsureUniqueNameAsync(updated.Name, id, ct);
        await SaveAndApplyAsync(updated, ct);
        return Results.Ok(Redacted(updated));
    }

    private async Task<IResult> DeleteServer(string id, CancellationToken ct)
    {
        await DeleteConnectionAsync(id, ct);
        return Results.NoContent();
    }

    private async Task EnsureUniqueNameAsync(string name, string? exceptId, CancellationToken ct)
    {
        var entries = await State.ListAsync(ConnectionPrefix, ct);
        if (entries.Select(DeserializeServer).Any(x => x.Id != exceptId &&
                string.Equals(x.Name, name, StringComparison.OrdinalIgnoreCase)))
            throw new ArgumentException($"An MQTT broker connection named '{name}' already exists.");
    }

    private static MqttServerConfig DeserializeServer(ModuleStateEntry entry) =>
        JsonSerializer.Deserialize<MqttServerConfig>(entry.Json, JsonOptions)
        ?? throw new InvalidOperationException($"Invalid connection state at '{entry.Key}'.");

    /// <summary>A saved password is only ever sent back to the host it was entered for.</summary>
    private static string? KeptPassword(MqttServerConfig current, string? newUrl) =>
        newUrl is null || string.Equals(MqttEndpoint.Parse(newUrl).Host, MqttEndpoint.Parse(current.Url).Host, StringComparison.OrdinalIgnoreCase)
            ? current.Password
            : null;

    private static MqttServerConfig Redacted(MqttServerConfig server) => server with { Password = null };

    private static DriverConnection ToDriverConnection(MqttServerConfig server) => new(
        server.Id,
        server.Name,
        server.Enabled,
        JsonSerializer.SerializeToElement(new
        {
            url = server.Url,
            username = server.Username,
            clientId = server.ClientId,
            qos = server.Qos,
            trustAnyCertificate = server.TrustAnyCertificate,
            protocolVersion = server.ProtocolVersion,
            managedBy = server.ManagedBy,
        }, JsonOptions),
        server.CreatedAt,
        server.UpdatedAt);

    private static string RequireString(JsonElement configuration, string key) =>
        GetString(configuration, key) is { Length: > 0 } value
            ? value
            : throw new ArgumentException($"Connection configuration field '{key}' is required.");

    private static string? GetString(JsonElement? configuration, string key) =>
        configuration is { ValueKind: JsonValueKind.Object } value
        && value.TryGetProperty(key, out var property)
        && property.ValueKind == JsonValueKind.String
            ? property.GetString()
            : null;

    /// <summary>The MQTT version a connection asks for, when it names one this driver speaks.</summary>
    private static string? ProtocolOf(JsonElement? configuration) =>
        GetString(configuration, "protocolVersion") is { } version && MqttServerConfig.Protocols.Contains(version) ? version : null;

    private static bool? GetBool(JsonElement? configuration, string key)
    {
        if (configuration is not { ValueKind: JsonValueKind.Object } value
            || !value.TryGetProperty(key, out var property)) return null;
        return property.ValueKind switch
        {
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.String when bool.TryParse(property.GetString(), out var parsed) => parsed,
            _ => null,
        };
    }

    private static int? GetInt(JsonElement? configuration, string key)
    {
        if (configuration is not { ValueKind: JsonValueKind.Object } value
            || !value.TryGetProperty(key, out var property)) return null;
        if (property.ValueKind == JsonValueKind.Number && property.TryGetInt32(out var number)) return number;
        return property.ValueKind == JsonValueKind.String
            && int.TryParse(property.GetString(), out number)
                ? number
                : null;
    }

    private static string SuggestedName(string sourceId, int index)
    {
        var candidate = sourceId.Split('/', StringSplitOptions.RemoveEmptyEntries).LastOrDefault()
            ?? $"Signal{index + 1}";
        var safe = new string(candidate.Select(character => char.IsLetterOrDigit(character) ? character : '_').ToArray()).Trim('_');
        return string.IsNullOrEmpty(safe) ? $"Signal{index + 1}" : safe;
    }

    private static string JoinPath(string? parent, string leaf) =>
        string.IsNullOrWhiteSpace(parent) ? leaf : $"{parent}.{leaf}";

    private IModuleStateStore State => _state
        ?? throw new InvalidOperationException("The MQTT module has not started.");

    private ITagRuntime Tags => _tags
        ?? throw new InvalidOperationException("The MQTT module has not started.");

    /// <summary>A 400 saying what is wrong with a broker URL a person typed, or null when it can be used.</summary>
    private static IResult? BrokerUrlProblem(string? url)
    {
        try
        {
            MqttEndpoint.Parse(url ?? "");
            return null;
        }
        catch (ArgumentException exception)
        {
            return Results.BadRequest(new { title = "Invalid broker URL", status = 400, detail = exception.Message });
        }
    }

    private static object Problem(string detail) => new { title = "Not found", status = 404, detail };

    private async Task<IResult> GetTags(string id, CancellationToken ct)
    {
        var tags = await Tags.ListOwnedAsync(id, ct);
        return Results.Ok(tags.Select(tag => new
        {
            tagId = tag.Tag.PublicId,
            tagPath = tag.Tag.Path,
            tagName = tag.Tag.DisplayName,
            parentPath = ParentOf(tag.Tag.Path),
            enabled = tag.Tag.Enabled,
            topic = GetString(tag.Binding, "topic"),
            payloadFormat = GetString(tag.Binding, "payloadFormat"),
            isUdtMember = false,
            udtInstancePath = (string?)null,
        }));
    }

    private static string? ParentOf(string path) =>
        path.Contains('.') ? path[..path.LastIndexOf('.')] : null;

    private static string? GetString(JsonElement binding, string key) => BindingString(binding, key);

    internal static string? BindingString(JsonElement binding, string key) =>
        binding.ValueKind == JsonValueKind.Object
        && binding.TryGetProperty(key, out var value)
        && value.ValueKind == JsonValueKind.String
            ? value.GetString()
            : null;

    private async Task<IResult> BrowseTopics(string id, CancellationToken ct)
    {
        var result = await BrowseAsync(id, new DriverBrowseRequest(), ct);
        return Results.Ok(result.Items.Select(item => new
        {
            topic = item.Id,
            value = item.Metadata?["value"] ?? "",
            retained = item.Metadata?["retained"] == "true",
            source = item.Metadata?["source"] ?? "scan",
        }));
    }

    private async Task<IResult> SetScanTopics(string id, SetScanTopicsBody body, CancellationToken ct)
    {
        var entry = await State.GetAsync(ConnectionPrefix + id, ct);
        if (entry is null) return Results.NotFound(Problem("MQTT broker connection not found."));
        if (body.Topics?.FirstOrDefault(topic => !MqttTopics.IsValidFilter(topic)) is { } invalid)
            return Results.BadRequest(new { title = "Invalid topic", status = 400, detail = $"'{invalid}' is not a valid MQTT topic." });
        await SaveAndApplyAsync(DeserializeServer(entry) with { ScanTopics = body.Topics }, ct);
        return Results.Ok();
    }

    private sealed record SetScanTopicsBody(List<string>? Topics);

    private sealed record CreateServerBody(
        string Name, string Url, string? Username, string? Password,
        string? ClientId, int? Qos, bool? Enabled);

    private sealed record UpdateServerBody(
        string? Name, string? Url, string? Username, string? Password,
        string? ClientId, int? Qos, bool? Enabled);

    /// <summary>Every saved connection, switched off ones too, as the gateway's [system]connection tags show them.</summary>
    public async ValueTask<IReadOnlyList<DriverConnectionState>> GetConnectionStatesAsync(CancellationToken cancellationToken)
    {
        var entries = await State.ListAsync(ConnectionPrefix, cancellationToken);
        return entries.Select(DeserializeServer).Select(config =>
        {
            _links.TryGetValue(config.Id, out var link);
            return new DriverConnectionState(
                config.Id, config.Name, WithoutCredentials(config.Url), config.Enabled,
                link?.Connected ?? false, link?.TagCount ?? 0, link?.LastError,
                link is null ? null : new Dictionary<string, ScadexValue>(link.Meter.Details(link.BoundTagIds, withMessages: true))
                {
                    ["topics"] = ScadexValue.From((long)link.TopicCount),
                    ["lastMessage"] = ScadexValue.From(link.LastMessageAt?.ToString("O") ?? ""),
                    ["dropped"] = ScadexValue.From(link.DroppedSamples),
                });
        }).ToList();
    }

    /// <summary>An address as shown to anyone who can read tags: a user or password typed into it is left out.</summary>
    private static string WithoutCredentials(string url) =>
        Uri.TryCreate(url, UriKind.Absolute, out var uri) && !string.IsNullOrEmpty(uri.UserInfo)
            ? new UriBuilder(uri) { UserName = "", Password = "" }.Uri.ToString()
            : url;

    private object GetStatus() => new
    {
        moduleId = Manifest.Id,
        running = _startedAt is not null,
        transportEnabled = true,
        startedAt = _startedAt,
        connections = _links.Select(link => new
        {
            id = link.Key,
            connected = link.Value.Connected,
            state = link.Value.State.Wire(),
            stateChangedAt = link.Value.StateChangedAt,
            tagCount = link.Value.TagCount,
            topicCount = link.Value.TopicCount,
            droppedSamples = link.Value.DroppedSamples,
            lastMessageAt = link.Value.LastMessageAt,
            error = link.Value.LastError,
        }),
    };
}

internal sealed record MqttServerConfig(
    string Id, string Name, string Url, string? Username, string? Password,
    string? ClientId, int Qos, bool Enabled,
    DateTimeOffset CreatedAt, DateTimeOffset UpdatedAt,
    IReadOnlyList<string>? ScanTopics = null)
{
    /// <summary>The module that keeps this connection (and with it the URL, credentials and TLS choice), or null for an operator's own.</summary>
    public string? ManagedBy { get; init; }

    /// <summary>Connect over TLS without checking the broker's certificate, for a self-signed one.</summary>
    public bool TrustAnyCertificate { get; init; }

    public const string DefaultProtocol = "5.0";
    public static readonly string[] Protocols = ["5.0", "3.1.1"];

    /// <summary>The MQTT version to speak: 5.0, or 3.1.1 for brokers (NATS among them) that have nothing newer.</summary>
    public string ProtocolVersion { get; init; } = DefaultProtocol;

    public bool SameConnectionAs(MqttServerConfig other) =>
        Url == other.Url && Username == other.Username && Password == other.Password
        && ClientId == other.ClientId && Qos == other.Qos && TrustAnyCertificate == other.TrustAnyCertificate && ProtocolVersion == other.ProtocolVersion
        && (ScanTopics ?? []).SequenceEqual(other.ScanTopics ?? []);
}
