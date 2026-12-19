using System.Text.Json;
using Microsoft.Extensions.Logging;
using Scadex.Sdk.Drivers;
using Scadex.Sdk.Modules;
using Scadex.Sdk.Tags;
using static Scadex.Modules.Mqtt.Tests.MqttTestHelpers;

namespace Scadex.Modules.Mqtt.Tests;

/// <summary>The module as the gateway drives it: connections kept in its state, the routes it maps, and the links it runs to a broker in this process.</summary>
public sealed class MqttModuleTests : IAsyncLifetime
{
    private const string Secret = "broker-password-that-must-not-leak";
    private readonly string _directory = Directory.CreateTempSubdirectory("scadex-mqtt-").FullName;
    private readonly FakeMqttContext _context;
    private readonly MqttModule _module = new();
    private readonly FakeMqttBroker _broker = new();
    private readonly List<IAsyncDisposable> _disposables = [];
    private RecordingRoutes? _routes;

    public MqttModuleTests() => _context = new FakeMqttContext(_directory);

    public async Task InitializeAsync() => await _module.StartAsync(_context, default);

    public async Task DisposeAsync()
    {
        try { await _module.StopAsync(default); } catch (Exception) { }
        foreach (var disposable in _disposables) await disposable.DisposeAsync();
        await _broker.DisposeAsync();
        try { Directory.Delete(_directory, recursive: true); } catch (IOException) { }
    }

    private RecordingRoutes Routes
    {
        get
        {
            if (_routes is null)
            {
                _routes = new RecordingRoutes();
                _module.MapEndpoints(_routes);
            }
            return _routes;
        }
    }

    private static Dictionary<string, object?> Settings(string url, string? username = null, string? password = null, string? clientId = null,
        object? qos = null, object? trustAnyCertificate = null, string? protocolVersion = "3.1.1")
    {
        var configuration = new Dictionary<string, object?> { ["url"] = url };
        if (username is not null) configuration["username"] = username;
        if (password is not null) configuration["password"] = password;
        if (clientId is not null) configuration["clientId"] = clientId;
        if (qos is not null) configuration["qos"] = qos;
        if (trustAnyCertificate is not null) configuration["trustAnyCertificate"] = trustAnyCertificate;
        if (protocolVersion is not null) configuration["protocolVersion"] = protocolVersion;
        return configuration;
    }

    private async Task<DriverConnection> CreateAsync(string name = "Plant broker", Dictionary<string, object?>? configuration = null, bool? enabled = null) =>
        await _module.CreateConnectionAsync(new CreateDriverConnection(name, enabled, Json(configuration ?? Settings(_broker.Url))), default);

    private async Task<DriverConnection> CreateConnectedAsync(string name = "Plant broker", Dictionary<string, object?>? configuration = null)
    {
        var connection = await CreateAsync(name, configuration);
        Assert.True(await UntilAsync(() => Status(connection.Id).GetProperty("state").GetString() == "connected"), "the connection did not come up");
        return connection;
    }

    /// <summary>A tag of a connection that the module made (its id is not known until it is made), with the module told of it.</summary>
    private async Task<string> AddTagAsync(DriverConnection connection, string name, string topic, string? format = null)
    {
        var id = _context.FakeTags.Add(name, topic, format, instanceId: connection.Id);
        await _module.BindingsChangedAsync([connection.Id], default);
        return id;
    }

    private JsonElement Status(string id)
    {
        var status = Routes.CallAsync("GET", "/status").GetAwaiter().GetResult().Body;
        return status.GetProperty("connections").EnumerateArray().Single(connection => connection.GetProperty("id").GetString() == id);
    }

    private async Task<MqttServerConfig> StoredAsync(string id) =>
        JsonSerializer.Deserialize<MqttServerConfig>((await _context.FakeState.GetAsync("connections/" + id))!.Json, JsonSerializerOptions.Web)!;

    private ModuleOwnedTag Owned(string path, object binding, string? instanceId) =>
        new(new TagMetadata(1, "tag-1", path, "external", true, null, null, null, null), instanceId, Json(binding));

    private static string Moves(LevelLogger log) => string.Join("\n", log.Moves().Select(move => move.Message));

    // ---- what the module says it is ----

    [Fact]
    public void The_module_is_the_mqtt_driver_and_offers_what_a_driver_offers()
    {
        var manifest = _module.Manifest;

        Assert.Equal("io.scadex.driver.mqtt", manifest.Id);
        Assert.Equal(ScadexModuleKind.Driver, manifest.Kind);
        Assert.Equal("mqtt", manifest.Technology);
        Assert.False(manifest.RequiresLicense);
        Assert.Equivalent(
            new[] { "api", DriverCapabilities.Connections, DriverCapabilities.TestConnection, DriverCapabilities.Browse, DriverCapabilities.Discover, DriverCapabilities.Read, DriverCapabilities.Write, DriverCapabilities.Subscribe },
            manifest.Capabilities);
    }

    [Fact]
    public void The_manifest_asks_for_a_contract_that_has_what_the_driver_implements()
    {
        // module.json is what a gateway reads before it loads any of the module's code. A driver whose connections another
        // module can keep (IDriverManagedConnections) can't be loaded by a gateway older than contract 1.5.
        Assert.IsAssignableFrom<IDriverManagedConnections>(_module);
        using var manifest = JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "module.json")));
        Assert.True(Version.Parse(manifest.RootElement.GetProperty("sdkVersion").GetString()!) >= new Version(1, 5));
    }

    [Fact]
    public void The_connection_form_asks_for_the_address_and_keeps_the_password_secret()
    {
        var fields = _module.Driver.ConnectionFields.ToDictionary(field => field.Key);

        Assert.Equal(["url", "username", "password", "clientId", "protocolVersion", "trustAnyCertificate", "qos"], _module.Driver.ConnectionFields.Select(field => field.Key));
        Assert.True(fields["url"].Required);
        Assert.Equal(DriverConfigurationFieldType.Secret, fields["password"].Type);
        Assert.Equal("5.0", fields["protocolVersion"].DefaultValue);
        Assert.Equal(["5.0", "3.1.1"], fields["protocolVersion"].Options!.Select(option => option.Value));
        Assert.Equal("0", fields["qos"].DefaultValue);
        Assert.Equal(["0", "1", "2"], fields["qos"].Options!.Select(option => option.Value));
        Assert.Equal(DriverConfigurationFieldType.Boolean, fields["trustAnyCertificate"].Type);
        Assert.All(_module.Driver.ConnectionFields.Where(field => field.Key != "url"), field => Assert.False(field.Required));
    }

    [Fact]
    public void Every_route_of_the_module_is_mapped()
    {
        Assert.Equal(
            [
                ("GET", "/servers"), ("GET", "/servers/{id}"), ("POST", "/servers"), ("PUT", "/servers/{id}"), ("DELETE", "/servers/{id}"),
                ("GET", "/status"), ("GET", "/servers/{id}/tags"), ("GET", "/servers/{id}/browse"), ("PUT", "/servers/{id}/browse"),
            ],
            Routes.Routes.Select(route => (route.Method, route.Pattern)));
    }

    [Fact]
    public void The_standard_driver_routes_are_mapped_next_to_the_modules_own()
    {
        Scadex.Sdk.AspNetCore.Modules.DriverModuleEndpointExtensions.MapStandardDriverEndpoints(Routes, _module);

        Assert.True(Routes.Has("GET", "/connections"));
        Assert.True(Routes.Has("POST", "/connections"));
        Assert.True(Routes.Has("POST", "/connections/{connectionId}/test"));
        Assert.True(Routes.Has("POST", "/connections/{connectionId}/browse"));
        Assert.True(Routes.Has("POST", "/connections/{connectionId}/discover"));
    }

    // ---- starting and stopping ----

    [Fact]
    public async Task A_connection_that_is_stored_and_switched_on_comes_up_when_the_module_starts()
    {
        var context = new FakeMqttContext(_directory);
        await context.FakeState.PutAsync("connections/c1", JsonSerializer.Serialize(Config(_broker.Url, name: "Stored"), JsonSerializerOptions.Web));
        await context.FakeState.PutAsync("connections/c2", JsonSerializer.Serialize(Config(_broker.Url, name: "Off") with { Id = "c2", Enabled = false }, JsonSerializerOptions.Web));
        var module = new MqttModule();

        await module.StartAsync(context, default);

        Assert.True(await UntilAsync(() => _broker.Connections.Count == 1));
        Assert.Equal("scadex-c1", _broker.Connections[0].ClientId);
        var states = await module.GetConnectionStatesAsync(default);
        Assert.Equal(["Off", "Stored"], states.Select(state => state.Name).Order());
        await module.StopAsync(default);
        Assert.True(await UntilAsync(() => _broker.ClientCount == 0));
    }

    [Fact]
    public async Task A_stored_connection_nobody_can_read_is_logged_and_does_not_stop_the_others_starting()
    {
        var context = new FakeMqttContext(_directory);
        await context.FakeState.PutAsync("connections/a-garbage", "this is not json");
        await context.FakeState.PutAsync("connections/b-null", "null");
        await context.FakeState.PutAsync("connections/c1", JsonSerializer.Serialize(Config(_broker.Url), JsonSerializerOptions.Web));
        var module = new MqttModule();

        await module.StartAsync(context, default);

        Assert.True(await UntilAsync(() => _broker.Connections.Count == 1));
        var errors = context.Log.All().Where(entry => entry.Level == LogLevel.Error).Select(entry => entry.Message).ToList();
        Assert.Contains("Could not start MQTT connection connections/a-garbage", errors);
        Assert.Contains("Could not start MQTT connection connections/b-null", errors);
        await module.StopAsync(default);
    }

    [Fact]
    public async Task Stopping_the_module_closes_every_link_and_leaves_it_unable_to_work_until_it_is_started_again()
    {
        var first = await CreateConnectedAsync("First");
        await CreateConnectedAsync("Second");
        Assert.Equal(2, _broker.ClientCount);

        await _module.StopAsync(default);

        Assert.True(await UntilAsync(() => _broker.ClientCount == 0));
        Assert.Contains("connected -> stopped", Moves(_context.Log));
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(async () => await _module.ListConnectionsAsync(default));
        Assert.Equal("The MQTT module has not started.", refused.Message);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await _module.GetConnectionAsync(first.Id, default));
        Assert.False((await Routes.CallAsync("GET", "/status")).Body.GetProperty("running").GetBoolean());
    }

    [Fact]
    public async Task A_stopped_module_starts_again_with_the_connections_it_kept()
    {
        var connection = await CreateConnectedAsync();
        await _module.StopAsync(default);
        Assert.True(await UntilAsync(() => _broker.ClientCount == 0));

        await _module.StartAsync(_context, default);

        Assert.True(await UntilAsync(() => _broker.Connections.Count == 2 && _broker.ClientCount == 1));
        Assert.Equal(connection.Id, Assert.Single(await _module.ListConnectionsAsync(default)).Id);
        Assert.True((await Routes.CallAsync("GET", "/status")).Body.GetProperty("running").GetBoolean());
    }

    // ---- creating ----

    [Fact]
    public async Task A_new_connection_is_returned_without_its_password_and_keeps_it_for_the_link()
    {
        var created = await CreateAsync("Plant broker", Settings("mqtt://127.0.0.1:1", username: "operator", password: Secret, clientId: "gateway",
            qos: "1", trustAnyCertificate: "true", protocolVersion: "3.1.1"), enabled: false);

        Assert.Equal("Plant broker", created.Name);
        Assert.False(created.Enabled);
        Assert.True(Guid.TryParse(created.Id, out _));
        Assert.Equal(created.CreatedAt, created.UpdatedAt);
        var configuration = created.Configuration;
        Assert.Equal("mqtt://127.0.0.1:1", configuration.GetProperty("url").GetString());
        Assert.Equal("operator", configuration.GetProperty("username").GetString());
        Assert.Equal("gateway", configuration.GetProperty("clientId").GetString());
        Assert.Equal(1, configuration.GetProperty("qos").GetInt32());
        Assert.True(configuration.GetProperty("trustAnyCertificate").GetBoolean());
        Assert.Equal("3.1.1", configuration.GetProperty("protocolVersion").GetString());
        Assert.Equal(JsonValueKind.Null, configuration.GetProperty("managedBy").ValueKind);
        Assert.False(configuration.TryGetProperty("password", out _));
        Assert.DoesNotContain(Secret, created.Configuration.GetRawText());
        Assert.Equal(Secret, (await StoredAsync(created.Id)).Password);
    }

    [Fact]
    public async Task A_connection_asked_for_with_only_an_address_gets_the_defaults()
    {
        var created = await CreateAsync(configuration: Settings("mqtt://broker", protocolVersion: null), enabled: false);

        Assert.Equal(0, created.Configuration.GetProperty("qos").GetInt32());
        Assert.Equal("5.0", created.Configuration.GetProperty("protocolVersion").GetString());
        Assert.False(created.Configuration.GetProperty("trustAnyCertificate").GetBoolean());
        Assert.Equal(JsonValueKind.Null, created.Configuration.GetProperty("username").ValueKind);
        Assert.Equal(JsonValueKind.Null, created.Configuration.GetProperty("clientId").ValueKind);
    }

    [Fact]
    public async Task A_connection_is_switched_on_unless_it_is_asked_not_to_be()
    {
        Assert.True((await CreateAsync("a", Settings("mqtt://127.0.0.1:1"))).Enabled);
        Assert.True((await CreateAsync("b", Settings("mqtt://127.0.0.1:1"), enabled: true)).Enabled);
        Assert.False((await CreateAsync("c", Settings("mqtt://127.0.0.1:1"), enabled: false)).Enabled);
    }

    [Theory]
    [InlineData("5.0", "5.0")]
    [InlineData("3.1.1", "3.1.1")]
    [InlineData("3.1", "5.0")]
    [InlineData("9.9", "5.0")]
    [InlineData("", "5.0")]
    public async Task A_version_of_mqtt_the_driver_does_not_speak_is_the_default_one(string asked, string kept)
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1", protocolVersion: asked), enabled: false);

        Assert.Equal(kept, created.Configuration.GetProperty("protocolVersion").GetString());
    }

    [Theory]
    [InlineData("true", true)]
    [InlineData("True", true)]
    [InlineData("false", false)]
    [InlineData("yes", false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(1, false)]
    public async Task Trusting_any_certificate_is_read_from_a_boolean_or_the_text_of_one(object asked, bool trusted)
    {
        var created = await CreateAsync(configuration: Settings("mqtts://127.0.0.1:1", trustAnyCertificate: asked), enabled: false);

        Assert.Equal(trusted, created.Configuration.GetProperty("trustAnyCertificate").GetBoolean());
    }

    [Theory]
    [InlineData(2, 2)]
    [InlineData("2", 2)]
    [InlineData("x", 0)]
    [InlineData(1.5, 0)]
    public async Task A_quality_of_service_is_read_from_a_number_or_the_text_of_one(object asked, int expected)
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1", qos: asked), enabled: false);

        Assert.Equal(expected, created.Configuration.GetProperty("qos").GetInt32());
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public async Task A_connection_needs_an_address(string? url)
    {
        var configuration = url is null ? new Dictionary<string, object?> { ["username"] = "op" } : Settings(url);

        var refused = await Assert.ThrowsAsync<ArgumentException>(() => CreateAsync(configuration: configuration));

        Assert.Equal("Connection configuration field 'url' is required.", refused.Message);
        Assert.Empty(_context.FakeState.Keys);
    }

    [Theory]
    [InlineData("broker:1883")]
    [InlineData("http://broker")]
    [InlineData("mqtt://operator:" + Secret + "@broker:1883")]
    public async Task An_address_that_is_not_a_broker_is_refused_before_anything_is_kept(string url)
    {
        var refused = await Assert.ThrowsAsync<ArgumentException>(() => CreateAsync(configuration: Settings(url)));

        Assert.DoesNotContain(Secret, refused.Message);
        Assert.Empty(_context.FakeState.Keys);
        Assert.Empty(await _module.ListConnectionsAsync(default));
    }

    [Fact]
    public async Task Two_connections_cannot_have_the_same_name_whatever_its_case()
    {
        await CreateAsync("Plant broker", Settings("mqtt://127.0.0.1:1"), enabled: false);

        var refused = await Assert.ThrowsAsync<ArgumentException>(() => CreateAsync("PLANT BROKER", Settings("mqtt://127.0.0.1:2"), enabled: false));

        Assert.Equal("An MQTT broker connection named 'PLANT BROKER' already exists.", refused.Message);
        Assert.Single(await _module.ListConnectionsAsync(default));
    }

    // ---- reading ----

    [Fact]
    public async Task Connections_are_listed_and_read_back_one_by_one_and_an_unknown_one_is_nothing()
    {
        var a = await CreateAsync("A", Settings("mqtt://127.0.0.1:1"), enabled: false);
        var b = await CreateAsync("B", Settings("mqtt://127.0.0.1:2"), enabled: false);

        Assert.Equal(["A", "B"], (await _module.ListConnectionsAsync(default)).Select(connection => connection.Name).Order());
        Assert.Equal(b.Id, (await _module.GetConnectionAsync(b.Id, default))!.Id);
        Assert.Equal("mqtt://127.0.0.1:1", (await _module.GetConnectionAsync(a.Id, default))!.Configuration.GetProperty("url").GetString());
        Assert.Null(await _module.GetConnectionAsync("nope", default));
    }

    // ---- changing ----

    [Fact]
    public async Task An_update_changes_only_what_it_names()
    {
        var created = await CreateAsync("Plant broker", Settings("mqtt://127.0.0.1:1", username: "operator", password: Secret, clientId: "gateway", qos: 1, protocolVersion: "3.1.1"), enabled: false);

        var updated = await _module.UpdateConnectionAsync(created.Id, new UpdateDriverConnection("Renamed", null, null), default);

        Assert.Equal("Renamed", updated!.Name);
        Assert.False(updated.Enabled);
        Assert.Equal(created.CreatedAt, updated.CreatedAt);
        Assert.True(updated.UpdatedAt >= created.UpdatedAt);
        var stored = await StoredAsync(created.Id);
        Assert.Equal(("mqtt://127.0.0.1:1", "operator", Secret, "gateway", 1, "3.1.1"), (stored.Url, stored.Username, stored.Password, stored.ClientId, stored.Qos, stored.ProtocolVersion));
        Assert.Null(await _module.UpdateConnectionAsync("nope", new UpdateDriverConnection("x", null, null), default));
    }

    [Fact]
    public async Task An_update_can_change_every_setting_of_the_connection()
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1", username: "operator", password: Secret, qos: 0), enabled: false);

        await _module.UpdateConnectionAsync(created.Id, new UpdateDriverConnection(null, true, Json(new
        {
            url = "mqtts://127.0.0.1:2", username = "other", password = "new-password", clientId = "gw", qos = 2, trustAnyCertificate = true, protocolVersion = "5.0",
        })), default);
        await _module.UpdateConnectionAsync(created.Id, new UpdateDriverConnection(null, false, null), default);

        var stored = await StoredAsync(created.Id);
        Assert.Equal(("mqtts://127.0.0.1:2", "other", "new-password", "gw", 2, true, "5.0", false),
            (stored.Url, stored.Username, stored.Password, stored.ClientId, stored.Qos, stored.TrustAnyCertificate, stored.ProtocolVersion, stored.Enabled));
    }

    [Fact]
    public async Task A_saved_password_stays_while_the_host_is_the_same_and_is_forgotten_when_the_host_changes()
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1883", username: "operator", password: Secret), enabled: false);

        await _module.UpdateConnectionAsync(created.Id, new UpdateDriverConnection(null, null, Json(new { url = "mqtt://127.0.0.1:1884" })), default);
        Assert.Equal(Secret, (await StoredAsync(created.Id)).Password);
        await _module.UpdateConnectionAsync(created.Id, new UpdateDriverConnection(null, null, Json(new { url = "mqtts://127.0.0.1" })), default);
        Assert.Equal(Secret, (await StoredAsync(created.Id)).Password);

        // The same name in another case is the same host.
        await _module.UpdateConnectionAsync(created.Id, new UpdateDriverConnection(null, null, Json(new { url = "mqtt://LOCALHOST:1883" })), default);
        Assert.Null((await StoredAsync(created.Id)).Password);
        Assert.Equal("operator", (await StoredAsync(created.Id)).Username);
    }

    [Fact]
    public async Task A_password_that_is_sent_with_a_new_address_is_the_one_kept()
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1883", password: Secret), enabled: false);

        await _module.UpdateConnectionAsync(created.Id, new UpdateDriverConnection(null, null, Json(new { url = "mqtt://elsewhere:1883", password = "for-elsewhere" })), default);

        Assert.Equal("for-elsewhere", (await StoredAsync(created.Id)).Password);
    }

    [Fact]
    public async Task An_update_to_an_address_that_is_not_a_broker_changes_nothing()
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1883", password: Secret), enabled: false);

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await _module.UpdateConnectionAsync(created.Id, new UpdateDriverConnection(null, null, Json(new { url = "ftp://elsewhere" })), default));

        var stored = await StoredAsync(created.Id);
        Assert.Equal(("mqtt://127.0.0.1:1883", Secret), (stored.Url, stored.Password));
    }

    [Fact]
    public async Task An_update_cannot_give_a_connection_the_name_of_another()
    {
        await CreateAsync("A", Settings("mqtt://127.0.0.1:1"), enabled: false);
        var b = await CreateAsync("B", Settings("mqtt://127.0.0.1:2"), enabled: false);

        await Assert.ThrowsAsync<ArgumentException>(async () => await _module.UpdateConnectionAsync(b.Id, new UpdateDriverConnection("a", null, null), default));
        // Keeping its own name, in another case, is not a clash.
        Assert.Equal("b", (await _module.UpdateConnectionAsync(b.Id, new UpdateDriverConnection("b", null, null), default))!.Name);
    }

    [Fact]
    public async Task Renaming_a_connection_leaves_its_link_alone_and_changing_where_it_connects_replaces_it()
    {
        var connection = await CreateConnectedAsync();
        await using var other = new FakeMqttBroker();

        await _module.UpdateConnectionAsync(connection.Id, new UpdateDriverConnection("Renamed", null, null), default);
        Assert.DoesNotContain("stopped", Moves(_context.Log));
        Assert.Single(_broker.Connections);

        await _module.UpdateConnectionAsync(connection.Id, new UpdateDriverConnection(null, null, Json(new { url = other.Url })), default);
        Assert.Contains("connected -> stopped", Moves(_context.Log));
        Assert.True(await UntilAsync(() => other.Connections.Count == 1 && _broker.ClientCount == 0));
    }

    [Fact]
    public async Task Switching_a_connection_off_stops_its_link_marks_its_tags_bad_and_switching_it_on_connects_again()
    {
        var connection = await CreateConnectedAsync();
        var tag = await AddTagAsync(connection, "temp", "plant/temp", "number");
        Assert.True(await UntilAsync(() => _broker.ActiveFilters().Contains("plant/temp")));
        await _broker.PublishAsync("plant/temp", "20");
        Assert.True(await UntilAsync(() => _context.FakeTags.Latest(tag) is { Quality.Code: ScadexQualityCode.Good }));

        await _module.UpdateConnectionAsync(connection.Id, new UpdateDriverConnection(null, false, null), default);

        Assert.Contains("connected -> stopped", Moves(_context.Log));
        Assert.True(await UntilAsync(() => _broker.ClientCount == 0));
        Assert.True(await UntilAsync(() => _context.FakeTags.Latest(tag) is { Quality: { Code: ScadexQualityCode.Bad, Detail: "The connection is disabled." } }));
        // The last value stays, though it can no longer be trusted.
        Assert.Equal(20d, _context.FakeTags.Latest(tag)!.Value.Value);
        Assert.False((await _module.GetConnectionAsync(connection.Id, default))!.Enabled);

        await _module.UpdateConnectionAsync(connection.Id, new UpdateDriverConnection(null, true, null), default);
        Assert.True(await UntilAsync(() => _broker.Connections.Count == 2 && _broker.ClientCount == 1));
    }

    // ---- deleting ----

    [Fact]
    public async Task Deleting_a_connection_forgets_it_stops_its_link_and_marks_its_tags_bad()
    {
        var connection = await CreateConnectedAsync();
        var tag = await AddTagAsync(connection, "temp", "plant/temp", "number");
        Assert.True(await UntilAsync(() => _broker.ActiveFilters().Contains("plant/temp")));
        await _broker.PublishAsync("plant/temp", "20");
        Assert.True(await UntilAsync(() => _context.FakeTags.Latest(tag) is { Quality.Code: ScadexQualityCode.Good }));

        await _module.DeleteConnectionAsync(connection.Id, default);

        Assert.Null(await _module.GetConnectionAsync(connection.Id, default));
        Assert.Empty(_context.FakeState.Keys);
        Assert.True(await UntilAsync(() => _broker.ClientCount == 0));
        Assert.True(await UntilAsync(() => _context.FakeTags.Latest(tag) is { Quality: { Code: ScadexQualityCode.Bad, Detail: "The connection was deleted." } }));
        Assert.Empty((await Routes.CallAsync("GET", "/status")).Body.GetProperty("connections").EnumerateArray());
    }

    [Fact]
    public async Task Deleting_a_connection_that_is_not_there_is_not_an_error()
    {
        await _module.DeleteConnectionAsync("nope", default);

        Assert.Empty(await _module.ListConnectionsAsync(default));
    }

    // ---- connections another module keeps ----

    private static CreateDriverConnection Managed(string name, string url, bool? enabled = null) =>
        new(name, enabled, Json(new { url, username = "scadex-gateway", password = Secret, protocolVersion = "3.1.1", trustAnyCertificate = true }));

    [Fact]
    public async Task A_connection_another_module_keeps_has_the_id_it_chose_and_says_who_keeps_it()
    {
        var kept = await _module.UpsertManagedConnectionAsync("scadex-broker", "io.scadex.broker.mqtt", Managed("Scadex broker", "mqtt://127.0.0.1:1"), default);

        Assert.Equal("scadex-broker", kept.Id);
        Assert.Equal("io.scadex.broker.mqtt", kept.Configuration.GetProperty("managedBy").GetString());
        Assert.True(kept.Configuration.GetProperty("trustAnyCertificate").GetBoolean());
        Assert.False(kept.Configuration.TryGetProperty("password", out _));
        Assert.Equal(Secret, (await StoredAsync("scadex-broker")).Password);
    }

    [Fact]
    public async Task A_manager_that_keeps_a_connection_again_brings_it_in_line_and_leaves_the_operators_switch_alone()
    {
        var first = await _module.UpsertManagedConnectionAsync("scadex-broker", "io.scadex.broker.mqtt", Managed("Scadex broker", "mqtt://127.0.0.1:1", enabled: true), default);
        await _module.UpdateConnectionAsync("scadex-broker", new UpdateDriverConnection(null, false, null), default);
        await Routes.CallAsync("PUT", "/servers/{id}/browse", new { topics = new[] { "plant/#" } }, ("id", "scadex-broker"));

        var again = await _module.UpsertManagedConnectionAsync("scadex-broker", "io.scadex.broker.mqtt", Managed("Scadex broker", "mqtt://127.0.0.1:2"), default);

        Assert.Equal("mqtt://127.0.0.1:2", again.Configuration.GetProperty("url").GetString());
        Assert.False(again.Enabled);
        Assert.Equal(first.CreatedAt, again.CreatedAt);
        Assert.Equal(["plant/#"], (await StoredAsync("scadex-broker")).ScanTopics);
        Assert.Single(await _module.ListConnectionsAsync(default));
    }

    [Fact]
    public async Task A_connection_kept_by_a_module_can_only_be_switched_off_and_on_by_hand()
    {
        await _module.UpsertManagedConnectionAsync("scadex-broker", "io.scadex.broker.mqtt", Managed("Scadex broker", "mqtt://127.0.0.1:1", enabled: false), default);

        var updated = await _module.UpdateConnectionAsync("scadex-broker", new UpdateDriverConnection("Renamed", false, Json(new { url = "mqtt://elsewhere:1883", username = "intruder" })), default);

        Assert.Equal("Scadex broker", updated!.Name);
        Assert.Equal("mqtt://127.0.0.1:1", updated.Configuration.GetProperty("url").GetString());
        Assert.Equal("scadex-gateway", updated.Configuration.GetProperty("username").GetString());
        Assert.False(updated.Enabled);
        var switched = await _module.UpdateConnectionAsync("scadex-broker", new UpdateDriverConnection(null, true, null), default);
        Assert.True(switched!.Enabled);
    }

    [Fact]
    public async Task A_connection_kept_by_a_module_cannot_be_deleted_by_hand_but_its_manager_can_remove_it()
    {
        await _module.UpsertManagedConnectionAsync("scadex-broker", "io.scadex.broker.mqtt", Managed("Scadex broker", "mqtt://127.0.0.1:1", enabled: false), default);

        var refused = await Assert.ThrowsAsync<ArgumentException>(async () => await _module.DeleteConnectionAsync("scadex-broker", default));
        Assert.Contains("io.scadex.broker.mqtt", refused.Message);
        Assert.Contains("can't be deleted here", refused.Message);
        var other = await Assert.ThrowsAsync<InvalidOperationException>(async () => await _module.DeleteManagedConnectionAsync("scadex-broker", "io.scadex.someone.else", default));
        Assert.Equal("The connection 'scadex-broker' isn't managed by io.scadex.someone.else.", other.Message);
        Assert.Single(await _module.ListConnectionsAsync(default));

        await _module.DeleteManagedConnectionAsync("scadex-broker", "io.scadex.broker.mqtt", default);
        await _module.DeleteManagedConnectionAsync("scadex-broker", "io.scadex.broker.mqtt", default);

        Assert.Empty(await _module.ListConnectionsAsync(default));
    }

    [Fact]
    public async Task A_module_cannot_take_a_connection_that_belongs_to_an_operator_or_to_another_module()
    {
        var operators = await CreateAsync("Operators", Settings("mqtt://127.0.0.1:1"), enabled: false);
        await _module.UpsertManagedConnectionAsync("kept", "io.scadex.a", Managed("Kept", "mqtt://127.0.0.1:2"), default);

        var fromOperator = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await _module.UpsertManagedConnectionAsync(operators.Id, "io.scadex.a", Managed("Taken", "mqtt://127.0.0.1:3"), default));
        var fromModule = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await _module.UpsertManagedConnectionAsync("kept", "io.scadex.b", Managed("Taken", "mqtt://127.0.0.1:3"), default));

        Assert.Contains("an operator", fromOperator.Message);
        Assert.Contains("the module io.scadex.a", fromModule.Message);
        Assert.Equal("Operators", (await _module.GetConnectionAsync(operators.Id, default))!.Name);
    }

    [Fact]
    public async Task A_connection_kept_by_a_module_needs_an_address_and_a_name_of_its_own()
    {
        await CreateAsync("Taken", Settings("mqtt://127.0.0.1:1"), enabled: false);

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await _module.UpsertManagedConnectionAsync("kept", "io.scadex.a", new CreateDriverConnection("Kept", null, Json(new { username = "x" })), default));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await _module.UpsertManagedConnectionAsync("kept", "io.scadex.a", Managed("taken", "mqtt://127.0.0.1:2"), default));
    }

    // ---- the routes ----

    [Fact]
    public async Task The_servers_the_api_lists_never_show_a_password()
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1", username: "operator", password: Secret), enabled: false);

        var list = await Routes.CallAsync("GET", "/servers");
        var one = await Routes.CallAsync("GET", "/servers/{id}", null, ("id", created.Id));

        Assert.Equal(200, list.Status);
        var server = Assert.Single(list.Body.EnumerateArray());
        Assert.Equal(("Plant broker", "operator", false), (server.GetProperty("name").GetString(), server.GetProperty("username").GetString(), server.GetProperty("enabled").GetBoolean()));
        Assert.DoesNotContain(Secret, list.Body.GetRawText());
        Assert.DoesNotContain(Secret, one.Body.GetRawText());
        Assert.False(server.TryGetProperty("password", out _) && server.GetProperty("password").ValueKind != JsonValueKind.Null);
        Assert.Equal(created.Id, one.Body.GetProperty("id").GetString());
    }

    [Fact]
    public async Task A_server_that_does_not_exist_is_a_404_with_a_problem()
    {
        var missing = await Routes.CallAsync("GET", "/servers/{id}", null, ("id", "nope"));

        Assert.Equal(404, missing.Status);
        Assert.Equal(("Not found", 404, "MQTT broker connection not found."),
            (missing.Body.GetProperty("title").GetString(), missing.Body.GetProperty("status").GetInt32(), missing.Body.GetProperty("detail").GetString()));
        Assert.Equal(404, (await Routes.CallAsync("PUT", "/servers/{id}", new { name = "x" }, ("id", "nope"))).Status);
        Assert.Equal(404, (await Routes.CallAsync("PUT", "/servers/{id}/browse", new { topics = new[] { "a" } }, ("id", "nope"))).Status);
    }

    [Fact]
    public async Task A_server_created_over_the_api_is_kept_with_its_password_and_shown_without_it()
    {
        var response = await Routes.CallAsync("POST", "/servers", new { name = "Plant broker", url = "mqtt://127.0.0.1:1", username = "operator", password = Secret, clientId = "gw", qos = 1, enabled = false });

        Assert.Equal(200, response.Status);
        Assert.DoesNotContain(Secret, response.Body.GetRawText());
        var stored = await StoredAsync(response.Body.GetProperty("id").GetString()!);
        Assert.Equal(("mqtt://127.0.0.1:1", "operator", Secret, "gw", 1, false), (stored.Url, stored.Username, stored.Password, stored.ClientId, stored.Qos, stored.Enabled));
        Assert.Equal("5.0", stored.ProtocolVersion);
    }

    [Fact]
    public async Task A_server_created_over_the_api_with_a_bad_address_or_a_name_in_use_is_refused()
    {
        await Routes.CallAsync("POST", "/servers", new { name = "Plant broker", url = "mqtt://127.0.0.1:1", enabled = false });

        // A wrong address is the person's mistake: a 400 that says what is wrong, not a crash.
        var badScheme = await Routes.CallAsync("POST", "/servers", new { name = "Other", url = "http://broker" });
        Assert.Equal(400, badScheme.Status);
        Assert.Contains("Unsupported broker scheme", badScheme.Body.GetProperty("detail").GetString());
        Assert.Equal(400, (await Routes.CallAsync("POST", "/servers", new { name = "Other", url = "broker" })).Status);
        await Assert.ThrowsAsync<ArgumentException>(() => Routes.CallAsync("POST", "/servers", new { name = "plant broker", url = "mqtt://127.0.0.1:2" }));
        Assert.Single(await _module.ListConnectionsAsync(default));
    }

    [Fact]
    public async Task A_server_updated_over_the_api_to_a_bad_address_is_refused_and_keeps_the_old_one()
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1"), enabled: false);

        var refused = await Routes.CallAsync("PUT", "/servers/{id}", new { url = "ftp://broker:21" }, ("id", created.Id));

        Assert.Equal(400, refused.Status);
        Assert.Equal("mqtt://127.0.0.1:1", (await StoredAsync(created.Id)).Url);
    }

    [Fact]
    public async Task A_server_updated_over_the_api_keeps_what_was_not_sent_and_takes_what_was()
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1", username: "operator", password: Secret), enabled: false);

        var renamed = await Routes.CallAsync("PUT", "/servers/{id}", new { name = "Renamed" }, ("id", created.Id));
        Assert.Equal(200, renamed.Status);
        Assert.Equal("Renamed", renamed.Body.GetProperty("name").GetString());
        Assert.Equal(Secret, (await StoredAsync(created.Id)).Password);

        await Routes.CallAsync("PUT", "/servers/{id}", new { url = "mqtt://127.0.0.1:2", password = "new", qos = 2, enabled = false }, ("id", created.Id));
        var stored = await StoredAsync(created.Id);
        Assert.Equal(("mqtt://127.0.0.1:2", "new", 2, "operator"), (stored.Url, stored.Password, stored.Qos, stored.Username));
    }

    [Fact]
    public async Task A_server_kept_by_a_module_answers_a_change_with_a_conflict_and_still_takes_a_switch()
    {
        await _module.UpsertManagedConnectionAsync("scadex-broker", "io.scadex.broker.mqtt", Managed("Scadex broker", "mqtt://127.0.0.1:1", enabled: false), default);

        var refused = await Routes.CallAsync("PUT", "/servers/{id}", new { name = "Renamed", password = "new" }, ("id", "scadex-broker"));
        var switched = await Routes.CallAsync("PUT", "/servers/{id}", new { enabled = true }, ("id", "scadex-broker"));
        var switchedOff = await Routes.CallAsync("PUT", "/servers/{id}", new { enabled = false }, ("id", "scadex-broker"));

        Assert.Equal(409, refused.Status);
        Assert.Equal("Managed connection", refused.Body.GetProperty("title").GetString());
        Assert.Contains("io.scadex.broker.mqtt", refused.Body.GetProperty("detail").GetString());
        Assert.Equal("Scadex broker", (await _module.GetConnectionAsync("scadex-broker", default))!.Name);
        Assert.Equal(200, switched.Status);
        Assert.True(switched.Body.GetProperty("enabled").GetBoolean());
        Assert.False(switchedOff.Body.GetProperty("enabled").GetBoolean());
    }

    [Fact]
    public async Task A_server_deleted_over_the_api_answers_no_content_and_one_kept_by_a_module_is_refused()
    {
        var created = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1"), enabled: false);
        await _module.UpsertManagedConnectionAsync("scadex-broker", "io.scadex.broker.mqtt", Managed("Scadex broker", "mqtt://127.0.0.1:2", enabled: false), default);

        await Assert.ThrowsAsync<ArgumentException>(() => Routes.CallAsync("DELETE", "/servers/{id}", null, ("id", "scadex-broker")));
        var deleted = await Routes.CallAsync("DELETE", "/servers/{id}", null, ("id", created.Id));

        Assert.Equal(204, deleted.Status);
        Assert.Equal(["scadex-broker"], (await _module.ListConnectionsAsync(default)).Select(connection => connection.Id));
    }

    [Fact]
    public async Task The_topics_a_scan_may_look_at_are_set_over_the_api_and_the_link_starts_over_with_them()
    {
        var connection = await CreateConnectedAsync();

        var set = await Routes.CallAsync("PUT", "/servers/{id}/browse", new { topics = new[] { "plant/#", "other/+/x" } }, ("id", connection.Id));

        Assert.Equal(200, set.Status);
        Assert.Equal(["plant/#", "other/+/x"], (await StoredAsync(connection.Id)).ScanTopics);
        Assert.Contains("connected -> stopped", Moves(_context.Log));
        Assert.True(await UntilAsync(() => _broker.Connections.Count == 2));

        var cleared = await Routes.CallAsync("PUT", "/servers/{id}/browse", new { topics = (string[]?)null }, ("id", connection.Id));
        Assert.Equal(200, cleared.Status);
        Assert.Null((await StoredAsync(connection.Id)).ScanTopics);
    }

    [Fact]
    public async Task A_scan_topic_that_is_not_a_valid_filter_is_a_400_that_names_it_and_changes_nothing()
    {
        var connection = await CreateAsync(configuration: Settings("mqtt://127.0.0.1:1"), enabled: false);
        await Routes.CallAsync("PUT", "/servers/{id}/browse", new { topics = new[] { "a/#" } }, ("id", connection.Id));

        var refused = await Routes.CallAsync("PUT", "/servers/{id}/browse", new { topics = new[] { "fine", "a/#/b", "x" } }, ("id", connection.Id));

        Assert.Equal(400, refused.Status);
        Assert.Equal("'a/#/b' is not a valid MQTT topic.", refused.Body.GetProperty("detail").GetString());
        Assert.Equal(["a/#"], (await StoredAsync(connection.Id)).ScanTopics);
    }

    [Fact]
    public async Task The_tags_of_a_server_are_listed_with_their_topics_and_formats()
    {
        _context.FakeTags.Add("temp", "plant/temp", "number", displayName: "Temperature");
        _context.FakeTags.Add("run", "plant/run", enabled: false);
        _context.FakeTags.Add("elsewhere", "plant/x", instanceId: "another");

        var response = await Routes.CallAsync("GET", "/servers/{id}/tags", null, ("id", "c1"));

        Assert.Equal(200, response.Status);
        var tags = response.Body.EnumerateArray().OrderBy(tag => tag.GetProperty("tagPath").GetString(), StringComparer.Ordinal).ToList();
        Assert.Equal(["Plant.run", "Plant.temp"], tags.Select(tag => tag.GetProperty("tagPath").GetString()));
        var temp = tags[1];
        Assert.Equal(("Temperature", "Plant", true, "plant/temp", "number", false), (temp.GetProperty("tagName").GetString(), temp.GetProperty("parentPath").GetString(),
            temp.GetProperty("enabled").GetBoolean(), temp.GetProperty("topic").GetString(), temp.GetProperty("payloadFormat").GetString(), temp.GetProperty("isUdtMember").GetBoolean()));
        Assert.False(tags[0].GetProperty("enabled").GetBoolean());
        Assert.Equal(JsonValueKind.Null, tags[0].GetProperty("payloadFormat").ValueKind);
        Assert.Equal(JsonValueKind.Null, temp.GetProperty("udtInstancePath").ValueKind);
    }

    [Fact]
    public async Task The_status_says_where_each_link_is_and_what_it_has_seen()
    {
        var connection = await CreateConnectedAsync();
        await AddTagAsync(connection, "temp", "plant/temp", "number");
        Assert.True(await UntilAsync(() => _broker.ActiveFilters().Contains("plant/temp")));
        await _broker.PublishAsync("plant/temp", "20");
        Assert.True(await UntilAsync(() => Status(connection.Id).GetProperty("lastMessageAt").ValueKind == JsonValueKind.String));

        var response = await Routes.CallAsync("GET", "/status");

        Assert.Equal(200, response.Status);
        Assert.Equal(("io.scadex.driver.mqtt", true, true), (response.Body.GetProperty("moduleId").GetString(), response.Body.GetProperty("running").GetBoolean(), response.Body.GetProperty("transportEnabled").GetBoolean()));
        Assert.Equal(JsonValueKind.String, response.Body.GetProperty("startedAt").ValueKind);
        var link = Status(connection.Id);
        Assert.Equal(("connected", true, 1, 0, 0), (link.GetProperty("state").GetString(), link.GetProperty("connected").GetBoolean(), link.GetProperty("tagCount").GetInt32(),
            link.GetProperty("topicCount").GetInt32(), link.GetProperty("droppedSamples").GetInt32()));
        Assert.Equal(JsonValueKind.Null, link.GetProperty("error").ValueKind);
        Assert.Equal(JsonValueKind.String, link.GetProperty("stateChangedAt").ValueKind);
    }

    [Fact]
    public async Task The_status_of_a_link_that_cannot_connect_says_why()
    {
        _broker.Accepts = _ => false;
        var connection = await CreateAsync(configuration: Settings(_broker.Url, username: "operator", password: Secret));

        Assert.True(await UntilAsync(() => Status(connection.Id).GetProperty("error").ValueKind == JsonValueKind.String));

        var link = Status(connection.Id);
        Assert.Equal(("disconnected", false), (link.GetProperty("state").GetString(), link.GetProperty("connected").GetBoolean()));
        Assert.Contains("NotAuthorized", link.GetProperty("error").GetString());
        Assert.DoesNotContain(Secret, link.GetRawText());
    }

    // ---- what the driver contract asks for ----

    [Fact]
    public async Task Testing_a_connection_reaches_the_broker_and_says_how_long_it_took()
    {
        var connection = await CreateAsync(configuration: Settings(_broker.Url, username: "operator", password: "pw"), enabled: false);

        var result = await _module.TestConnectionAsync(connection.Id, default);

        Assert.True(result.Success);
        Assert.Equal("ok", result.Status);
        Assert.Null(result.Message);
        Assert.True(result.LatencyMs >= 0);
        var connect = Assert.Single(_broker.Connections);
        Assert.Equal(("operator", "pw"), (connect.Username, connect.Password));
    }

    [Fact]
    public async Task Testing_a_connection_the_broker_refuses_says_unreachable_with_the_reason_and_an_unknown_one_says_not_found()
    {
        _broker.Accepts = _ => false;
        var connection = await CreateAsync(enabled: false);

        var refused = await _module.TestConnectionAsync(connection.Id, default);
        var missing = await _module.TestConnectionAsync("nope", default);

        Assert.False(refused.Success);
        Assert.Equal("unreachable", refused.Status);
        Assert.Contains("NotAuthorized", refused.Message);
        Assert.Equal(new DriverConnectionTestResult(false, "not-found", "Connection not found."), missing);
    }

    [Fact]
    public async Task The_tags_a_connection_has_are_listed_with_a_name_a_path_and_what_they_are_bound_to()
    {
        var named = _context.FakeTags.Add("temp", "plant/temp", "number", displayName: "Temperature");
        _context.FakeTags.Add("run", "plant/run", enabled: false);
        _context.FakeTags.Add("elsewhere", "plant/x", instanceId: "another");

        var linked = (await _module.ListLinkedTagsAsync("c1", default)).OrderBy(tag => tag.Path, StringComparer.Ordinal).ToList();

        Assert.Equal(["Plant.run", "Plant.temp"], linked.Select(tag => tag.Path));
        Assert.Equal(["run", "Temperature"], linked.Select(tag => tag.Name));
        Assert.Equal([false, true], linked.Select(tag => tag.Enabled));
        Assert.Equal(named, linked[1].TagId);
        Assert.Equal("plant/temp", linked[1].Binding.GetProperty("topic").GetString());
    }

    [Fact]
    public async Task Browsing_says_not_found_for_an_unknown_connection_and_unavailable_when_the_broker_is_not_connected()
    {
        var off = await CreateAsync(configuration: Settings(_broker.Url), enabled: false);

        var missing = await _module.BrowseAsync("nope", new DriverBrowseRequest(), default);
        var unavailable = await _module.BrowseAsync(off.Id, new DriverBrowseRequest(), default);

        Assert.Equal(("not-found", "Connection not found."), (missing.Status, missing.Message));
        Assert.Empty(missing.Items);
        Assert.Equal(("unavailable", "The broker is not connected."), (unavailable.Status, unavailable.Message));
        Assert.Empty(unavailable.Items);
        Assert.Empty((await Routes.CallAsync("GET", "/servers/{id}/browse", null, ("id", off.Id))).Body.EnumerateArray());
    }

    [Fact]
    public async Task Browsing_a_connected_broker_lists_the_topics_it_has_as_signals_with_a_binding_for_each()
    {
        _broker.Retain("plant/line1/temp", "21.5");
        _broker.Retain("plant/line1/state", "RUN");
        var connection = await CreateConnectedAsync();

        var result = await _module.BrowseAsync(connection.Id, new DriverBrowseRequest(), default);

        Assert.Equal("ok", result.Status);
        Assert.Equal(["plant/line1/state", "plant/line1/temp"], result.Items.Select(item => item.Id));
        var item = result.Items[1];
        Assert.Equal(("plant/line1/temp", "signal", false, (int?)null), (item.Label, item.Kind, item.HasChildren, item.DataType));
        Assert.Equal(("plant/line1/temp", "raw"), (item.Binding.GetProperty("topic").GetString(), item.Binding.GetProperty("payloadFormat").GetString()));
        Assert.Equal(new Dictionary<string, string> { ["value"] = "21.5", ["retained"] = "true", ["source"] = "scan" }, item.Metadata);

        var api = (await Routes.CallAsync("GET", "/servers/{id}/browse", null, ("id", connection.Id))).Body.EnumerateArray().ToList();
        Assert.Equal(["plant/line1/state", "plant/line1/temp"], api.Select(topic => topic.GetProperty("topic").GetString()));
        Assert.Equal(("RUN", true, "scan"), (api[0].GetProperty("value").GetString(), api[0].GetProperty("retained").GetBoolean(), api[0].GetProperty("source").GetString()));
    }

    [Fact]
    public async Task Discovery_proposes_a_tag_for_each_topic_named_with_a_path_under_the_target()
    {
        var connection = await CreateAsync(enabled: false);

        var proposals = await _module.DiscoverAsync(connection.Id, new DriverDiscoverRequest(["plant/line1/temp", "plant/line 1/flow-rate"], "Plant.Mqtt"), default);

        Assert.Equal(["Plant.Mqtt.temp", "Plant.Mqtt.flow_rate"], proposals.Select(proposal => proposal.SuggestedPath));
        Assert.Equal(["plant/line1/temp", "plant/line 1/flow-rate"], proposals.Select(proposal => proposal.SourceId));
        Assert.All(proposals, proposal => Assert.Equal(("external", (int?)null), (proposal.Kind, proposal.DataType)));
        Assert.Equal(("plant/line1/temp", "raw"), (proposals[0].Binding.GetProperty("topic").GetString(), proposals[0].Binding.GetProperty("payloadFormat").GetString()));
    }

    [Theory]
    [InlineData("plant/line1/Temp", "Temp")]
    [InlineData("plant/line1/Temp/", "Temp")]
    [InlineData("a b", "a_b")]
    [InlineData("flow-rate (m3/h)", "h")]
    [InlineData("-x-", "x")]
    [InlineData("anlæg/måling", "måling")]
    [InlineData("///", "Signal1")]
    [InlineData("+", "Signal1")]
    [InlineData("#", "Signal1")]
    [InlineData("a/°", "Signal1")]
    public async Task A_topic_becomes_a_tag_name_of_letters_digits_and_underscores_or_a_numbered_signal(string topic, string name)
    {
        var connection = await CreateAsync(enabled: false);

        var proposal = Assert.Single(await _module.DiscoverAsync(connection.Id, new DriverDiscoverRequest([topic], null), default));

        Assert.Equal(name, proposal.SuggestedPath);
    }

    [Fact]
    public async Task A_topic_with_no_name_is_numbered_by_its_place_in_the_request()
    {
        var connection = await CreateAsync(enabled: false);

        var proposals = await _module.DiscoverAsync(connection.Id, new DriverDiscoverRequest(["a/b", "+", "#"], "  "), default);

        Assert.Equal(["b", "Signal2", "Signal3"], proposals.Select(proposal => proposal.SuggestedPath));
    }

    [Fact]
    public async Task Discovery_for_a_connection_that_is_not_there_proposes_nothing()
    {
        Assert.Empty(await _module.DiscoverAsync("nope", new DriverDiscoverRequest(["a/b"], null), default));
    }

    // ---- writing ----

    [Fact]
    public async Task A_write_goes_to_the_broker_on_the_tags_topic_with_the_quality_of_service_of_its_connection()
    {
        var connection = await CreateConnectedAsync(configuration: Settings(_broker.Url, qos: 1));
        var tag = Owned("Plant.Setpoint", new { topic = "plant/setpoint" }, connection.Id);

        var result = await _module.WriteAsync(tag, new TagWriteCommand("tag-1", ScadexValue.From(12.5), "alice"), default);

        Assert.Equal(new TagWriteResult(true), result);
        Assert.Equal(new ReceivedMessage("plant/setpoint", "12.5", 1, false), Assert.Single(_broker.Received));
    }

    [Fact]
    public async Task A_write_to_a_tag_with_no_topic_or_a_wildcard_one_is_refused_with_the_reason()
    {
        var connection = await CreateConnectedAsync();

        var none = await _module.WriteAsync(Owned("Plant.A", new { payloadFormat = "number" }, connection.Id), new TagWriteCommand("tag-1", ScadexValue.From(1d), "alice"), default);
        var blank = await _module.WriteAsync(Owned("Plant.B", new { topic = "  " }, connection.Id), new TagWriteCommand("tag-1", ScadexValue.From(1d), "alice"), default);
        var plus = await _module.WriteAsync(Owned("Plant.C", new { topic = "plant/+/set" }, connection.Id), new TagWriteCommand("tag-1", ScadexValue.From(1d), "alice"), default);
        var hash = await _module.WriteAsync(Owned("Plant.D", new { topic = "plant/#" }, connection.Id), new TagWriteCommand("tag-1", ScadexValue.From(1d), "alice"), default);

        Assert.Equal(new TagWriteResult(false, Error: "Tag 'Plant.A' has no MQTT topic."), none);
        Assert.Equal(new TagWriteResult(false, Error: "Tag 'Plant.B' has no MQTT topic."), blank);
        Assert.Equal(new TagWriteResult(false, Error: "Tag 'Plant.C' is bound to the wildcard topic 'plant/+/set', which can't be written."), plus);
        Assert.Equal(new TagWriteResult(false, Error: "Tag 'Plant.D' is bound to the wildcard topic 'plant/#', which can't be written."), hash);
        Assert.Empty(_broker.Received);
    }

    [Fact]
    public async Task A_write_while_the_broker_is_not_connected_is_refused_and_not_kept_for_later()
    {
        var off = await CreateAsync(enabled: false);
        var command = new TagWriteCommand("tag-1", ScadexValue.From(1d), "alice");
        var refused = new TagWriteResult(false, Error: "The MQTT broker for this tag is not connected.");

        Assert.Equal(refused, await _module.WriteAsync(Owned("Plant.A", new { topic = "plant/a" }, off.Id), command, default));
        Assert.Equal(refused, await _module.WriteAsync(Owned("Plant.A", new { topic = "plant/a" }, "nope"), command, default));
        Assert.Equal(refused, await _module.WriteAsync(Owned("Plant.A", new { topic = "plant/a" }, null), command, default));
        Assert.Empty(_broker.Received);
    }

    // ---- bindings ----

    [Fact]
    public async Task A_tag_that_is_bound_after_the_link_is_up_is_subscribed_when_the_module_is_told()
    {
        var connection = await CreateConnectedAsync();
        _context.FakeTags.Add("temp", "plant/temp", "number", instanceId: connection.Id);

        await _module.BindingsChangedAsync([connection.Id, "unknown"], default);

        Assert.True(await UntilAsync(() => _broker.ActiveFilters().Contains("plant/temp")));
        Assert.Equal(1, Status(connection.Id).GetProperty("tagCount").GetInt32());
    }

    [Fact]
    public async Task Restarting_tags_asks_the_broker_for_what_it_kept_again_and_an_unknown_connection_is_ignored()
    {
        _broker.Retain("plant/level", "1");
        var connection = await CreateConnectedAsync();
        var tag = await AddTagAsync(connection, "level", "plant/level", "number");
        Assert.True(await UntilAsync(() => _context.FakeTags.PublishedTo(tag).Count(entry => entry.Quality.Code == ScadexQualityCode.Good) == 1));

        await _module.RestartTagsAsync("unknown", [tag], default);
        await _module.RestartTagsAsync(connection.Id, [tag], default);

        Assert.True(await UntilAsync(() => _context.FakeTags.PublishedTo(tag).Count(entry => entry.Quality.Code == ScadexQualityCode.Good) == 2));
        Assert.Equal(["plant/level", "plant/level"], _broker.Subscribed);
    }

    // ---- the connection tags the gateway publishes ----

    [Fact]
    public async Task Each_connection_reports_its_state_for_the_gateways_connection_tags_switched_off_ones_too()
    {
        var up = await CreateConnectedAsync("Up", Settings(_broker.Url, username: "operator"));
        await AddTagAsync(up, "temp", "plant/temp", "number");
        var off = await CreateAsync("Off", Settings("mqtt://127.0.0.1:1"), enabled: false);
        Assert.True(await UntilAsync(() => _broker.ActiveFilters().Contains("plant/temp")));
        await _broker.PublishAsync("plant/temp", "1");
        Assert.True(await UntilAsync(() => Status(up.Id).GetProperty("lastMessageAt").ValueKind == JsonValueKind.String));

        var states = (await _module.GetConnectionStatesAsync(default)).ToDictionary(state => state.Name);

        var live = states["Up"];
        Assert.Equal((up.Id, _broker.Url, true, true, 1, (string?)null), (live.Id, live.Address.TrimEnd('/'), live.Enabled, live.Connected, live.TagCount, live.Error));
        Assert.Equal(
            new[] { "bad", "dropped", "good", "lastMessage", "messagesPerSecond", "topics", "uncertain", "valuesPerSecond", "waiting" },
            live.Details!.Keys.Order(StringComparer.Ordinal));
        Assert.Equal(ScadexValueKind.String, live.Details["lastMessage"].Kind);
        Assert.NotEqual("", live.Details["lastMessage"].Value);
        Assert.Equal(0L, live.Details["topics"].Value);
        Assert.Equal(0L, live.Details["dropped"].Value);

        var down = states["Off"];
        Assert.Equal((off.Id, false, false, 0, (string?)null), (down.Id, down.Enabled, down.Connected, down.TagCount, down.Error));
        Assert.Null(down.Details);
    }

    [Fact]
    public async Task A_connection_that_cannot_reach_its_broker_reports_the_reason_as_its_error()
    {
        _broker.Accepts = _ => false;
        var connection = await CreateAsync();
        Assert.True(await UntilAsync(() => Status(connection.Id).GetProperty("error").ValueKind == JsonValueKind.String));

        var state = Assert.Single(await _module.GetConnectionStatesAsync(default));

        Assert.False(state.Connected);
        Assert.Contains("NotAuthorized", state.Error);
    }

    [Fact]
    public async Task The_address_shown_to_anyone_who_reads_tags_has_no_login_in_it_even_if_one_was_stored_there()
    {
        // The module never saves such an address (see the refusals above), but state can come from an older version or a hand edit.
        await _context.FakeState.PutAsync("connections/c9", JsonSerializer.Serialize(Config("mqtt://operator:" + Secret + "@127.0.0.1:1883", name: "Old") with { Id = "c9", Enabled = false }, JsonSerializerOptions.Web));

        var state = Assert.Single(await _module.GetConnectionStatesAsync(default));

        Assert.DoesNotContain(Secret, state.Address);
        Assert.DoesNotContain("operator", state.Address);
        Assert.Contains("127.0.0.1:1883", state.Address);
    }

    [Fact]
    public async Task A_stored_address_with_a_login_in_it_never_reaches_a_broker_and_the_error_does_not_repeat_it()
    {
        await _context.FakeState.PutAsync("connections/c9", JsonSerializer.Serialize(Config("mqtt://operator:" + Secret + "@127.0.0.1:1883", name: "Old") with { Id = "c9" }, JsonSerializerOptions.Web));
        var module = new MqttModule();
        _disposables.Add(new Stopper(module));

        await module.StartAsync(_context, default);

        Assert.True(await UntilAsync(() => module.GetConnectionStatesAsync(default).GetAwaiter().GetResult().Single().Error is not null));
        var state = Assert.Single(await module.GetConnectionStatesAsync(default));
        Assert.DoesNotContain(Secret, state.Error);
        Assert.DoesNotContain(Secret, state.Address);
        Assert.Empty(_broker.Connections);
    }

    private sealed class Stopper(MqttModule module) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            try { await module.StopAsync(default); } catch (Exception) { }
        }
    }
}
