using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging;
using Scadex.Sdk.Tags;
using static Scadex.Modules.Mqtt.Tests.MqttTestHelpers;

namespace Scadex.Modules.Mqtt.Tests;

/// <summary>The link to one broker, against a broker in this process: it connects, subscribes for its tags, turns messages into values and says when it is down.</summary>
public sealed class MqttLinkTests : IAsyncLifetime
{
    private readonly FakeMqttBroker _broker = new();
    private readonly FakeMqttTags _tags = new();
    private readonly LevelLogger _log = new();
    private MqttLink? _link;

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        if (_link is not null) await _link.DisposeAsync();
        await _broker.DisposeAsync();
    }

    private MqttLink Start(string protocol = "3.1.1", int qos = 0, string? username = null, string? password = null, IReadOnlyList<string>? scanTopics = null, string? clientId = null)
    {
        _link = new MqttLink(Config(_broker.Url, protocol, qos, username, password, scanTopics: scanTopics) with { ClientId = clientId }, _tags, _log);
        _link.Start();
        return _link;
    }

    private async Task<MqttLink> ConnectedAsync(string protocol = "3.1.1", int qos = 0, IReadOnlyList<string>? scanTopics = null)
    {
        var link = Start(protocol, qos, scanTopics: scanTopics);
        Assert.True(await UntilAsync(() => link.State == LinkState.Connected), "the link did not connect");
        return link;
    }

    private Task<bool> SubscribedAsync(params string[] filters) => UntilAsync(() => filters.All(filter => _broker.ActiveFilters().Contains(filter)));

    /// <summary>
    /// What messages made of a tag. A link marks the tags it holds bad before it first connects (they have no value yet), and that
    /// marker is left out here: the tests that are about it read the whole history.
    /// </summary>
    private List<(ScadexValue Value, ScadexQuality Quality)> Values(string tag) =>
        [.. _tags.PublishedTo(tag).Where(entry => !(entry.Quality.Code == ScadexQualityCode.Bad && entry.Quality.Detail == NotConnected))];

    private const string NotConnected = "Disconnected from the broker.";

    private Task<bool> PublishedAsync(string tag, int count = 1) => UntilAsync(() => Values(tag).Count >= count);

    [Theory]
    [InlineData("3.1.1", 4)]
    [InlineData("5.0", 5)]
    public async Task The_link_connects_with_the_login_and_the_version_it_is_set_to(string version, int level)
    {
        var link = Start(version, username: "operator", password: "s3cret");
        Assert.True(await UntilAsync(() => link.State == LinkState.Connected));

        var connect = Assert.Single(_broker.Connections);
        Assert.Equal(("operator", "s3cret", level, true), (connect.Username, connect.Password, connect.ProtocolLevel, connect.CleanSession));
        Assert.Equal("scadex-c1", connect.ClientId);
        Assert.True(link.Connected);
        Assert.Null(link.LastError);
        Assert.Contains((LogLevel.Information, "Connected to MQTT broker Plant broker"), _log.All());
    }

    [Fact]
    public async Task A_client_id_that_is_set_is_the_one_the_broker_sees_and_a_missing_login_is_not_sent()
    {
        var link = Start(clientId: "plant-gateway");
        Assert.True(await UntilAsync(() => link.State == LinkState.Connected));

        var connect = Assert.Single(_broker.Connections);
        Assert.Equal("plant-gateway", connect.ClientId);
        Assert.Null(connect.Username);
        Assert.Null(connect.Password);
    }

    [Fact]
    public async Task A_login_the_broker_refuses_leaves_the_link_down_with_the_reason_and_the_tags_bad()
    {
        _broker.Accepts = _ => false;
        var tag = _tags.Add("temp", "plant/temp");
        _tags.SetCurrent(tag, ScadexValue.From(20d), ScadexQuality.Good);

        var link = Start(username: "operator", password: "wrong");

        Assert.True(await UntilAsync(() => link.LastError is not null));
        Assert.Contains("NotAuthorized", link.LastError);
        Assert.Equal(LinkState.Disconnected, link.State);
        Assert.False(link.Connected);
        Assert.True(await UntilAsync(() => _tags.PublishedTo(tag).Count == 1));
        var (value, quality) = _tags.PublishedTo(tag)[0];
        Assert.Equal(ScadexQualityCode.Bad, quality.Code);
        Assert.Equal(NotConnected, quality.Detail);
        // The last value stays, though it can no longer be trusted.
        Assert.Equal(20d, value.Value);
    }

    [Fact]
    public async Task A_broker_nobody_listens_on_leaves_the_link_down_and_the_tags_bad()
    {
        var closed = new TcpListener(IPAddress.Loopback, 0);
        closed.Start();
        var port = ((IPEndPoint)closed.LocalEndpoint).Port;
        closed.Stop();
        var tag = _tags.Add("temp", "plant/temp");
        _link = new MqttLink(Config($"mqtt://127.0.0.1:{port}"), _tags, _log);
        _link.Start();

        Assert.True(await UntilAsync(() => _link.LastError is not null));
        Assert.Equal(LinkState.Disconnected, _link.State);
        Assert.True(await UntilAsync(() => _tags.PublishedTo(tag).Count == 1));
        Assert.Equal(ScadexQualityCode.Bad, _tags.PublishedTo(tag)[0].Quality.Code);
        Assert.Empty(Values(tag));
    }

    [Theory]
    [InlineData("3.1.1")]
    [InlineData("5.0")]
    public async Task A_message_on_a_tags_topic_becomes_the_tags_value_in_the_format_it_asks_for(string version)
    {
        var number = _tags.Add("temp", "plant/line1/temp", "number");
        var flag = _tags.Add("run", "plant/line1/run", "boolean");
        var document = _tags.Add("doc", "plant/line1/doc", "json");
        var text = _tags.Add("name", "plant/line1/name");
        var link = await ConnectedAsync(version);
        Assert.True(await SubscribedAsync("plant/line1/temp", "plant/line1/run", "plant/line1/doc", "plant/line1/name"));

        await _broker.PublishAsync("plant/line1/temp", "21.5");
        await _broker.PublishAsync("plant/line1/run", "ON");
        await _broker.PublishAsync("plant/line1/doc", "{\"a\":1}");
        await _broker.PublishAsync("plant/line1/name", "Pump 1");

        Assert.True(await PublishedAsync(number) && await PublishedAsync(flag) && await PublishedAsync(document) && await PublishedAsync(text));
        Assert.Equal(ScadexValueKind.Double, Values(number)[0].Value.Kind);
        Assert.Equal(21.5, Values(number)[0].Value.Value);
        Assert.Equal(true, Values(flag)[0].Value.Value);
        Assert.Equal(ScadexValueKind.Json, Values(document)[0].Value.Kind);
        Assert.Equal("Pump 1", Values(text)[0].Value.Value);
        Assert.All(new[] { number, flag, document, text }, id => Assert.Equal(ScadexQualityCode.Good, Values(id)[0].Quality.Code));
        Assert.Equal(4, link.TagCount);
        Assert.NotNull(link.LastMessageAt);
        Assert.True(await UntilAsync(() => link.Meter.Tally(link.BoundTagIds) == (4L, 0L, 0L, 0L)));
    }

    [Fact]
    public async Task A_message_reaches_every_tag_whose_filter_matches_and_no_other()
    {
        var everything = _tags.Add("all", "plant/#");
        var temps = _tags.Add("temps", "plant/+/temp", "number");
        var other = _tags.Add("other", "elsewhere/#");
        await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/#", "plant/+/temp", "elsewhere/#"));

        await _broker.PublishAsync("plant/line1/temp", "5");
        await _broker.PublishAsync("plant/line1/flow", "9");

        Assert.True(await PublishedAsync(everything, 2));
        Assert.True(await PublishedAsync(temps));
        Assert.Equal(["5", "9"], Values(everything).Select(entry => (string)entry.Value.Value!));
        Assert.Equal(5d, Assert.Single(Values(temps)).Value.Value);
        Assert.Empty(Values(other));
    }

    [Fact]
    public async Task A_message_that_does_not_fit_the_tags_format_makes_the_tag_bad_and_not_wrong()
    {
        var flag = _tags.Add("run", "plant/run", "boolean");
        await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/run"));

        await _broker.PublishAsync("plant/run", "maybe");
        await _broker.PublishAsync("plant/run", "off");

        Assert.True(await PublishedAsync(flag, 2));
        var (value, quality) = Values(flag)[0];
        Assert.Equal(ScadexValueKind.Null, value.Kind);
        Assert.Equal(ScadexQualityCode.Bad, quality.Code);
        Assert.Equal("'maybe' is not a boolean.", quality.Detail);
        Assert.Equal(false, Values(flag)[1].Value.Value);
        Assert.Equal(ScadexQualityCode.Good, Values(flag)[1].Quality.Code);
    }

    [Fact]
    public async Task A_message_bigger_than_half_a_megabyte_is_bad_quality_and_is_not_read()
    {
        var tag = _tags.Add("blob", "plant/blob");
        await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/blob"));

        await _broker.PublishAsync("plant/blob", new byte[512 * 1024 + 1].Select(_ => (byte)'x').ToArray());

        Assert.True(await PublishedAsync(tag));
        var (value, quality) = Values(tag)[0];
        Assert.Equal(ScadexValueKind.Null, value.Kind);
        Assert.Equal(ScadexQualityCode.Bad, quality.Code);
        Assert.Equal($"The {512 * 1024 + 1} byte message is too large.", quality.Detail);
    }

    [Fact]
    public async Task A_message_of_exactly_half_a_megabyte_is_still_read()
    {
        var tag = _tags.Add("blob", "plant/blob");
        await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/blob"));

        await _broker.PublishAsync("plant/blob", new string('x', 512 * 1024));

        Assert.True(await PublishedAsync(tag));
        Assert.Equal(ScadexQualityCode.Good, Values(tag)[0].Quality.Code);
        Assert.Equal(512 * 1024, ((string)Values(tag)[0].Value.Value!).Length);
    }

    [Fact]
    public async Task A_topic_that_is_not_a_valid_filter_is_marked_bad_and_never_sent_to_the_broker()
    {
        var invalid = _tags.Add("broken", "plant/#/temp");
        var fine = _tags.Add("fine", "plant/temp");
        var link = await ConnectedAsync();

        Assert.True(await PublishedAsync(invalid));
        var (value, quality) = Values(invalid)[0];
        Assert.Equal(ScadexValueKind.Null, value.Kind);
        Assert.Equal(ScadexQualityCode.Bad, quality.Code);
        Assert.Equal("'plant/#/temp' is not a valid MQTT topic.", quality.Detail);
        Assert.True(await SubscribedAsync("plant/temp"));
        Assert.DoesNotContain("plant/#/temp", _broker.Subscribed);
        // One bad filter does not take the rest of the connection with it.
        await _broker.PublishAsync("plant/temp", "1");
        Assert.True(await PublishedAsync(fine));
        Assert.Equal(1, link.TagCount);
        Assert.Equal([fine], link.BoundTagIds);
    }

    [Fact]
    public async Task A_tag_with_no_topic_or_one_that_is_switched_off_is_left_alone()
    {
        var left = new[]
        {
            _tags.Add("no-topic", binding: new { payloadFormat = "number" }),
            _tags.Add("blank", "   "),
            _tags.Add("not-a-string", binding: new { topic = 5 }),
            _tags.Add("off", "plant/off", enabled: false),
        };
        var on = _tags.Add("on", "plant/on");
        var link = await ConnectedAsync();

        Assert.True(await SubscribedAsync("plant/on"));
        Assert.Equal(["plant/on"], _broker.ActiveFilters());
        Assert.Equal([on], link.BoundTagIds);
        Assert.Equal(1, link.TagCount);
        Assert.All(left, id => Assert.Empty(_tags.PublishedTo(id)));
    }

    [Fact]
    public async Task Tags_added_or_removed_later_are_subscribed_and_unsubscribed_when_the_link_is_told()
    {
        var first = _tags.Add("first", "plant/first");
        var link = await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/first"));

        var second = _tags.Add("second", "plant/second");
        await link.RefreshBindingsAsync(default);
        Assert.True(await SubscribedAsync("plant/first", "plant/second"));
        Assert.Equal(["plant/first", "plant/second"], _broker.Subscribed.Order(StringComparer.Ordinal));

        _tags.Remove(first);
        await link.RefreshBindingsAsync(default);
        Assert.True(await UntilAsync(() => _broker.Unsubscribed.Contains("plant/first")));
        Assert.Equal(["plant/second"], _broker.ActiveFilters());
        Assert.Equal([second], link.BoundTagIds);
    }

    [Fact]
    public async Task Two_tags_on_one_topic_share_one_subscription_and_both_get_the_value()
    {
        var a = _tags.Add("a", "plant/shared");
        var b = _tags.Add("b", "plant/shared", "raw");
        var link = await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/shared"));

        await _broker.PublishAsync("plant/shared", "7");

        Assert.True(await PublishedAsync(a) && await PublishedAsync(b));
        Assert.Equal(["plant/shared"], _broker.Subscribed);
        Assert.Equal(2, link.TagCount);
    }

    [Fact]
    public async Task Telling_the_link_again_without_a_change_subscribes_nothing_new()
    {
        _tags.Add("a", "plant/a");
        var link = await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/a"));

        await link.RefreshBindingsAsync(default);
        await link.RefreshBindingsAsync(default);

        Assert.Equal(["plant/a"], _broker.Subscribed);
        Assert.Empty(_broker.Unsubscribed);
    }

    [Fact]
    public async Task Restarting_a_tag_subscribes_its_topic_again_so_the_broker_sends_what_it_kept()
    {
        var tag = _tags.Add("level", "plant/level", "number");
        _broker.Retain("plant/level", "1");
        var link = await ConnectedAsync();
        Assert.True(await PublishedAsync(tag));

        _broker.Retain("plant/level", "2");
        await link.RefreshBindingsAsync(default, restart: [tag]);

        Assert.True(await PublishedAsync(tag, 2));
        Assert.Equal([1d, 2d], Values(tag).Select(entry => (double)entry.Value.Value!));
        Assert.Equal(["plant/level", "plant/level"], _broker.Subscribed);
    }

    [Fact]
    public async Task A_value_the_runtime_cannot_store_is_logged_and_the_other_tags_go_on()
    {
        var broken = _tags.Add("broken", "plant/broken");
        var fine = _tags.Add("fine", "plant/fine");
        _tags.FailsFor = id => id == broken;
        await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/broken", "plant/fine"));

        await _broker.PublishAsync("plant/broken", "1");
        await _broker.PublishAsync("plant/fine", "2");

        Assert.True(await PublishedAsync(fine));
        Assert.True(await UntilAsync(() => _log.All().Any(entry => entry.Level == LogLevel.Warning && entry.Message == $"Could not store a value for tag {broken}")));
        Assert.Empty(Values(broken));
    }

    [Fact]
    public async Task A_value_the_runtime_refused_is_sent_again_once_it_takes_values_though_the_device_sends_nothing_new()
    {
        // A device may publish a state only when it changes; without sending it again the tag would keep its old live value.
        var state = _tags.Add("state", "plant/state");
        await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/state"));
        var before = Values(state).Count;
        var refused = 0;
        // only the device's message is refused, once
        _tags.FailsFor = id => id == state && Interlocked.Increment(ref refused) == 1;

        await _broker.PublishAsync("plant/state", "1");
        Assert.True(await UntilAsync(() => Volatile.Read(ref refused) >= 1));
        Assert.True(await PublishedAsync(state, before + 1));
        Assert.Equal("1", Values(state)[^1].Value.Value?.ToString());
        Assert.True(refused >= 2);
    }


    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public async Task A_write_goes_out_on_its_topic_with_the_quality_of_service_of_the_connection(int qos)
    {
        var link = await ConnectedAsync(qos: qos);

        var refusal = await link.PublishAsync("plant/setpoint", ScadexValue.From(12.5), default);

        Assert.Null(refusal);
        Assert.True(await UntilAsync(() => _broker.Received.Count == 1));
        Assert.Equal(new ReceivedMessage("plant/setpoint", "12.5", qos, false), Assert.Single(_broker.Received));
    }

    [Fact]
    public async Task A_quality_of_service_outside_zero_to_two_is_held_to_the_nearest()
    {
        var link = await ConnectedAsync(qos: 7);

        await link.PublishAsync("plant/a", ScadexValue.From(true), default);

        Assert.True(await UntilAsync(() => _broker.Received.Count == 1));
        Assert.Equal(2, Assert.Single(_broker.Received).Qos);
    }

    [Fact]
    public async Task Browsing_scans_every_topic_and_lists_what_was_seen_with_what_the_broker_kept()
    {
        _broker.Retain("plant/line1/temp", "21.5");
        _broker.Retain("plant/line1/state", "RUN");
        var link = await ConnectedAsync();

        var first = await link.BrowseAsync(default);
        await _broker.PublishAsync("plant/line2/temp", "19");
        Assert.True(await UntilAsync(() => link.TopicCount == 3));
        var second = await link.BrowseAsync(default);

        Assert.Equal(["plant/line1/state", "plant/line1/temp"], first.Select(topic => topic.Topic));
        Assert.Equal([("RUN", true), ("21.5", true)], first.Select(topic => (topic.Value, topic.Retained)));
        Assert.Equal(["plant/line1/state", "plant/line1/temp", "plant/line2/temp"], second.Select(topic => topic.Topic));
        Assert.False(second.Last().Retained);
        // The scan subscribes once, to everything, and keeps it while someone is looking.
        Assert.Equal(["#"], _broker.Subscribed);
    }

    [Fact]
    public async Task A_scan_shows_the_start_of_a_long_message_and_not_all_of_it()
    {
        _broker.Retain("plant/log", new string('z', 1000));
        var link = await ConnectedAsync();

        var topic = Assert.Single(await link.BrowseAsync(default));

        Assert.Equal(new string('z', 256), topic.Value);
    }

    [Fact]
    public async Task A_scan_can_be_limited_to_topics_and_leaves_out_filters_that_are_not_valid()
    {
        _broker.Retain("plant/a", "1");
        _broker.Retain("other/b", "2");
        var link = await ConnectedAsync(scanTopics: ["plant/#", "broken/#/x", "x+y"]);

        var topics = await link.BrowseAsync(default);

        Assert.Equal(["plant/#"], _broker.Subscribed);
        Assert.Equal(["plant/a"], topics.Select(topic => topic.Topic));
    }

    [Fact]
    public async Task A_scan_with_no_usable_topics_falls_back_to_everything()
    {
        var link = await ConnectedAsync(scanTopics: ["a/#/b"]);

        await link.BrowseAsync(default);

        Assert.Equal(["#"], _broker.Subscribed);
    }

    [Fact]
    public async Task Browsing_a_link_that_is_not_connected_says_nothing_and_does_not_wait()
    {
        _link = new MqttLink(Config(_broker.Url), _tags, _log);

        var started = Environment.TickCount64;
        var topics = await _link.BrowseAsync(default);

        Assert.Empty(topics);
        Assert.True(Environment.TickCount64 - started < 900, "it should not wait for retained messages that cannot come");
        Assert.Empty(_broker.Subscribed);
    }

    [Fact]
    public async Task A_lost_link_marks_its_tags_bad_keeping_the_last_value_and_recovers_by_itself()
    {
        _broker.Retain("plant/level", "7");
        var tag = _tags.Add("level", "plant/level", "number");
        var link = await ConnectedAsync();
        Assert.True(await PublishedAsync(tag));

        _broker.DropClients();

        // The loop looks again every five seconds.
        Assert.True(await UntilAsync(() => _log.Moves().Any(move => move.Message.EndsWith("connecting -> connected (the broker accepted the connection)", StringComparison.Ordinal)) && _broker.Connections.Count == 2, 30000));
        Assert.True(await UntilAsync(() => _tags.PublishedTo(tag).Count >= 4));

        // Marked bad before the first connection, a value from the broker's retained message, marked bad again when the link was lost
        // (with the value it had), and the retained message once more when the link came back.
        var history = _tags.PublishedTo(tag);
        Assert.Equal([ScadexQualityCode.Bad, ScadexQualityCode.Good, ScadexQualityCode.Bad, ScadexQualityCode.Good], history.Take(4).Select(entry => entry.Quality.Code));
        Assert.Equal(ScadexValueKind.Null, history[0].Value.Kind);
        Assert.Equal(7d, history[1].Value.Value);
        Assert.Equal(NotConnected, history[2].Quality.Detail);
        Assert.Equal(7d, history[2].Value.Value);
        Assert.Equal(7d, history[3].Value.Value);
        Assert.Equal(LinkState.Connected, link.State);
        Assert.Contains((LogLevel.Warning, "MQTT connection Plant broker: connected -> disconnected (the connection was lost)"), _log.Moves());
    }

    [Fact]
    public async Task Stopping_the_link_hangs_up_and_it_never_connects_again()
    {
        var tag = _tags.Add("level", "plant/level");
        var link = await ConnectedAsync();
        Assert.True(await SubscribedAsync("plant/level"));

        await link.DisposeAsync();
        _link = null;

        Assert.Equal(LinkState.Stopped, link.State);
        Assert.False(link.Connected);
        Assert.True(await UntilAsync(() => _broker.ClientCount == 0));
        await _broker.PublishAsync("plant/level", "1");
        Assert.Empty(Values(tag));
        Assert.Single(_broker.Connections);
    }

    [Fact]
    public async Task Stopping_a_link_that_never_started_is_fine()
    {
        var link = new MqttLink(Config(_broker.Url), _tags, _log);

        await link.DisposeAsync();

        Assert.Equal(LinkState.Stopped, link.State);
        Assert.Empty(_broker.Connections);
    }

    [Fact]
    public async Task Testing_a_connection_connects_once_with_a_client_of_its_own_and_reports_how_long_it_took()
    {
        var running = await ConnectedAsync();

        var (success, error, latency) = await MqttLink.TestAsync(Config(_broker.Url, username: "operator", password: "s3cret"), default);

        Assert.True(success);
        Assert.Null(error);
        Assert.True(latency >= 0);
        Assert.True(await UntilAsync(() => _broker.Connections.Count == 2));
        var test = _broker.Connections[1];
        Assert.StartsWith("scadex-test-", test.ClientId);
        Assert.Equal(("operator", "s3cret"), (test.Username, test.Password));
        // The running link is left as it was.
        Assert.Equal(LinkState.Connected, running.State);
        Assert.True(await UntilAsync(() => _broker.ClientCount == 1));
    }

    [Fact]
    public async Task Testing_a_connection_names_its_client_after_the_one_that_is_set()
    {
        var (success, _, _) = await MqttLink.TestAsync(Config(_broker.Url) with { ClientId = "plant-gateway" }, default);

        Assert.True(success);
        Assert.StartsWith("plant-gateway-test-", Assert.Single(_broker.Connections).ClientId);
    }

    [Fact]
    public async Task Testing_a_connection_the_broker_refuses_says_why()
    {
        _broker.Accepts = connect => connect.Password == "right";

        var (success, error, _) = await MqttLink.TestAsync(Config(_broker.Url, username: "operator", password: "wrong"), default);

        Assert.False(success);
        Assert.Contains("NotAuthorized", error);
    }

    [Fact]
    public async Task Testing_a_broker_nobody_listens_on_fails_at_once_with_the_reason()
    {
        var closed = new TcpListener(IPAddress.Loopback, 0);
        closed.Start();
        var port = ((IPEndPoint)closed.LocalEndpoint).Port;
        closed.Stop();

        var (success, error, latency) = await MqttLink.TestAsync(Config($"mqtt://127.0.0.1:{port}"), default);

        Assert.False(success);
        Assert.False(string.IsNullOrWhiteSpace(error));
        Assert.True(latency < 4000, $"took {latency} ms: {error}");
    }

    [Fact]
    public async Task Testing_an_address_that_is_not_a_broker_url_fails_with_the_reason_and_does_not_throw()
    {
        var (success, error, _) = await MqttLink.TestAsync(Config("http://broker"), default);

        Assert.False(success);
        Assert.Contains("Unsupported broker scheme", error);
    }

    [Fact]
    public async Task Testing_a_broker_that_never_answers_gives_up_after_about_five_seconds()
    {
        var silent = new TcpListener(IPAddress.Loopback, 0);
        silent.Start();
        try
        {
            var accepted = silent.AcceptTcpClientAsync();
            var started = Environment.TickCount64;

            var (success, error, _) = await MqttLink.TestAsync(Config($"mqtt://127.0.0.1:{((IPEndPoint)silent.LocalEndpoint).Port}"), default);

            Assert.False(success);
            // The text is MQTTnet's about the connection it closed on timeout, so only that there is one is held to.
            Assert.False(string.IsNullOrWhiteSpace(error));
            Assert.InRange(Environment.TickCount64 - started, 4000, 9000);
            (await accepted).Dispose();
        }
        finally
        {
            silent.Stop();
        }
    }

    [Fact]
    public async Task Testing_with_a_token_that_is_already_cancelled_is_cancelled_and_not_a_failed_test()
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => MqttLink.TestAsync(Config(_broker.Url), cancelled.Token));
    }
}
