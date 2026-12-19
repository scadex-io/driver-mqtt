using Microsoft.Extensions.Logging;
using static Scadex.Modules.Mqtt.Tests.MqttTestHelpers;

namespace Scadex.Modules.Mqtt.Tests;

/// <summary>The words a connection's link reports for itself, and the moves it makes between them. No broker needed.</summary>
public sealed class LinkStateTests
{
    [Fact]
    public void The_states_keep_the_words_the_status_shows()
    {
        Assert.Equal(["connecting", "connected", "disconnected", "stopped"], Enum.GetValues<LinkState>().Select(LinkStates.Wire));
    }

    [Fact]
    public void A_state_without_a_word_is_a_mistake_and_not_a_blank()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => LinkStates.Wire((LinkState)99));
    }

    [Fact]
    public void A_stopped_link_stays_stopped_and_one_that_is_up_can_only_be_lost_or_stopped()
    {
        foreach (var to in Enum.GetValues<LinkState>())
            Assert.False(LinkStates.CanMove(LinkState.Stopped, to));
        Assert.False(LinkStates.CanMove(LinkState.Connected, LinkState.Connecting));
        Assert.True(LinkStates.CanMove(LinkState.Connected, LinkState.Disconnected));
        Assert.True(LinkStates.CanMove(LinkState.Disconnected, LinkState.Connecting));
        Assert.False(LinkStates.CanMove(LinkState.Disconnected, LinkState.Connected));
        Assert.True(LinkStates.CanMove(LinkState.Connecting, LinkState.Connected));
    }

    [Theory]
    [InlineData("Connecting", "Connected", true)]
    [InlineData("Connecting", "Disconnected", true)]
    [InlineData("Connecting", "Stopped", true)]
    [InlineData("Connecting", "Connecting", false)]
    [InlineData("Connected", "Disconnected", true)]
    [InlineData("Connected", "Stopped", true)]
    [InlineData("Connected", "Connecting", false)]
    [InlineData("Connected", "Connected", false)]
    [InlineData("Disconnected", "Connecting", true)]
    [InlineData("Disconnected", "Stopped", true)]
    [InlineData("Disconnected", "Connected", false)]
    [InlineData("Disconnected", "Disconnected", false)]
    [InlineData("Stopped", "Connecting", false)]
    [InlineData("Stopped", "Connected", false)]
    [InlineData("Stopped", "Disconnected", false)]
    [InlineData("Stopped", "Stopped", false)]
    public void Every_move_is_allowed_or_not_by_the_table(string from, string to, bool allowed)
    {
        Assert.Equal(allowed, LinkStates.CanMove(Enum.Parse<LinkState>(from), Enum.Parse<LinkState>(to)));
    }

    [Theory]
    [InlineData("Connected", "Disconnected", LogLevel.Warning)]
    [InlineData("Connecting", "Connected", LogLevel.Information)]
    [InlineData("Disconnected", "Stopped", LogLevel.Information)]
    [InlineData("Connecting", "Stopped", LogLevel.Information)]
    [InlineData("Connecting", "Disconnected", LogLevel.Debug)]
    [InlineData("Disconnected", "Connecting", LogLevel.Debug)]
    public void A_loss_is_a_warning_a_recovery_or_an_end_is_information_and_a_retry_is_only_debug(string from, string to, LogLevel level)
    {
        Assert.Equal(level, LinkStates.LevelOf(Enum.Parse<LinkState>(from), Enum.Parse<LinkState>(to)));
    }

    [Fact]
    public async Task A_new_link_is_connecting_and_logs_its_moves_the_way_the_status_says_them()
    {
        var log = new LevelLogger();
        var link = new MqttLink(Config("mqtt://host", name: "Plant broker"), new FakeMqttTags(), log);
        Assert.Equal(LinkState.Connecting, link.State);

        link.Transition(LinkState.Connected, "the broker accepted the connection");
        link.Transition(LinkState.Disconnected, "the connection was lost");
        link.Transition(LinkState.Connecting, "trying to connect");
        await link.DisposeAsync();

        Assert.Equal(
            [
                (LogLevel.Information, "MQTT connection Plant broker: connecting -> connected (the broker accepted the connection)"),
                (LogLevel.Warning, "MQTT connection Plant broker: connected -> disconnected (the connection was lost)"),
                (LogLevel.Debug, "MQTT connection Plant broker: disconnected -> connecting (trying to connect)"),
                (LogLevel.Information, "MQTT connection Plant broker: connecting -> stopped (the link was shut down)"),
            ],
            log.Moves());
    }

    [Fact]
    public async Task A_move_the_table_does_not_allow_and_a_move_to_the_state_it_is_in_change_and_log_nothing()
    {
        var log = new LevelLogger();
        var link = new MqttLink(Config("mqtt://host"), new FakeMqttTags(), log);
        link.Transition(LinkState.Connected, "up");
        var changedAt = link.StateChangedAt;

        link.Transition(LinkState.Connected, "again");
        link.Transition(LinkState.Connecting, "no such move");

        Assert.Equal(LinkState.Connected, link.State);
        Assert.Equal(changedAt, link.StateChangedAt);
        Assert.Single(log.Moves());
        await link.DisposeAsync();
    }

    [Fact]
    public async Task A_stopped_link_stays_stopped_whatever_it_is_told_afterwards()
    {
        var log = new LevelLogger();
        var link = new MqttLink(Config("mqtt://host"), new FakeMqttTags(), log);

        await link.DisposeAsync();
        link.Transition(LinkState.Connecting, "after the end");
        link.Transition(LinkState.Connected, "after the end");

        Assert.Equal(LinkState.Stopped, link.State);
        Assert.Single(log.Moves());
    }

    [Fact]
    public async Task The_time_a_state_began_moves_forward_with_each_move()
    {
        var link = new MqttLink(Config("mqtt://host"), new FakeMqttTags(), new LevelLogger());
        var created = link.StateChangedAt;

        await Task.Delay(5);
        link.Transition(LinkState.Connected, "up");

        Assert.True(link.StateChangedAt > created);
        await link.DisposeAsync();
    }
}
