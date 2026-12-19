namespace Scadex.Modules.Mqtt.Tests;

/// <summary>The topic filter rules of the MQTT spec, as the driver applies them to its tags and to the scan.</summary>
public sealed class MqttTopicsTests
{
    [Theory]
    [InlineData("a", true)]
    [InlineData("a/b", true)]
    [InlineData("a/+/c", true)]
    [InlineData("a/#", true)]
    [InlineData("#", true)]
    [InlineData("+", true)]
    [InlineData("+/+", true)]
    [InlineData("+/#", true)]
    [InlineData("/", true)]
    [InlineData("/a", true)]
    [InlineData("a/", true)]
    [InlineData("a//b", true)]
    [InlineData("$SYS/#", true)]
    [InlineData("$SYS/broker/+/clients", true)]
    [InlineData("plant/line 1/temp", true)]
    [InlineData("anlæg/måling/°C", true)]
    [InlineData("sport/tennis/player1/#", true)]
    public void A_filter_the_spec_allows_is_valid(string filter, bool valid)
    {
        Assert.Equal(valid, MqttTopics.IsValidFilter(filter));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("a/b#")]
    [InlineData("a/#/b")]
    [InlineData("#/")]
    [InlineData("#/a")]
    [InlineData("##")]
    [InlineData("a+/b")]
    [InlineData("a/+b")]
    [InlineData("a/b+")]
    [InlineData("++")]
    [InlineData("sport/tennis#")]
    [InlineData("sport/#/ranking")]
    [InlineData("a/b\0c")]
    [InlineData("\0")]
    public void A_filter_the_spec_forbids_is_not(string? filter)
    {
        Assert.False(MqttTopics.IsValidFilter(filter));
    }

    [Theory]
    // The same level.
    [InlineData("a/b", "a/b", true)]
    [InlineData("a/b", "a/c", false)]
    [InlineData("a/b", "A/b", false)]
    [InlineData("a/b/c", "a/b", false)]
    [InlineData("a", "a/b", false)]
    // One level.
    [InlineData("a/b", "a/+", true)]
    [InlineData("a/b/c", "a/+", false)]
    [InlineData("a/b/c", "a/+/c", true)]
    [InlineData("a/b/d", "a/+/c", false)]
    [InlineData("a", "a/+", false)]
    [InlineData("a/", "a/+", true)]
    [InlineData("a//b", "a/+/b", true)]
    [InlineData("/a", "+/a", true)]
    [InlineData("/finance", "+/+", true)]
    [InlineData("/finance", "/+", true)]
    [InlineData("/finance", "+", false)]
    // The rest.
    [InlineData("a/b/c", "a/#", true)]
    [InlineData("a/b", "a/#", true)]
    [InlineData("a", "a/#", true)]
    [InlineData("b/c", "a/#", false)]
    [InlineData("a/b", "a/+/#", true)]
    [InlineData("a", "a/+/#", false)]
    [InlineData("a/b/c/d", "a/+/#", true)]
    [InlineData("anything/at/all", "#", true)]
    [InlineData("x", "#", true)]
    // The spec's own examples.
    [InlineData("sport/tennis/player1", "sport/tennis/player1/#", true)]
    [InlineData("sport/tennis/player1/ranking", "sport/tennis/player1/#", true)]
    [InlineData("sport/tennis/player1/score/wimbledon", "sport/tennis/player1/#", true)]
    [InlineData("sport/tennis/player1", "sport/tennis/+", true)]
    [InlineData("sport/tennis/player1/ranking", "sport/tennis/+", false)]
    [InlineData("sport", "sport/+", false)]
    [InlineData("sport/", "sport/+", true)]
    // Topics that start with a dollar sign are the broker's own: a wildcard in the first level does not reach them.
    [InlineData("$SYS/x", "#", false)]
    [InlineData("$SYS/x", "+/x", false)]
    [InlineData("$SYS/x", "+/#", false)]
    [InlineData("$SYS/x", "$SYS/#", true)]
    [InlineData("$SYS/x", "$SYS/+", true)]
    [InlineData("$SYS/monitor/Clients", "$SYS/monitor/+", true)]
    [InlineData("$SYS/monitor/Clients", "+/monitor/Clients", false)]
    [InlineData("a/$SYS", "a/#", true)]
    [InlineData("a/$SYS", "a/+", true)]
    public void A_topic_matches_a_filter_the_way_the_spec_says(string topic, string filter, bool expected)
    {
        Assert.Equal(expected, MqttTopics.Matches(topic, filter));
    }

    [Fact]
    public void A_filter_without_wildcards_matches_only_its_own_topic()
    {
        foreach (var topic in new[] { "a", "a/b", "/", "a//b", "plant/line 1/temp" })
        {
            Assert.True(MqttTopics.Matches(topic, topic));
            Assert.False(MqttTopics.Matches(topic + "/x", topic));
            Assert.False(MqttTopics.Matches(topic, topic + "/x"));
        }
    }

    [Fact]
    public void The_filter_that_matches_everything_is_valid_and_matches_every_ordinary_topic()
    {
        Assert.True(MqttTopics.IsValidFilter("#"));
        foreach (var topic in new[] { "a", "a/b/c", "/", "//", "plant/line 1/temp" })
            Assert.True(MqttTopics.Matches(topic, "#"));
    }
}
