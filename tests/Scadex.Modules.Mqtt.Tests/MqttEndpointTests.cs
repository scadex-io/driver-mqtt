namespace Scadex.Modules.Mqtt.Tests;

/// <summary>The broker address an operator types, and what the driver makes of it.</summary>
public sealed class MqttEndpointTests
{
    [Theory]
    [InlineData("mqtt://broker", "broker", 1883, false)]
    [InlineData("mqtt://broker:1884", "broker", 1884, false)]
    [InlineData("mqtt://broker:1883", "broker", 1883, false)]
    [InlineData("tcp://broker", "broker", 1883, false)]
    [InlineData("tcp://broker:1883", "broker", 1883, false)]
    [InlineData("MQTT://Broker", "broker", 1883, false)]
    [InlineData("mqtts://broker", "broker", 8883, true)]
    [InlineData("mqtts://broker:9000", "broker", 9000, true)]
    [InlineData("ssl://broker", "broker", 8883, true)]
    [InlineData("tls://broker:8884", "broker", 8884, true)]
    [InlineData("mqtt://127.0.0.1:1", "127.0.0.1", 1, false)]
    [InlineData("mqtt://[::1]:1883", "[::1]", 1883, false)]
    [InlineData("mqtt://plant-broker.example.com:1883/ignored/path", "plant-broker.example.com", 1883, false)]
    public void A_broker_address_resolves_its_host_port_and_whether_it_is_encrypted(string url, string host, int port, bool tls)
    {
        var endpoint = MqttEndpoint.Parse(url);

        Assert.Equal((host, port, tls, (string?)null), (endpoint.Host, endpoint.Port, endpoint.Tls, endpoint.WebSocketUri));
    }

    [Theory]
    [InlineData("ws://broker:8083/mqtt", false, "ws://broker:8083/mqtt")]
    [InlineData("wss://broker:8084/mqtt", true, "wss://broker:8084/mqtt")]
    [InlineData("WS://Broker:8083/", false, "ws://broker:8083/")]
    public void A_web_socket_address_keeps_the_whole_address_for_the_client(string url, bool tls, string socket)
    {
        var endpoint = MqttEndpoint.Parse(url);

        Assert.Equal(tls, endpoint.Tls);
        Assert.Equal(socket, endpoint.WebSocketUri);
    }

    [Fact]
    public void A_web_socket_address_without_a_port_uses_the_ports_of_the_web()
    {
        Assert.Equal(80, MqttEndpoint.Parse("ws://broker/mqtt").Port);
        Assert.Equal(443, MqttEndpoint.Parse("wss://broker/mqtt").Port);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("broker")]
    [InlineData("broker:1883")]
    [InlineData("not a url")]
    [InlineData("mqtt://")]
    [InlineData("/just/a/path")]
    public void Something_that_is_not_an_address_is_refused_with_an_example(string url)
    {
        var refused = Assert.Throws<ArgumentException>(() => MqttEndpoint.Parse(url));

        Assert.Contains("is not a broker URL", refused.Message);
    }

    [Theory]
    [InlineData("http://broker")]
    [InlineData("https://broker")]
    [InlineData("ftp://broker")]
    [InlineData("amqp://broker:5672")]
    public void A_scheme_the_driver_does_not_speak_is_refused_and_the_ones_it_does_are_named(string url)
    {
        var refused = Assert.Throws<ArgumentException>(() => MqttEndpoint.Parse(url));

        Assert.Contains("Unsupported broker scheme", refused.Message);
        Assert.Contains("mqtt, mqtts, ws, or wss", refused.Message);
    }

    [Theory]
    [InlineData("mqtt://user:secret@broker:1883")]
    [InlineData("mqtt://user@broker")]
    [InlineData("mqtts://:secret@broker")]
    [InlineData("wss://user:secret@broker/mqtt")]
    public void A_login_in_the_address_is_refused_so_it_cannot_leak_through_the_address(string url)
    {
        var refused = Assert.Throws<ArgumentException>(() => MqttEndpoint.Parse(url));

        Assert.Contains("own fields", refused.Message);
        Assert.DoesNotContain("secret", refused.Message);
    }
}
