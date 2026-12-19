using System.Globalization;
using System.Text;
using Scadex.Sdk.Tags;

namespace Scadex.Modules.Mqtt.Tests;

/// <summary>What a message's bytes become as a tag value, per the payload format the tag asks for, and the way back for a write.</summary>
public sealed class MqttPayloadTests
{
    private static (ScadexValue Value, ScadexQuality Quality) Decode(string payload, string? format) =>
        MqttPayload.Decode(Encoding.UTF8.GetBytes(payload), format);

    private static string Encoded(ScadexValue value) => Encoding.UTF8.GetString(MqttPayload.Encode(value));

    [Theory]
    [InlineData(null)]
    [InlineData("raw")]
    [InlineData("text")]
    [InlineData("a format nobody knows")]
    [InlineData("")]
    public void Any_format_that_is_not_a_known_one_keeps_the_payload_as_text(string? format)
    {
        var (value, quality) = Decode("21.5", format);

        Assert.Equal(ScadexValueKind.String, value.Kind);
        Assert.Equal("21.5", value.Value);
        Assert.Equal(ScadexQualityCode.Good, quality.Code);
    }

    [Fact]
    public void An_empty_payload_is_an_empty_string_and_not_a_missing_value()
    {
        var (value, quality) = Decode("", "raw");

        Assert.Equal(ScadexValueKind.String, value.Kind);
        Assert.Equal("", value.Value);
        Assert.Equal(ScadexQualityCode.Good, quality.Code);
    }

    [Fact]
    public void Text_that_is_not_utf8_still_decodes_and_does_not_throw()
    {
        var (value, quality) = MqttPayload.Decode(new byte[] { 0x61, 0xFF, 0xFE, 0x62 }, "raw");

        Assert.Equal(ScadexQualityCode.Good, quality.Code);
        Assert.StartsWith("a", (string)value.Value!);
        Assert.EndsWith("b", (string)value.Value!);
    }

    [Fact]
    public void Multibyte_text_survives_the_trip()
    {
        Assert.Equal("Temperatur 21,5 °C – Pumpe", Decode("Temperatur 21,5 °C – Pumpe", "raw").Value.Value);
    }

    [Theory]
    [InlineData("21.5", 21.5)]
    [InlineData("0", 0d)]
    [InlineData("-3", -3d)]
    [InlineData("+7", 7d)]
    [InlineData(" -3 ", -3d)]
    [InlineData("\t12\r\n", 12d)]
    [InlineData("1e3", 1000d)]
    [InlineData("1E-2", 0.01)]
    [InlineData(".5", 0.5)]
    [InlineData("5.", 5d)]
    [InlineData("1234567890123", 1234567890123d)]
    public void A_number_payload_is_read_with_a_dot_and_whatever_surrounds_it_is_trimmed(string payload, double expected)
    {
        var (value, quality) = Decode(payload, "number");

        Assert.Equal(ScadexValueKind.Double, value.Kind);
        Assert.Equal(expected, value.Value);
        Assert.Equal(ScadexQualityCode.Good, quality.Code);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("abc")]
    [InlineData("1,5")]
    [InlineData("1 000")]
    [InlineData("0x10")]
    [InlineData("12abc")]
    [InlineData("NaN")]
    [InlineData("Infinity")]
    [InlineData("-Infinity")]
    [InlineData("1e999")]
    [InlineData("true")]
    public void A_number_payload_that_is_not_a_finite_number_is_bad_quality_with_no_value(string payload)
    {
        var (value, quality) = Decode(payload, "number");

        Assert.Equal(ScadexQualityCode.Bad, quality.Code);
        Assert.Equal(ScadexValueKind.Null, value.Kind);
        Assert.Contains("is not a number", quality.Detail);
    }

    [Fact]
    public void Numbers_are_read_the_same_whatever_the_gateways_culture_is()
    {
        var before = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = new CultureInfo("de-DE");

            Assert.Equal(1234.5, Decode("1234.5", "number").Value.Value);
            Assert.Equal(ScadexQualityCode.Bad, Decode("1234,5", "number").Quality.Code);
            Assert.Equal("1234.5", Encoded(ScadexValue.From(1234.5)));
        }
        finally
        {
            CultureInfo.CurrentCulture = before;
        }
    }

    [Theory]
    [InlineData("true", true)]
    [InlineData("TRUE", true)]
    [InlineData("True", true)]
    [InlineData(" on ", true)]
    [InlineData("ON", true)]
    [InlineData("1", true)]
    [InlineData("false", false)]
    [InlineData("False", false)]
    [InlineData("OFF", false)]
    [InlineData("off", false)]
    [InlineData("0", false)]
    [InlineData("\n0\n", false)]
    public void A_boolean_payload_accepts_the_common_spellings_in_any_case(string payload, bool expected)
    {
        var (value, quality) = Decode(payload, "boolean");

        Assert.Equal(ScadexValueKind.Boolean, value.Kind);
        Assert.Equal(expected, value.Value);
        Assert.Equal(ScadexQualityCode.Good, quality.Code);
    }

    [Theory]
    [InlineData("")]
    [InlineData("yes")]
    [InlineData("no")]
    [InlineData("maybe")]
    [InlineData("2")]
    [InlineData("-1")]
    [InlineData("1.0")]
    [InlineData("t")]
    public void A_boolean_payload_nobody_can_read_is_bad_quality(string payload)
    {
        var (value, quality) = Decode(payload, "boolean");

        Assert.Equal(ScadexQualityCode.Bad, quality.Code);
        Assert.Equal(ScadexValueKind.Null, value.Kind);
        Assert.Contains("is not a boolean", quality.Detail);
    }

    [Theory]
    [InlineData("42", ScadexValueKind.Int64, 42L)]
    [InlineData("-7", ScadexValueKind.Int64, -7L)]
    [InlineData("9223372036854775807", ScadexValueKind.Int64, long.MaxValue)]
    [InlineData("18446744073709551615", ScadexValueKind.UInt64, ulong.MaxValue)]
    [InlineData("1.5", ScadexValueKind.Double, 1.5)]
    [InlineData("1e3", ScadexValueKind.Double, 1000d)]
    [InlineData("true", ScadexValueKind.Boolean, true)]
    [InlineData(" false ", ScadexValueKind.Boolean, false)]
    [InlineData("\"abc\"", ScadexValueKind.String, "abc")]
    [InlineData("\"\"", ScadexValueKind.String, "")]
    public void A_json_scalar_keeps_the_kind_it_was_written_as(string payload, ScadexValueKind kind, object expected)
    {
        var (value, quality) = Decode(payload, "json");

        Assert.Equal(kind, value.Kind);
        Assert.Equal(expected, value.Value);
        Assert.Equal(ScadexQualityCode.Good, quality.Code);
    }

    [Fact]
    public void A_json_null_is_a_good_null()
    {
        var (value, quality) = Decode("null", "json");

        Assert.Equal(ScadexValueKind.Null, value.Kind);
        Assert.Equal(ScadexQualityCode.Good, quality.Code);
    }

    [Fact]
    public void A_json_object_or_array_stays_json_text_as_it_was_sent()
    {
        var (value, quality) = Decode("{\"a\": [1, 2], \"b\": {\"c\": null}}", "json");

        Assert.Equal(ScadexValueKind.Json, value.Kind);
        Assert.Equal("{\"a\": [1, 2], \"b\": {\"c\": null}}", value.Value);
        Assert.Equal(ScadexQualityCode.Good, quality.Code);
        Assert.Equal(ScadexValueKind.Json, Decode("[1,2,3]", "json").Value.Kind);
        Assert.Equal("[]", Decode("[]", "json").Value.Value);
    }

    [Theory]
    [InlineData("")]
    [InlineData("{oops")]
    [InlineData("{'a':1}")]
    [InlineData("21.5 degrees")]
    [InlineData("[1,2,")]
    [InlineData("undefined")]
    [InlineData("1 2")]
    public void A_payload_that_is_not_json_is_bad_quality(string payload)
    {
        var (value, quality) = Decode(payload, "json");

        Assert.Equal(ScadexQualityCode.Bad, quality.Code);
        Assert.Equal(ScadexValueKind.Null, value.Kind);
        Assert.Contains("is not JSON", quality.Detail);
    }

    [Theory]
    [InlineData("1e999")]
    [InlineData("-1e999")]
    public void A_json_number_too_big_for_a_double_is_bad_quality_not_infinity(string payload)
    {
        var (value, quality) = Decode(payload, "json");

        Assert.Equal(ScadexQualityCode.Bad, quality.Code);
        Assert.Equal(ScadexValueKind.Null, value.Kind);
        Assert.Contains("not a finite number", quality.Detail);
    }

    [Fact]
    public void The_text_in_a_bad_quality_detail_is_cut_to_sixty_four_characters()
    {
        var long_ = new string('x', 200);

        var detail = Decode(long_, "number").Quality.Detail!;

        Assert.Equal($"'{new string('x', 64)}…' is not a number.", detail);
        Assert.Equal("'abc' is not a number.", Decode("abc", "number").Quality.Detail);
        Assert.Equal($"'{new string('y', 64)}' is not a boolean.", Decode(new string('y', 64), "boolean").Quality.Detail);
    }

    [Fact]
    public void A_write_is_encoded_as_plain_text_with_a_dot_for_a_decimal_point()
    {
        Assert.Equal("1.5", Encoded(ScadexValue.From(1.5)));
        Assert.Equal("-0.25", Encoded(ScadexValue.From(-0.25)));
        Assert.Equal("100", Encoded(ScadexValue.From(100d)));
        Assert.Equal("true", Encoded(ScadexValue.From(true)));
        Assert.Equal("false", Encoded(ScadexValue.From(false)));
        Assert.Equal("-12", Encoded(ScadexValue.From(-12L)));
        Assert.Equal("18446744073709551615", Encoded(ScadexValue.From(ulong.MaxValue)));
        Assert.Equal("hello world", Encoded(ScadexValue.From("hello world")));
        Assert.Equal("", Encoded(ScadexValue.From("")));
        Assert.Equal("", Encoded(ScadexValue.Null()));
        Assert.Equal("{\"a\":1}", Encoded(ScadexValue.FromJson("{\"a\":1}")));
    }

    [Fact]
    public void Bytes_are_written_as_base64_and_a_double_keeps_every_digit()
    {
        Assert.Equal("AQID/w==", Encoded(ScadexValue.From(new byte[] { 1, 2, 3, 255 })));
        Assert.Equal("0.1", Encoded(ScadexValue.From(0.1)));
        Assert.Equal(0.1 + 0.2, double.Parse(Encoded(ScadexValue.From(0.1 + 0.2)), CultureInfo.InvariantCulture));
        Assert.Equal("NaN", Encoded(ScadexValue.From(double.NaN)));
    }

    [Fact]
    public void Text_is_written_as_utf8()
    {
        Assert.Equal(new byte[] { 0xC2, 0xB0, 0x43 }, MqttPayload.Encode(ScadexValue.From("°C")));
    }

    [Theory]
    [InlineData(21.5, "number")]
    [InlineData(-0.001, "number")]
    [InlineData(1e21, "number")]
    [InlineData(123456789.123456789, "number")]
    public void A_number_that_is_written_reads_back_the_same(double number, string format)
    {
        var (value, _) = Decode(Encoded(ScadexValue.From(number)), format);

        Assert.Equal(number, value.Value);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_boolean_that_is_written_reads_back_the_same(bool flag)
    {
        Assert.Equal(flag, Decode(Encoded(ScadexValue.From(flag)), "boolean").Value.Value);
        Assert.Equal(flag, Decode(Encoded(ScadexValue.From(flag)), "json").Value.Value);
    }
}
