using System.Globalization;
using System.Text;
using System.Text.Json;
using Scadex.Sdk.Tags;

namespace Scadex.Modules.Mqtt;

/// <summary>Converts between MQTT payloads and tag values, per a tag's payloadFormat binding.</summary>
internal static class MqttPayload
{
    public static (ScadexValue Value, ScadexQuality Quality) Decode(ReadOnlySpan<byte> payload, string? format)
    {
        var text = Encoding.UTF8.GetString(payload);
        switch (format)
        {
            case "number":
                return double.TryParse(text.Trim(), NumberStyles.Float, CultureInfo.InvariantCulture, out var number) && double.IsFinite(number)
                    ? Good(ScadexValue.From(number))
                    : Bad($"'{Clip(text)}' is not a number.");
            case "boolean":
                return text.Trim().ToLowerInvariant() switch
                {
                    "true" or "1" or "on" => Good(ScadexValue.From(true)),
                    "false" or "0" or "off" => Good(ScadexValue.From(false)),
                    _ => Bad($"'{Clip(text)}' is not a boolean."),
                };
            case "json":
                try
                {
                    using var document = JsonDocument.Parse(text);
                    var parsed = ScadexValue.FromJsonElement(document.RootElement.Clone());
                    return parsed is { Kind: ScadexValueKind.Double, Value: double scalar } && !double.IsFinite(scalar)
                        ? Bad($"'{Clip(text)}' is not a finite number.")
                        : Good(parsed);
                }
                catch (JsonException)
                {
                    return Bad($"'{Clip(text)}' is not JSON.");
                }
            default:
                return Good(ScadexValue.From(text));
        }
    }

    public static byte[] Encode(ScadexValue value) => Encoding.UTF8.GetBytes(value.Kind switch
    {
        ScadexValueKind.Null => "",
        ScadexValueKind.Boolean => (bool)value.Value! ? "true" : "false",
        ScadexValueKind.Double => ((double)value.Value!).ToString("R", CultureInfo.InvariantCulture),
        ScadexValueKind.Bytes => Convert.ToBase64String((byte[])value.Value!),
        _ => Convert.ToString(value.Value, CultureInfo.InvariantCulture) ?? "",
    });

    private static (ScadexValue, ScadexQuality) Good(ScadexValue value) => (value, ScadexQuality.Good);

    private static (ScadexValue, ScadexQuality) Bad(string detail) =>
        (ScadexValue.Null(), new ScadexQuality(ScadexQualityCode.Bad, detail));

    private static string Clip(string text) => text.Length <= 64 ? text : text[..64] + "…";
}
