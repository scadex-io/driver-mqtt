namespace Scadex.Modules.Mqtt;

/// <summary>MQTT topic filter rules, per the spec. A broker drops a client that subscribes to an invalid filter.</summary>
internal static class MqttTopics
{
    public static bool IsValidFilter(string? filter)
    {
        if (string.IsNullOrEmpty(filter) || filter.Contains('\0')) return false;
        var levels = filter.Split('/');
        for (var i = 0; i < levels.Length; i++)
        {
            var level = levels[i];
            if (level.Contains('#') && (level != "#" || i != levels.Length - 1)) return false;
            if (level.Contains('+') && level != "+") return false;
        }
        return true;
    }

    public static bool Matches(string topic, string filter)
    {
        // Wildcards at the first level don't reach system topics such as $SYS.
        if (topic.StartsWith('$') && (filter.StartsWith('#') || filter.StartsWith('+'))) return false;

        var topicLevels = topic.Split('/');
        var filterLevels = filter.Split('/');
        for (var i = 0; i < filterLevels.Length; i++)
        {
            // "a/#" also matches its parent, "a".
            if (filterLevels[i] == "#") return true;
            if (i >= topicLevels.Length) return false;
            if (filterLevels[i] != "+" && filterLevels[i] != topicLevels[i]) return false;
        }
        return topicLevels.Length == filterLevels.Length;
    }
}
