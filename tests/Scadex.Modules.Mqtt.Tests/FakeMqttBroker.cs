using System.Net;
using System.Net.Sockets;
using System.Text;

namespace Scadex.Modules.Mqtt.Tests;

/// <summary>What a client said in its CONNECT packet.</summary>
internal sealed record ConnectInfo(string ClientId, string? Username, string? Password, int ProtocolLevel, bool CleanSession);

/// <summary>A message a client published to the broker.</summary>
internal sealed record ReceivedMessage(string Topic, string Payload, int Qos, bool Retain);

/// <summary>
/// A small MQTT broker on a loopback port, enough to put a client through its paces: it speaks 3.1.1 and 5.0, accepts or refuses a login,
/// keeps subscriptions and retained messages, forwards what is published to whoever subscribed, and can drop every client on purpose.
/// It records what the clients did, so a test can ask what the driver sent.
/// </summary>
internal sealed class FakeMqttBroker : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly object _gate = new();
    private readonly List<Session> _sessions = [];
    private readonly List<ConnectInfo> _connections = [];
    private readonly List<ReceivedMessage> _received = [];
    private readonly List<string> _subscribed = [];
    private readonly List<string> _unsubscribed = [];
    private readonly Dictionary<string, byte[]> _retained = new(StringComparer.Ordinal);
    private readonly Task _accepting;

    public FakeMqttBroker()
    {
        _listener.Start();
        _accepting = Task.Run(AcceptAsync);
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public string Url => $"mqtt://127.0.0.1:{Port}";

    /// <summary>Decides whether a login is let in. Everyone is, until a test says otherwise.</summary>
    public Func<ConnectInfo, bool> Accepts { get; set; } = _ => true;

    /// <summary>Every CONNECT, in order, accepted or not.</summary>
    public IReadOnlyList<ConnectInfo> Connections { get { lock (_gate) return [.. _connections]; } }

    /// <summary>Every message a client published, in order.</summary>
    public IReadOnlyList<ReceivedMessage> Received { get { lock (_gate) return [.. _received]; } }

    /// <summary>Every filter of every SUBSCRIBE, in order, repeats included.</summary>
    public IReadOnlyList<string> Subscribed { get { lock (_gate) return [.. _subscribed]; } }

    public IReadOnlyList<string> Unsubscribed { get { lock (_gate) return [.. _unsubscribed]; } }

    /// <summary>The clients that are connected now.</summary>
    public int ClientCount { get { lock (_gate) return _sessions.Count(session => session.Accepted && !session.Closed); } }

    /// <summary>The filters that connected clients hold now.</summary>
    public IReadOnlyList<string> ActiveFilters()
    {
        lock (_gate) return [.. _sessions.Where(session => !session.Closed).SelectMany(session => session.Filters()).Distinct(StringComparer.Ordinal)];
    }

    /// <summary>Keeps a message for whoever subscribes next, as a client's retained publish would.</summary>
    public void Retain(string topic, string payload)
    {
        lock (_gate) _retained[topic] = Encoding.UTF8.GetBytes(payload);
    }

    /// <summary>Sends a message to every client whose subscription matches, as if another client had published it.</summary>
    public Task PublishAsync(string topic, string payload, bool retain = false) => PublishAsync(topic, Encoding.UTF8.GetBytes(payload), retain);

    public async Task PublishAsync(string topic, byte[] payload, bool retain = false)
    {
        Session[] targets;
        lock (_gate)
        {
            if (retain) _retained[topic] = payload;
            targets = [.. _sessions.Where(session => session.Accepted && !session.Closed && session.Filters().Any(filter => Matches(topic, filter)))];
        }
        foreach (var session in targets) await session.SendPublishAsync(topic, payload, retained: false);
    }

    /// <summary>Hangs up on every client without a word, as a network failure would.</summary>
    public void DropClients()
    {
        Session[] sessions;
        lock (_gate) sessions = [.. _sessions];
        foreach (var session in sessions) session.Close();
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (!_stop.IsCancellationRequested)
            {
                var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                var session = new Session(this, client);
                lock (_gate) _sessions.Add(session);
                _ = Task.Run(() => session.RunAsync(_stop.Token));
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or ObjectDisposedException or SocketException)
        {
            // Shutting down.
        }
    }

    private int _disposed;

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
        await _stop.CancelAsync();
        _listener.Stop();
        DropClients();
        try { await _accepting; } catch (Exception) { }
        _stop.Dispose();
    }

    /// <summary>Topic filter matching, written out here so the tests do not lean on the code they check.</summary>
    internal static bool Matches(string topic, string filter)
    {
        var topicLevels = topic.Split('/');
        var filterLevels = filter.Split('/');
        for (var i = 0; i < filterLevels.Length; i++)
        {
            if (filterLevels[i] == "#") return true;
            if (i >= topicLevels.Length) return false;
            if (filterLevels[i] != "+" && filterLevels[i] != topicLevels[i]) return false;
        }
        return topicLevels.Length == filterLevels.Length;
    }

    private sealed class Session(FakeMqttBroker broker, TcpClient client)
    {
        private readonly SemaphoreSlim _write = new(1, 1);
        private readonly List<string> _filters = [];
        private int _level = 4;

        public bool Accepted { get; private set; }
        public volatile bool Closed;

        public string[] Filters()
        {
            lock (_filters) return [.. _filters];
        }

        public void Close()
        {
            Closed = true;
            try { client.Close(); } catch (Exception) { }
        }

        public async Task RunAsync(CancellationToken ct)
        {
            try
            {
                var stream = client.GetStream();
                while (!ct.IsCancellationRequested)
                {
                    var first = new byte[1];
                    if (await stream.ReadAsync(first, ct) == 0) break;
                    var length = 0;
                    var shift = 0;
                    var one = new byte[1];
                    while (true)
                    {
                        await stream.ReadExactlyAsync(one, ct);
                        length |= (one[0] & 0x7F) << shift;
                        if ((one[0] & 0x80) == 0) break;
                        shift += 7;
                    }
                    var body = new byte[length];
                    await stream.ReadExactlyAsync(body, ct);
                    if (!await HandleAsync(first[0], new Reader(body)) || Closed) break;
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or IOException or ObjectDisposedException or SocketException or EndOfStreamException)
            {
                // The client went away.
            }
            finally
            {
                Close();
            }
        }

        private async Task<bool> HandleAsync(byte header, Reader packet)
        {
            switch (header >> 4)
            {
                case 1:
                    return await ConnectAsync(packet);
                case 3:
                    await PublishedAsync(header, packet);
                    return true;
                case 6:
                    await SendAsync([0x70, 0x02, .. packet.Bytes(2)]);
                    return true;
                case 8:
                    await SubscribeAsync(packet);
                    return true;
                case 10:
                    await UnsubscribeAsync(packet);
                    return true;
                case 12:
                    await SendAsync([0xD0, 0x00]);
                    return true;
                case 14:
                    return false;
                default:
                    return true;
            }
        }

        private async Task<bool> ConnectAsync(Reader packet)
        {
            packet.String();
            _level = packet.Byte();
            var flags = packet.Byte();
            packet.UInt16();
            if (_level == 5) packet.Skip(packet.VarInt());
            var clientId = packet.String();
            if ((flags & 0x04) != 0)
            {
                if (_level == 5) packet.Skip(packet.VarInt());
                packet.String();
                packet.Skip(packet.UInt16());
            }
            var user = (flags & 0x80) != 0 ? packet.String() : null;
            var password = (flags & 0x40) != 0 ? Encoding.UTF8.GetString(packet.Bytes(packet.UInt16())) : null;
            var info = new ConnectInfo(clientId, user, password, _level, (flags & 0x02) != 0);
            lock (broker._gate) broker._connections.Add(info);

            if (!broker.Accepts(info))
            {
                // 5 (not authorized) in 3.1.1, 0x87 in 5.0.
                await SendAsync(_level == 5 ? [0x20, 0x03, 0x00, 0x87, 0x00] : [0x20, 0x02, 0x00, 0x05]);
                return false;
            }
            Accepted = true;
            await SendAsync(_level == 5 ? [0x20, 0x03, 0x00, 0x00, 0x00] : [0x20, 0x02, 0x00, 0x00]);
            return true;
        }

        private async Task PublishedAsync(byte header, Reader packet)
        {
            var qos = (header >> 1) & 3;
            var retain = (header & 1) != 0;
            var topic = packet.String();
            var id = qos > 0 ? packet.Bytes(2) : [];
            if (_level == 5) packet.Skip(packet.VarInt());
            var payload = packet.Rest();
            lock (broker._gate)
            {
                broker._received.Add(new ReceivedMessage(topic, Encoding.UTF8.GetString(payload), qos, retain));
                if (retain)
                {
                    if (payload.Length == 0) broker._retained.Remove(topic);
                    else broker._retained[topic] = payload;
                }
            }
            if (qos == 1) await SendAsync([0x40, 0x02, .. id]);
            if (qos == 2) await SendAsync([0x50, 0x02, .. id]);
            await broker.PublishAsync(topic, payload);
        }

        private async Task SubscribeAsync(Reader packet)
        {
            var id = packet.Bytes(2);
            if (_level == 5) packet.Skip(packet.VarInt());
            var granted = new List<byte>();
            var filters = new List<string>();
            while (packet.Left > 0)
            {
                filters.Add(packet.String());
                granted.Add((byte)(packet.Byte() & 3));
            }
            lock (broker._gate) broker._subscribed.AddRange(filters);
            lock (_filters)
            {
                foreach (var filter in filters.Where(filter => !_filters.Contains(filter))) _filters.Add(filter);
            }
            await SendAsync(Packet(0x90, id, _level == 5 ? [0x00] : [], [.. granted]));

            // What the broker kept is sent on a subscribe, once for each filter.
            KeyValuePair<string, byte[]>[] retained;
            lock (broker._gate) retained = [.. broker._retained];
            foreach (var filter in filters)
            {
                foreach (var message in retained.Where(message => Matches(message.Key, filter)))
                    await SendPublishAsync(message.Key, message.Value, retained: true);
            }
        }

        private async Task UnsubscribeAsync(Reader packet)
        {
            var id = packet.Bytes(2);
            if (_level == 5) packet.Skip(packet.VarInt());
            var filters = new List<string>();
            while (packet.Left > 0) filters.Add(packet.String());
            lock (broker._gate) broker._unsubscribed.AddRange(filters);
            lock (_filters) _filters.RemoveAll(filters.Contains);
            await SendAsync(_level == 5 ? Packet(0xB0, id, [0x00], [.. filters.Select(_ => (byte)0)]) : Packet(0xB0, id));
        }

        public Task SendPublishAsync(string topic, byte[] payload, bool retained)
        {
            var name = Encoding.UTF8.GetBytes(topic);
            return SendAsync(Packet((byte)(0x30 | (retained ? 1 : 0)), [(byte)(name.Length >> 8), (byte)name.Length], name, _level == 5 ? [0x00] : [], payload));
        }

        private async Task SendAsync(byte[] packet)
        {
            await _write.WaitAsync();
            try
            {
                if (!Closed) await client.GetStream().WriteAsync(packet);
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or InvalidOperationException or SocketException)
            {
                Close();
            }
            finally
            {
                _write.Release();
            }
        }

        /// <summary>A packet with the fixed header and the remaining length in front of its parts.</summary>
        private static byte[] Packet(byte header, params byte[][] parts)
        {
            var length = parts.Sum(part => part.Length);
            var result = new List<byte> { header };
            do
            {
                var digit = length % 128;
                length /= 128;
                result.Add((byte)(length > 0 ? digit | 0x80 : digit));
            }
            while (length > 0);
            foreach (var part in parts) result.AddRange(part);
            return [.. result];
        }
    }

    private sealed class Reader(byte[] data)
    {
        private int _at;

        public int Left => data.Length - _at;
        public byte Byte() => data[_at++];
        public ushort UInt16() => (ushort)((Byte() << 8) | Byte());
        public void Skip(int count) => _at += count;
        public byte[] Bytes(int count)
        {
            var bytes = data[_at..(_at + count)];
            _at += count;
            return bytes;
        }
        public byte[] Rest() => Bytes(Left);
        public string String() => Encoding.UTF8.GetString(Bytes(UInt16()));
        public int VarInt()
        {
            var value = 0;
            var shift = 0;
            while (true)
            {
                var digit = Byte();
                value |= (digit & 0x7F) << shift;
                if ((digit & 0x80) == 0) return value;
                shift += 7;
            }
        }
    }
}
