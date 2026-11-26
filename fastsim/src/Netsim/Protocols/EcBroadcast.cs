using Netsim.Core;
using Netsim.Metrics;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Protocols;

/// <summary>ethp2p ECBroadcast, Reed–Solomon mode, with the settings of the SEACAST comparison (ChunkLen 16 KiB, ×4, bitmaps from the first chunk).</summary>
public sealed class EcBroadcastParams
{
    public int ChunkLen = 16_384;
    public int ForwardMultiplier = 4;
    public int OutboxCapacity = 16;

    /// <summary>Chunk stream header (channel, message id, chunk id, length) and QUIC stream framing.</summary>
    public int ChunkHeaderBytes = 64;

    /// <summary>Session open: channel, message id, preamble with one SHA-256 per shard, plus the initial bitmap.</summary>
    public int SessionBaseBytes = 96;

    public int RoutingUpdateBaseBytes = 24;
}

public sealed class EcMsg : Message
{
    public const byte Open = 0;
    public const byte Update = 1;
    public const byte Chunk = 2;
    public const byte Done = 3;

    public EcMsg(int size, byte kind, Content obj, int shard, Bits? bitmap) : base(size)
    {
        Kind = kind;
        Obj = obj;
        Shard = shard;
        Bitmap = bitmap;
    }

    public byte Kind { get; }

    public Content Obj { get; }

    public int Shard { get; }

    public Bits? Bitmap { get; }
}

/// <summary>
/// ECBroadcast (ethp2p specs 002/003, engine behaviour as vendored in the SEACAST study): k = ⌈len/ChunkLen⌉ data shards
/// and k parity shards; every node opens a session to every peer (preamble + bitmap) on first contact and sends its
/// bitmap after every accepted shard; after every event, for each peer that has not reconstructed, one shard is
/// allocated: the least-allocated shard the peer lacks that is not in flight to it, a relay sending each shard at most
/// ForwardMultiplier times (the origin is unlimited); each peer has an outbox of 16 and its data loop sends one chunk
/// at a time on its own stream; a successful send optimistically sets the peer's bit; at k shards a node tells its
/// peers, which drop queued sends to it.
/// </summary>
public sealed class EcBroadcast : Protocol, IPublisher, IObjectAware
{
    private readonly EcBroadcastParams _p;
    private readonly Tracker _tracker;
    private readonly AppStats _stats;
    private readonly Dictionary<int, Session> _sessions = new();

    public EcBroadcast(EcBroadcastParams p, Tracker tracker, AppStats stats)
    {
        _p = p;
        _tracker = tracker;
        _stats = stats;
    }

    private sealed class PeerSess
    {
        public required Bits Has;
        public required Bits InFlight;
        public bool Opened;
        public bool Done;
        public readonly Queue<int> Outbox = new();
        public bool Sending;
        public SendStream? Current;
        public int CurrentShard = -1;
    }

    private sealed class Session
    {
        public required Content Content;
        public required int K;
        public required int ShardBytes;
        public required Bits Held;
        public required int[] Times;
        public required int[] Sent;
        public bool Origin;
        public bool Complete;
        public readonly Dictionary<Peer, PeerSess> Peers = new();
    }

    private int N(Session s) => 2 * s.K;

    private Session GetOrCreate(Content c)
    {
        if (_sessions.TryGetValue(c.Id, out Session? s))
            return s;
        int k = (c.Bytes + _p.ChunkLen - 1) / _p.ChunkLen;
        s = new Session
        {
            Content = c,
            K = k,
            ShardBytes = _p.ChunkLen,
            Held = new Bits(2 * k),
            Times = new int[2 * k],
            Sent = new int[2 * k],
        };
        foreach (Peer q in Host.Peers)
            s.Peers[q] = new PeerSess { Has = new Bits(2 * k), InFlight = new Bits(2 * k) };
        _sessions[c.Id] = s;
        return s;
    }

    public void OnObjectKnown(Content c)
    {
    }

    public void Publish(Content c)
    {
        Session s = GetOrCreate(c);
        s.Origin = true;
        s.Complete = true;
        s.Held.SetAll();
        _tracker.Deliver(Host.Id, c, Now);
        foreach (Peer q in Host.Peers)
            OpenTo(s, q);
        Poll(s);
    }

    private void OpenTo(Session s, Peer q)
    {
        PeerSess ps = s.Peers[q];
        if (ps.Opened)
            return;
        ps.Opened = true;
        var m = new EcMsg(_p.SessionBaseBytes + 32 * N(s) + Bits.WireBytes(N(s)), EcMsg.Open, s.Content, -1, s.Held.Clone());
        q.Send(m, StreamMode.OwnStream, 0);
        _stats.ControlTx += m.Size;
    }

    private void SendUpdate(Session s)
    {
        foreach ((Peer q, PeerSess ps) in s.Peers)
        {
            if (!ps.Opened)
                continue;
            var m = new EcMsg(_p.RoutingUpdateBaseBytes + Bits.WireBytes(N(s)), EcMsg.Update, s.Content, -1, s.Held.Clone());
            q.Send(m, StreamMode.OwnStream, 0);
            _stats.ControlTx += m.Size;
        }
    }

    public override void OnMessage(Peer from, Message msg)
    {
        var m = (EcMsg)msg;
        Session s = GetOrCreate(m.Obj);
        PeerSess ps = s.Peers[from];
        switch (m.Kind)
        {
            case EcMsg.Open:
            case EcMsg.Update:
                _stats.ControlRx += m.Size;
                ps.Has.Or(m.Bitmap!);
                if (m.Bitmap!.Count >= s.K)
                    MarkPeerDone(s, from, ps);
                if (m.Kind == EcMsg.Open)
                {
                    foreach (Peer q in Host.Peers)
                        OpenTo(s, q);
                }

                break;
            case EcMsg.Done:
                _stats.ControlRx += m.Size;
                MarkPeerDone(s, from, ps);
                break;
            case EcMsg.Chunk:
                ps.Has.Set(m.Shard);
                if (s.Held[m.Shard] || s.Complete)
                {
                    _stats.DuplicateRx += m.Size;
                    break;
                }

                _stats.UsefulRx += m.Size;
                s.Held.Set(m.Shard);
                if (!s.Complete && s.Held.Count >= s.K)
                {
                    s.Complete = true;
                    _tracker.Deliver(Host.Id, s.Content, Now);
                    foreach ((Peer q, PeerSess qs) in s.Peers)
                    {
                        var done = new EcMsg(_p.RoutingUpdateBaseBytes, EcMsg.Done, s.Content, -1, null);
                        q.Send(done, StreamMode.OwnStream, 0);
                        _stats.ControlTx += done.Size;
                    }
                }
                else
                {
                    SendUpdate(s);
                }

                break;
        }

        Poll(s);
    }

    private void MarkPeerDone(Session s, Peer q, PeerSess ps)
    {
        if (ps.Done)
            return;
        ps.Done = true;
        while (ps.Outbox.Count > 0)
        {
            int shard = ps.Outbox.Dequeue();
            ps.InFlight.Clear(shard);
            s.Times[shard]--;
        }
    }

    /// <summary>One allocation per peer that has not reconstructed, then start the per-peer data loops.</summary>
    private void Poll(Session s)
    {
        foreach ((Peer q, PeerSess ps) in s.Peers)
        {
            if (!ps.Opened || ps.Done || ps.Outbox.Count >= _p.OutboxCapacity)
                continue;
            int best = -1;
            for (int i = 0; i < N(s); i++)
            {
                if (!s.Held[i] || ps.Has[i] || ps.InFlight[i])
                    continue;
                if (!s.Origin && s.Sent[i] >= _p.ForwardMultiplier)
                    continue;
                if (best < 0 || s.Times[i] < s.Times[best])
                    best = i;
            }

            if (best < 0)
                continue;
            ps.InFlight.Set(best);
            s.Times[best]++;
            ps.Outbox.Enqueue(best);
            Pump(s, q, ps);
        }
    }

    private void Pump(Session s, Peer q, PeerSess ps)
    {
        if (ps.Sending)
            return;
        int shard = -1;
        while (ps.Outbox.Count > 0)
        {
            int next = ps.Outbox.Dequeue();
            if (!ps.Has[next] && !ps.Done)
            {
                shard = next;
                break;
            }

            // A bitmap received since allocation made this send redundant: drop it.
            ps.InFlight.Clear(next);
            s.Times[next]--;
        }

        if (shard < 0)
            return;
        ps.Sending = true;
        ps.CurrentShard = shard;
        var m = new EcMsg(s.ShardBytes + _p.ChunkHeaderBytes, EcMsg.Chunk, s.Content, shard, null);
        ps.Current = q.Out.Write(m, StreamMode.OwnStream, 1);
        _stats.DataTx += m.Size;
        q.Out.NotifyWhenWritable(1);
    }

    public override void OnWritable(Peer p)
    {
        // The chunk left the send buffer: count it as sent and let the data loop take the next one.
        foreach (Session s in _sessions.Values)
        {
            if (!s.Peers.TryGetValue(p, out PeerSess? ps) || !ps.Sending)
                continue;
            ps.Sending = false;
            if (ps.CurrentShard >= 0)
            {
                ps.Has.Set(ps.CurrentShard);
                ps.InFlight.Clear(ps.CurrentShard);
                s.Sent[ps.CurrentShard]++;
                ps.CurrentShard = -1;
            }

            Poll(s);
            Pump(s, p, ps);
        }
    }
}
