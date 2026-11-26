using Netsim.Core;
using Netsim.Metrics;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Protocols;

/// <summary>Gossipsub router parameters (defaults: Ethereum consensus specs, rust-libp2p 0.49).</summary>
public sealed class GossipsubParams
{
    public int D = 8;
    public int DLow = 6;
    public int DHigh = 12;
    public int DLazy = 6;
    public int DOut = 2;
    public long HeartbeatNs = 700 * Sim.Ms;
    public int McacheLen = 6;
    public int McacheGossip = 3;
    public double GossipFactor = 0.25;
    public int MaxIHaveLength = 5000;
    public int MaxIHaveMessages = 10;
    public bool IDontWant = true;
    public int IDontWantThreshold = 1000;
    public bool FloodPublish;
    public long ForwardQueueNs = 1 * Sim.Sec;
    public long PublishQueueNs = 5 * Sim.Sec;
    public long PruneBackoffNs = 60 * Sim.Sec;
    public int GossipRetransmission = 3;
    public int QueueEntries = 5000;

    /// <summary>CPU time to validate one signature (votes) or one message of another topic.</summary>
    public long VerifyPerPieceNs = 400 * Sim.Us;

    /// <summary>
    /// When &gt; 0, a published object with this many pieces is split into that many chunk messages (EIP-8411 tier 1),
    /// each carrying <see cref="ChunkOverheadBytes"/> of proof and header, and published in batch order: the first copy of
    /// every chunk, each to a different mesh peer, before any second copy.
    /// </summary>
    public int PublishChunks;

    public int ChunkOverheadBytes = 250;

    /// <summary>A leaf: validates and keeps messages but never forwards them (two-tier mesh avenue).</summary>
    public bool NoForward;

    /// <summary>When set, only peers for which this returns true are grafted into the mesh.</summary>
    public Func<Peer, bool>? GraftFilter;

    public GossipsubParams Clone() => (GossipsubParams)MemberwiseClone();
}

/// <summary>Wire sizes of gossipsub RPCs, including protobuf, yamux and noise framing.</summary>
public static class GsWire
{
    public const int MsgId = 20;
    public const int DataOverhead = 90;
    public const int IDontWantBytes = 58;
    public const int IHaveBase = 80;
    public const int IWantBase = 40;
    public const int PerId = MsgId + 2;
    public const int GraftBytes = 80;
    public const int PruneBytes = 90;
}

public sealed class GsData : Message
{
    public GsData(Content c) : base(c.Bytes + GsWire.DataOverhead) => Content = c;

    public Content Content { get; }
}

public sealed class GsIDontWant : Message
{
    public GsIDontWant(int id) : base(GsWire.IDontWantBytes) => Id = id;

    public int Id { get; }
}

public sealed class GsIHave : Message
{
    public GsIHave(int topic, int[] ids) : base(GsWire.IHaveBase + GsWire.PerId * ids.Length)
    {
        Topic = topic;
        Ids = ids;
    }

    public int Topic { get; }

    public int[] Ids { get; }
}

public sealed class GsIWant : Message
{
    public GsIWant(int[] ids) : base(GsWire.IWantBase + GsWire.PerId * ids.Length) => Ids = ids;

    public int[] Ids { get; }
}

public sealed class GsGraft : Message
{
    public GsGraft(int topic) : base(GsWire.GraftBytes) => Topic = topic;

    public int Topic { get; }
}

public sealed class GsPrune : Message
{
    public GsPrune(int topic) : base(GsWire.PruneBytes) => Topic = topic;

    public int Topic { get; }
}

/// <summary>
/// Gossipsub v1.1 with the v1.2 IDONTWANT extension, modelled on rust-libp2p 0.49: per-topic meshes kept by heartbeat
/// GRAFT/PRUNE with backoff, eager push to the mesh after validation, lazy IHAVE gossip from a message cache, IWANT
/// with per-heartbeat dedup, IDONTWANT on receipt of large messages that also purges queued forwards, and a per-peer
/// handler queue whose forwards expire after 1 s. Peer scoring is not modelled.
/// </summary>
public sealed class Gossipsub : Protocol, Workloads.IPublisher
{
    private const int KHeartbeat = 1;
    private const int KValidate = 2;

    private readonly GossipsubParams _p;
    private readonly Tracker _tracker;
    private readonly AppStats _stats;
    private readonly int _topics;
    private readonly List<Peer>[] _mesh;
    private readonly Dictionary<int, Entry> _msgs = new();
    private readonly DenseBitSet _seen = new();
    private readonly LinkedList<List<int>> _mcache = new();
    private readonly HashSet<int> _pendingIWant = new();
    private int _heartbeats;

    public Gossipsub(GossipsubParams p, Tracker tracker, AppStats stats, int topics = 1)
    {
        _p = p;
        _tracker = tracker;
        _stats = stats;
        _topics = topics;
        _mesh = new List<Peer>[topics];
        for (int t = 0; t < topics; t++)
            _mesh[t] = new List<Peer>();
        _mcache.AddFirst(new List<int>());
    }

    public GossipsubParams Params => _p;

    public IReadOnlyList<Peer> Mesh(int topic) => _mesh[topic];

    private sealed class Entry
    {
        public required Content Content;
        public required GsData Data;
        public List<Peer>? Senders;
        public bool Validated;
    }

    private sealed class PeerState
    {
        public required PeerQueue Queue;
        public uint MeshTopics;
        public long[] BackoffUntil = Array.Empty<long>();

        // IDONTWANT ids, kept for one to two heartbeats (two rotating generations).
        public HashSet<int>? DontWant;
        public HashSet<int>? DontWantOld;
        public int IHavesThisHeartbeat;
        public int IdsAskedThisHeartbeat;
        public Dictionary<int, int>? Served;

        public bool DoesNotWant(int id) => (DontWant != null && DontWant.Contains(id)) || (DontWantOld != null && DontWantOld.Contains(id));
    }

    private PeerState St(Peer p) => (PeerState)p.State!;

    public override void OnPeerAdded(Peer p)
    {
        var st = new PeerState
        {
            Queue = new PeerQueue(p, _p.QueueEntries, _stats),
            BackoffUntil = new long[_topics],
        };
        st.Queue.IsCancelled = st.DoesNotWant;
        p.State = st;
    }

    public override void OnStart()
    {
        SetTimer((long)(Rng.NextDouble() * _p.HeartbeatNs), KHeartbeat);
    }

    // ---------------- publishing ----------------

    public void Publish(Content c)
    {
        if (_p.PublishChunks > 0 && c.Pieces == _p.PublishChunks)
        {
            PublishChunked(c);
            return;
        }

        if (!_seen.Add(c.Id))
            return;
        var data = new GsData(c);
        var e = new Entry { Content = c, Data = data, Validated = true };
        _msgs[c.Id] = e;
        _mcache.First!.Value.Add(c.Id);
        _tracker.Deliver(Host.Id, c, Now);

        IEnumerable<Peer> targets;
        if (_p.FloodPublish)
            targets = Host.Peers;
        else if (_mesh[c.Topic].Count > 0)
            targets = _mesh[c.Topic];
        else
            targets = Host.Peers.OrderBy(_ => Rng.NextULong()).Take(_p.D).ToList();

        foreach (Peer q in targets)
        {
            Send(q, data, priority: true, Now + _p.PublishQueueNs, c.Id);
            _stats.DataTx += data.Size;
        }
    }

    private void PublishChunked(Content parent)
    {
        int k = _p.PublishChunks;
        int chunkBytes = (parent.Bytes + k - 1) / k + _p.ChunkOverheadBytes;
        var chunks = new List<GsData>(k);
        for (int i = 0; i < k; i++)
        {
            var c = new Content
            {
                Id = _tracker.NextId(),
                Origin = parent.Origin,
                Bytes = chunkBytes,
                Pieces = 1,
                Slot = parent.Slot,
                Set = parent.Set,
                Topic = parent.Topic,
                PublishTime = Now,
                Parent = parent,
                Index = i,
            };
            _seen.Add(c.Id);
            var data = new GsData(c);
            _msgs[c.Id] = new Entry { Content = c, Data = data, Validated = true };
            _mcache.First!.Value.Add(c.Id);
            _tracker.Deliver(Host.Id, c, Now);
            chunks.Add(data);
        }

        List<Peer> targets = _p.FloodPublish ? Host.Peers : _mesh[parent.Topic].Count > 0 ? _mesh[parent.Topic] : Host.Peers.Take(_p.D).ToList();
        for (int copy = 0; copy < targets.Count; copy++)
        {
            for (int i = 0; i < k; i++)
            {
                Peer q = targets[(i + copy) % targets.Count];
                Send(q, chunks[i], priority: true, Now + _p.PublishQueueNs, chunks[i].Content.Id);
                _stats.DataTx += chunks[i].Size;
            }
        }
    }

    private void Send(Peer q, Message m, bool priority, long expires, int key = -1) => St(q).Queue.Enqueue(m, priority, expires, key);

    private void SendControl(Peer q, Message m, bool priority)
    {
        Send(q, m, priority, long.MaxValue);
        _stats.ControlTx += m.Size;
    }

    public override void OnWritable(Peer p) => St(p).Queue.OnWritable();

    // ---------------- receiving ----------------

    public override void OnMessage(Peer from, Message msg)
    {
        switch (msg)
        {
            case GsData d:
                OnData(from, d);
                break;
            case GsIDontWant dw:
                _stats.ControlRx += msg.Size;
                (St(from).DontWant ??= new HashSet<int>()).Add(dw.Id);
                break;
            case GsIHave ih:
                _stats.ControlRx += msg.Size;
                OnIHave(from, ih);
                break;
            case GsIWant iw:
                _stats.ControlRx += msg.Size;
                OnIWant(from, iw);
                break;
            case GsGraft g:
                _stats.ControlRx += msg.Size;
                OnGraft(from, g.Topic);
                break;
            case GsPrune pr:
                _stats.ControlRx += msg.Size;
                RemoveFromMesh(from, pr.Topic);
                St(from).BackoffUntil[pr.Topic] = Now + _p.PruneBackoffNs;
                break;
            default:
                throw new InvalidOperationException($"Unexpected message {msg.GetType().Name}");
        }
    }

    private void OnData(Peer from, GsData d)
    {
        Content c = d.Content;
        if (!_seen.Add(c.Id))
        {
            _stats.DuplicateRx += d.Size;
            if (_msgs.TryGetValue(c.Id, out Entry? pending) && !pending.Validated)
                (pending.Senders ??= new List<Peer>()).Add(from);
            return;
        }

        _stats.UsefulRx += d.Size;
        var e = new Entry { Content = c, Data = d, Senders = new List<Peer> { from } };
        _msgs[c.Id] = e;
        _tracker.Deliver(Host.Id, c, Now);

        if (_p.IDontWant && d.Size > _p.IDontWantThreshold)
        {
            foreach (Peer q in _mesh[c.Topic])
            {
                if (q != from)
                    SendControl(q, new GsIDontWant(c.Id), priority: true);
            }
        }

        Host.Cpu(_p.VerifyPerPieceNs * c.Pieces, KValidate, e);
    }

    public override void OnCpuDone(int kind, object? obj)
    {
        if (kind != KValidate)
            return;
        var e = (Entry)obj!;
        e.Validated = true;
        _mcache.First!.Value.Add(e.Content.Id);
        Forward(e);
        e.Senders = null;
    }

    private void Forward(Entry e)
    {
        if (_p.NoForward)
            return;
        Content c = e.Content;
        foreach (Peer q in _mesh[c.Topic])
        {
            if (e.Senders != null && e.Senders.Contains(q))
                continue;
            if (St(q).DoesNotWant(c.Id))
                continue;
            Send(q, e.Data, priority: false, Now + _p.ForwardQueueNs, c.Id);
            _stats.DataTx += e.Data.Size;
        }
    }

    private void OnIHave(Peer from, GsIHave ih)
    {
        PeerState st = St(from);
        if (++st.IHavesThisHeartbeat > _p.MaxIHaveMessages)
            return;

        List<int>? want = null;
        foreach (int id in ih.Ids)
        {
            if (st.IdsAskedThisHeartbeat >= _p.MaxIHaveLength)
                break;
            if (_seen.Contains(id) || _pendingIWant.Contains(id))
                continue;
            (want ??= new List<int>()).Add(id);
            _pendingIWant.Add(id);
            st.IdsAskedThisHeartbeat++;
        }

        if (want != null)
            SendControl(from, new GsIWant(want.ToArray()), priority: false);
    }

    private void OnIWant(Peer from, GsIWant iw)
    {
        PeerState st = St(from);
        foreach (int id in iw.Ids)
        {
            if (!_msgs.TryGetValue(id, out Entry? e) || !e.Validated)
                continue;
            st.Served ??= new Dictionary<int, int>();
            st.Served.TryGetValue(id, out int n);
            if (n >= _p.GossipRetransmission)
                continue;
            st.Served[id] = n + 1;
            Send(from, e.Data, priority: false, Now + _p.ForwardQueueNs, id);
            _stats.DataTx += e.Data.Size;
        }
    }

    // ---------------- mesh ----------------

    private void OnGraft(Peer from, int topic)
    {
        PeerState st = St(from);
        if ((st.MeshTopics & (1u << topic)) != 0)
            return;
        if (st.BackoffUntil[topic] > Now || (_mesh[topic].Count >= _p.DHigh && !from.Outbound))
        {
            SendControl(from, new GsPrune(topic), priority: true);
            return;
        }

        AddToMesh(from, topic);
    }

    private void AddToMesh(Peer p, int topic)
    {
        PeerState st = St(p);
        if ((st.MeshTopics & (1u << topic)) != 0)
            return;
        st.MeshTopics |= 1u << topic;
        _mesh[topic].Add(p);
    }

    private void RemoveFromMesh(Peer p, int topic)
    {
        PeerState st = St(p);
        if ((st.MeshTopics & (1u << topic)) == 0)
            return;
        st.MeshTopics &= ~(1u << topic);
        _mesh[topic].Remove(p);
    }

    public override void OnTimer(int kind, int arg, object? obj)
    {
        if (kind != KHeartbeat)
            return;
        Heartbeat();
        SetTimer(_p.HeartbeatNs, KHeartbeat);
    }

    private void Heartbeat()
    {
        _heartbeats++;
        _pendingIWant.Clear();
        bool resetServed = _heartbeats % _p.McacheLen == 0;
        foreach (Peer q in Host.Peers)
        {
            PeerState st = St(q);
            st.IHavesThisHeartbeat = 0;
            st.IdsAskedThisHeartbeat = 0;
            if (st.DontWant != null || st.DontWantOld != null)
            {
                HashSet<int>? old = st.DontWantOld;
                st.DontWantOld = st.DontWant;
                old?.Clear();
                st.DontWant = old is { Count: 0 } ? old : null;
            }

            if (resetServed)
                st.Served = null;
        }

        for (int t = 0; t < _topics; t++)
        {
            MaintainMesh(t);
            EmitGossip(t);
        }

        _mcache.AddFirst(new List<int>());
        while (_mcache.Count > _p.McacheLen)
        {
            foreach (int id in _mcache.Last!.Value)
                _msgs.Remove(id);
            _mcache.RemoveLast();
        }
    }

    private void MaintainMesh(int topic)
    {
        List<Peer> mesh = _mesh[topic];
        if (mesh.Count < _p.DLow)
        {
            var candidates = new List<Peer>();
            foreach (Peer q in Host.Peers)
            {
                PeerState st = St(q);
                if ((st.MeshTopics & (1u << topic)) == 0 && st.BackoffUntil[topic] <= Now && (_p.GraftFilter == null || _p.GraftFilter(q)))
                    candidates.Add(q);
            }

            Rng.Shuffle(candidates);
            int need = _p.D - mesh.Count;
            for (int i = 0; i < candidates.Count && need > 0; i++, need--)
            {
                AddToMesh(candidates[i], topic);
                SendControl(candidates[i], new GsGraft(topic), priority: true);
            }
        }
        else if (mesh.Count > _p.DHigh)
        {
            var shuffled = new List<Peer>(mesh);
            Rng.Shuffle(shuffled);
            // Keep DOut outbound peers first, then fill up to D.
            shuffled.Sort((a, b) => b.Outbound.CompareTo(a.Outbound));
            var keep = new HashSet<Peer>();
            int outbound = 0;
            foreach (Peer q in shuffled)
            {
                if (q.Outbound && outbound < _p.DOut)
                {
                    keep.Add(q);
                    outbound++;
                }
            }

            Rng.Shuffle(shuffled);
            foreach (Peer q in shuffled)
            {
                if (keep.Count >= _p.D)
                    break;
                keep.Add(q);
            }

            foreach (Peer q in shuffled)
            {
                if (keep.Contains(q))
                    continue;
                RemoveFromMesh(q, topic);
                St(q).BackoffUntil[topic] = Now + _p.PruneBackoffNs;
                SendControl(q, new GsPrune(topic), priority: true);
            }
        }
    }

    private void EmitGossip(int topic)
    {
        List<int>? ids = null;
        int w = 0;
        foreach (List<int> window in _mcache)
        {
            if (w++ >= _p.McacheGossip)
                break;
            foreach (int id in window)
            {
                if (_msgs[id].Content.Topic == topic)
                    (ids ??= new List<int>()).Add(id);
            }
        }

        if (ids == null)
            return;
        if (ids.Count > _p.MaxIHaveLength)
            ids = ids.GetRange(0, _p.MaxIHaveLength);

        var eligible = new List<Peer>();
        foreach (Peer q in Host.Peers)
        {
            if ((St(q).MeshTopics & (1u << topic)) == 0)
                eligible.Add(q);
        }

        int n = Math.Min(eligible.Count, Math.Max(_p.DLazy, (int)(_p.GossipFactor * eligible.Count)));
        Rng.Shuffle(eligible);
        int[] arr = ids.ToArray();
        for (int i = 0; i < n; i++)
            SendControl(eligible[i], new GsIHave(topic, arr), priority: false);
    }
}
