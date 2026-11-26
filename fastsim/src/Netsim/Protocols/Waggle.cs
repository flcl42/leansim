using Netsim.Core;
using Netsim.Metrics;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Protocols;

/// <summary>Dissemination parameters of EIP-8411 over Waggle (ethereum/EIPs#12671, recommended values).</summary>
public sealed class WaggleParams
{
    public int Chunks = 64;
    public int PushPeers = 2;
    public long PushPhaseNs = 250 * Sim.Ms;
    public long AnnounceIntervalNs = 50 * Sim.Ms;
    public int MaxRequestsPerPeer = 1;
    public long RequestDelayNs = 100 * Sim.Ms;
    public long RequestTimeoutNs = 500 * Sim.Ms;
    public long RequestTimeoutPerByteNs = 16 * Sim.Us;

    /// <summary>Inclusion proof (6 × 32 B), index and SSZ/snappy framing of a PayloadChunk.</summary>
    public int ChunkOverheadBytes = 200;

    /// <summary>objectID (32 B) plus protobuf framing.</summary>
    public int MessageBaseBytes = 40;

    /// <summary>slot (8 B) plus two bitvectors of <see cref="Chunks"/> bits.</summary>
    public int MetadataBytes => 8 + 2 * Bits.WireBytes(Chunks);

    /// <summary>Signature over the Merkle root, sent with a piece only while the peer may lack it (0: in the bid).</summary>
    public int RootSignatureBytes;
}

/// <summary>One Waggle message about one object: optional ChunkMetadata (have/request) and optional single chunk.</summary>
public sealed class WaggleMsg : Message
{
    public WaggleMsg(int size, Content obj, int chunk, Bits? have, Bits? request) : base(size)
    {
        Obj = obj;
        Chunk = chunk;
        Have = have;
        Request = request;
    }

    public Content Obj { get; }

    public int Chunk { get; }

    public Bits? Have { get; }

    public Bits? Request { get; }
}

/// <summary>
/// EIP-8411 execution payload dissemination over Waggle (/waggle/1.0), as specified in ethereum/EIPs#12671: the payload
/// is cut into 64 uncoded chunks; a node announces ChunkMetadata (have bitmap) to every peer when it starts tracking the
/// payload and whenever its holdings change (coalesced over 50 ms, first and last not held back); a newly valid chunk is
/// pushed to 2 peers that track the payload and are not known to hold it, preferring the least-loaded, during a 250 ms
/// push phase (the builder is exempt and spreads its pushes evenly); a node requests missing chunks from announcers,
/// one outstanding request per peer, after a 100 ms delay, re-requesting after 500 ms + 16 µs/B; requests are served
/// at once unless the chunk was pushed to the requester.
/// </summary>
public sealed class Waggle : Protocol, IPublisher, IObjectAware
{
    private const int KAnnounce = 1;
    private const int KRequest = 2;

    private readonly WaggleParams _p;
    private readonly Tracker _tracker;
    private readonly AppStats _stats;
    private readonly Dictionary<int, Obj> _objs = new();

    public Waggle(WaggleParams p, Tracker tracker, AppStats stats)
    {
        _p = p;
        _tracker = tracker;
        _stats = stats;
    }

    private sealed class PeerObj
    {
        public required Bits Known;
        public bool Tracks;
        public Bits? Pushed;
        public int PushedCount;
        public readonly List<(int Chunk, long At)> Reqs = new(1);
        public int Unanswered;
        public bool Answered;
        public Bits? AnnouncedHave;
        public long LastAnnounce = long.MinValue;
        public bool AnnounceScheduled;
        public bool SignedSent;
    }

    private sealed class Obj
    {
        public required Content Content;
        public required Bits Have;
        public required int ChunkBytes;
        public long TrackStart;
        public long FirstValid = -1;
        public bool Builder;
        public bool Complete;
        public readonly Dictionary<Peer, PeerObj> Peers = new();
        public readonly List<int> PendingPush = new();
        public bool RequestTimerArmed;
    }

    private Obj GetOrCreate(Content c)
    {
        if (_objs.TryGetValue(c.Id, out Obj? o))
            return o;
        o = new Obj
        {
            Content = c,
            Have = new Bits(_p.Chunks),
            ChunkBytes = (c.Bytes + _p.Chunks - 1) / _p.Chunks,
            TrackStart = Now,
        };
        foreach (Peer q in Host.Peers)
            o.Peers[q] = new PeerObj { Known = new Bits(_p.Chunks) };
        _objs[c.Id] = o;
        return o;
    }

    public void OnObjectKnown(Content c)
    {
        Obj o = GetOrCreate(c);
        foreach (Peer q in Host.Peers)
            SendMeta(o, q, null);
        ArmRequestTimer(o, _p.RequestDelayNs);
    }

    public void Publish(Content c)
    {
        Obj o = GetOrCreate(c);
        o.Builder = true;
        o.Have.SetAll();
        o.FirstValid = Now;
        o.Complete = true;
        _tracker.Deliver(Host.Id, c, Now);
        foreach (Peer q in Host.Peers)
            SendMeta(o, q, null);
        for (int i = 0; i < _p.Chunks; i++)
            o.PendingPush.Add(i);
        PushPending(o);
    }

    private int ChunkMsgBytes(Obj o) => _p.MessageBaseBytes + _p.MetadataBytes + o.ChunkBytes + _p.ChunkOverheadBytes;

    private void SendMeta(Obj o, Peer q, Bits? request)
    {
        PeerObj po = o.Peers[q];
        Bits have = o.Have.Clone();
        po.AnnouncedHave = have;
        po.LastAnnounce = Now;
        var m = new WaggleMsg(_p.MessageBaseBytes + _p.MetadataBytes, o.Content, -1, have, request);
        q.Send(m);
        _stats.ControlTx += m.Size;
    }

    private void SendChunk(Obj o, Peer q, int i)
    {
        PeerObj po = o.Peers[q];
        Bits have = o.Have.Clone();
        po.AnnouncedHave = have;
        po.LastAnnounce = Now;
        int size = ChunkMsgBytes(o);
        if (_p.RootSignatureBytes > 0 && !po.SignedSent && po.Known.Count == 0)
        {
            size += _p.RootSignatureBytes;
            po.SignedSent = true;
        }

        po.Known.Set(i);
        var m = new WaggleMsg(size, o.Content, i, have, null);
        q.Send(m);
        _stats.DataTx += m.Size;
    }

    /// <summary>Pushes chunks still owed a push to peers that track the object, least-loaded first, spreading per peer.</summary>
    private void PushPending(Obj o)
    {
        if (o.PendingPush.Count == 0)
            return;
        if (!o.Builder && o.FirstValid >= 0 && Now - o.FirstValid > _p.PushPhaseNs)
        {
            o.PendingPush.Clear();
            return;
        }

        int trackers = o.Peers.Values.Count(x => x.Tracks);
        int perPeerCap = o.Builder ? Math.Max(1, (_p.Chunks * _p.PushPeers + trackers - 1) / Math.Max(1, trackers)) : int.MaxValue;
        var remaining = new List<int>();
        foreach (int i in o.PendingPush)
        {
            var cands = new List<(Peer Q, long Load)>();
            foreach ((Peer q, PeerObj po) in o.Peers)
            {
                if (!po.Tracks || po.Known[i] || (po.Pushed != null && po.Pushed[i]) || po.PushedCount >= perPeerCap)
                    continue;
                cands.Add((q, q.Out.UnsentBytes + q.Out.BytesInFlight));
            }

            cands.Sort((a, b) => a.Load.CompareTo(b.Load));
            int pushedNow = 0;
            foreach ((Peer q, _) in cands)
            {
                if (pushedNow >= _p.PushPeers)
                    break;
                PeerObj po = o.Peers[q];
                (po.Pushed ??= new Bits(_p.Chunks)).Set(i);
                po.PushedCount++;
                SendChunk(o, q, i);
                pushedNow++;
            }

            int already = o.Peers.Values.Count(po => po.Pushed != null && po.Pushed[i]);
            if (already < _p.PushPeers)
                remaining.Add(i);
        }

        o.PendingPush.Clear();
        o.PendingPush.AddRange(remaining);
    }

    public override void OnMessage(Peer from, Message msg)
    {
        var m = (WaggleMsg)msg;
        if (!_objs.TryGetValue(m.Obj.Id, out Obj? o))
        {
            // First time this node hears of the object: start tracking it, as on knowing it in advance.
            o = GetOrCreate(m.Obj);
            foreach (Peer q in Host.Peers)
            {
                if (q != from)
                    SendMeta(o, q, null);
            }

            ArmRequestTimer(o, _p.RequestDelayNs);
        }
        PeerObj po = o.Peers[from];
        bool firstMeta = !po.Tracks;
        po.Tracks = true;
        if (m.Have != null)
            po.Known.Or(m.Have);

        if (m.Chunk >= 0)
        {
            po.Known.Set(m.Chunk);
            int r = po.Reqs.FindIndex(x => x.Chunk == m.Chunk);
            if (r >= 0)
                po.Reqs.RemoveAt(r);

            // Any chunk from the peer, a late answer included, shows it is serving: it is no longer held back.
            po.Answered = true;
            po.Unanswered = 0;

            if (o.Have[m.Chunk])
            {
                _stats.DuplicateRx += msg.Size;
            }
            else
            {
                _stats.UsefulRx += msg.Size;
                OnChunkValid(o, m.Chunk);
            }
        }
        else
        {
            _stats.ControlRx += msg.Size;
        }

        if (m.Request != null)
        {
            foreach (int i in m.Request.Ones())
            {
                if (!o.Have[i] || (po.Pushed != null && po.Pushed[i]))
                    continue;
                SendChunk(o, from, i);
            }
        }

        if (firstMeta)
            PushPending(o);
        TryRequest(o);
    }

    private void OnChunkValid(Obj o, int i)
    {
        o.Have.Set(i);
        if (o.FirstValid < 0)
            o.FirstValid = Now;
        if (!o.Complete && o.Have.Count == _p.Chunks)
        {
            o.Complete = true;
            _tracker.Deliver(Host.Id, o.Content, Now);
        }

        o.PendingPush.Add(i);
        PushPending(o);
        ScheduleAnnounces(o);
    }

    private void ScheduleAnnounces(Obj o)
    {
        foreach ((Peer q, PeerObj po) in o.Peers)
        {
            if (po.AnnounceScheduled)
                continue;
            bool last = o.Have.Count == _p.Chunks;
            long due = po.LastAnnounce + _p.AnnounceIntervalNs;
            if (last || Now >= due)
            {
                SendMeta(o, q, null);
            }
            else
            {
                po.AnnounceScheduled = true;
                SetTimer(due - Now, KAnnounce, q.Index, o);
            }
        }
    }

    public override void OnTimer(int kind, int arg, object? obj)
    {
        var o = (Obj)obj!;
        switch (kind)
        {
            case KAnnounce:
            {
                Peer q = Host.Peers[arg];
                PeerObj po = o.Peers[q];
                po.AnnounceScheduled = false;
                if (po.AnnouncedHave == null || po.AnnouncedHave.Count != o.Have.Count)
                    SendMeta(o, q, null);
                break;
            }

            case KRequest:
                o.RequestTimerArmed = false;
                TryRequest(o);
                break;
        }
    }

    private void ArmRequestTimer(Obj o, long delay)
    {
        if (o.RequestTimerArmed)
            return;
        o.RequestTimerArmed = true;
        SetTimer(delay, KRequest, 0, o);
    }

    private void TryRequest(Obj o)
    {
        if (o.Complete)
            return;
        if (Now - o.TrackStart < _p.RequestDelayNs)
        {
            ArmRequestTimer(o, o.TrackStart + _p.RequestDelayNs - Now);
            return;
        }

        long timeout = _p.RequestTimeoutNs + _p.RequestTimeoutPerByteNs * o.ChunkBytes / 1000;
        long nextCheck = long.MaxValue;
        var inProgress = new Bits(_p.Chunks);
        foreach (PeerObj po in o.Peers.Values)
        {
            for (int k = po.Reqs.Count - 1; k >= 0; k--)
            {
                (int chunk, long at) = po.Reqs[k];
                if (Now - at >= timeout)
                {
                    po.Reqs.RemoveAt(k);
                    po.Unanswered++;
                    po.Answered = false;
                }
                else
                {
                    inProgress.Set(chunk);
                    nextCheck = Math.Min(nextCheck, at + timeout);
                }
            }
        }

        // Missing chunks not under request, rarest first among announcers.
        var missing = new List<(int I, int Holders)>();
        for (int i = 0; i < _p.Chunks; i++)
        {
            if (o.Have[i] || inProgress[i])
                continue;
            int holders = 0;
            foreach (PeerObj po in o.Peers.Values)
            {
                if (po.Known[i])
                    holders++;
            }

            if (holders > 0)
                missing.Add((i, holders));
        }

        missing.Sort((a, b) => a.Holders.CompareTo(b.Holders));
        foreach ((int i, _) in missing)
        {
            // Peers that have answered first, then untried ones; a peer whose request timed out is asked last, not never:
            // under queueing a slow answer is not a dead peer.
            Peer? best = null;
            int bestRank = int.MaxValue;
            foreach ((Peer q, PeerObj po) in o.Peers)
            {
                if (!po.Known[i] || po.Reqs.Count >= _p.MaxRequestsPerPeer)
                    continue;
                int rank = po.Answered ? 0 : po.Unanswered == 0 ? 1 : 1 + po.Unanswered;
                if (rank < bestRank)
                {
                    best = q;
                    bestRank = rank;
                }
            }

            if (best == null)
                continue;
            PeerObj bp = o.Peers[best];
            bp.Reqs.Add((i, Now));
            inProgress.Set(i);
            var req = new Bits(_p.Chunks);
            req.Set(i);
            SendMeta(o, best, req);
            nextCheck = Math.Min(nextCheck, Now + timeout);
        }

        if (nextCheck != long.MaxValue)
            ArmRequestTimer(o, Math.Max(1, nextCheck - Now));
    }
}
