using Netsim.Core;
using Netsim.Metrics;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Protocols;

/// <summary>TARTAN parameters (docs/fable/design-r1.md §2.12). Class V = vote sets, class B = coded objects.</summary>
public sealed class TartanParams
{
    public bool Coded;
    public int K = 16;
    public double Omega = 1.0 / 8;
    public int BbOut = 2;
    public int BbMax = 5;
    public int Probe = 3;

    /// <summary>Round 2 (design-r2.md): Δ1 load-ordered relations without the floor, Δ2 evidence-based lazy path, Δ3 repair hygiene.</summary>
    public bool Round2;

    /// <summary>design-r2 Δ4 work-conserving grants and Δ5 backbone pruning.</summary>
    public bool Grants;

    public bool Prune;

    /// <summary>design-r3 Δ9: children order candidate relays by headroom (log2 of free stripe-relations), not by load fraction.</summary>
    public bool Headroom;

    /// <summary>design-r3 Δ8: one partner per stripe (parent and child on one connection), matched greedily by RTT.</summary>
    public bool Partners;
    public int BbKeep = 2;
    public double PruneShare = 0.8;

    public int ProbeR2 = 6;
    public int ProbeMax = 9;
    public double LoadHard = 3.0;
    public long RttTie = 10 * Sim.Ms;

    /// <summary>Connection budget per node (0: none); W2 benchmark 16.</summary>
    public int ConnMax;

    public long TStall = 300 * Sim.Ms;
    public long TSlow = 2500 * Sim.Ms;
    public long TAgeB = 900 * Sim.Ms;
    public double Sat = 0.7;
    public double PullRateMin = 100_000;
    public int LazyCount = 8;
    public double RhoUp = 0.85;
    public double RhoDown = 0.80;
    public long TB = 1 * Sim.Sec;
    public long TauH = 100 * Sim.Ms;
    public long TLazy = 150 * Sim.Ms;
    public long TLagMax = 600 * Sim.Ms;
    public long Reorder = 20 * Sim.Ms;
    public int PullWindow = 64;
    public int InjR = 4;
    public int MaxChildren = 64;
    public long VerifyNs = 400 * Sim.Us;

    /// <summary>Choose relations by RTT (design) or uniformly at random (ablation).</summary>
    public bool LatencyAware = true;

    /// <summary>R6: nodes whose budget exceeds 4k relations accept children for every stripe and re-push.</summary>
    public bool Repush;

    /// <summary>Wire bytes of a vote piece (two halves) and of a chunk's header plus Merkle branch.</summary>
    public int VoteBytes = 2430;

    public int ChunkHeaderBytes = 15 + 224;
    public int ChunkInputBytes = 16_384;

    /// <summary>Compressed/uncompressed ratio of objects (0.7117 for mainnet-like payloads, 1 for proofs).</summary>
    public double CompressionRatio = 0.7117;

    /// <summary>Signature over the Merkle root, sent with a piece only while the peer may lack it (0: in the bid).</summary>
    public int RootSignatureBytes;
    public int ControlBase = 11;

    public static TartanParams Votes() => new() { K = 16, TauH = 100 * Sim.Ms, TLazy = 150 * Sim.Ms, TLagMax = 600 * Sim.Ms };

    public static TartanParams Objects() => new()
    {
        Coded = true,
        K = 8,
        TauH = 25 * Sim.Ms,
        TLazy = 60 * Sim.Ms,
        TLagMax = 150 * Sim.Ms,
        PullWindow = 2,
        VerifyNs = 30 * Sim.Us,
    };

    /// <summary>Applies the round-2 deltas Δ1–Δ3 (class B also gets T_B = 150 ms).</summary>
    public TartanParams WithRound2()
    {
        Round2 = true;
        if (Coded)
            TB = 150 * Sim.Ms;
        return this;
    }
}

/// <summary>Counters shared by all nodes of a run, for the metrics design-r1.md §6.4 asks for.</summary>
public sealed class TartanStats
{
    public long FirstNonDuty, DupNonDuty, FirstDuty, DupDuty;
    public long ByPush, ByBackbone, ByNack, ByPull;
    public long Nacks, Pulls, PullTimeouts, Dropped;
    public readonly List<int> LastHops = new();
    public readonly List<double> LastLatency = new();
}

public sealed class TMsg : Message
{
    public const byte Piece = 0;
    public const byte Have = 1;
    public const byte Pull = 2;
    public const byte Nack = 3;
    public const byte Status = 4;

    public TMsg(int size, byte kind) : base(size) => Kind = kind;

    public byte Kind { get; }

    public int ObjKey;
    public Content? Obj;
    public int Index;
    public Content? PieceContent;
    public int Stripe;
    public int Seq = -1;
    public int Qlen;
    public int Hops;
    public byte Path;
    public Bits? Bits;
    public bool Done;
    public List<int>? List;
}

/// <summary>
/// TARTAN (docs/fable/design-r1.md): striped, receiver-driven dissemination. Each piece belongs to stripe i mod k; a node
/// relays only its duty stripe (to its backbone and its children) and has one active parent per other stripe, so pushes
/// need no knowledge of what peers hold. Digests every TAU_H and pulls from any holder are the repair path; lost vote
/// pieces are repaired on the relation by sequence numbers and NACKs; the uplink is a token bucket at 85 % of the line
/// with four queues, and each receiver grants every relation a share of 80 % of its downlink.
/// MVP of §6.2: relations built once before the first object, no stem, no elision, no churn, no strikes.
/// </summary>
public sealed class Tartan : Protocol, IPublisher, IObjectAware
{
    private const int KTick = 1;
    private const int KBucket = 2;
    private const int KVerified = 3;
    private const long Tick = 10 * Sim.Ms;
    private const int FlowSlackBytes = 2 * 1500;

    private readonly TartanParams _p;
    private readonly Tracker _tracker;
    private readonly AppStats _stats;
    private readonly TartanStats _ts;
    private readonly Dictionary<int, Obj> _objs = new();
    private readonly RoundRobin[] _q = { new(), new(), new(), new() };
    private double _tokens;
    private long _tokensAt;
    private bool _bucketArmed;
    private bool _tickArmed;
    private long _lastTau;

    public Tartan(TartanParams p, Tracker tracker, AppStats stats, TartanStats ts)
    {
        _p = p;
        _tracker = tracker;
        _stats = stats;
        _ts = ts;
    }

    // ---------------------------------------------------------------- relations (built by TartanOverlay)

    public int Duty = -1;
    public bool RepushEnabled;
    public readonly Dictionary<int, Peer> Parent = new();
    public readonly Dictionary<int, List<Peer>> Injection = new();
    public readonly List<Peer> Children = new();
    public readonly Dictionary<Peer, int> ChildStripes = new();
    public readonly List<Peer> Bb = new();
    public readonly List<Peer> Lazy = new();
    public readonly Dictionary<Peer, List<int>> ParentOf = new();
    public readonly Dictionary<int, List<Peer>> RepushChildren = new();

    public int Relations => Children.Count + Bb.Count + RepushChildren.Values.Sum(l => l.Count);

    /// <summary>Debug summary of relations and object state.</summary>
    public string Diag() => $"node {Host.Id} duty {Duty} parents {Parent.Count} children {Children.Count} bb {Bb.Count} lazy {Lazy.Count} conns {Host.Peers.Count} up {Host.Net.UpBps / 1e6:F0} | "
        + string.Join("; ", _objs.Values.Select(o => $"have {o.Have.Count}/{o.Need} known {o.Known.Count} pulling {o.Pulling.Count} complete {o.Complete}"));

    /// <summary>Δ9: log2 of the stripe-relations this relay can still serve within T_B.</summary>
    public int HeadroomBucket(double bytesPerStripe)
    {
        double capacity = _p.RhoUp * Host.Net.UpBps / 8 * (_p.TB / 1e9) / bytesPerStripe;
        double free = capacity - Relations;
        return free < 1 ? 0 : 1 + (int)Math.Floor(Math.Log2(free));
    }

    /// <summary>R4 load if one more relation were accepted, as a share of the slot budget.</summary>
    public double LoadWithOneMore(double bytesPerStripe)
        => (Relations + 1) * bytesPerStripe / (_p.RhoUp * Host.Net.UpBps / 8 * (_p.TB / 1e9));

    private sealed class PeerInfo
    {
        public readonly Dictionary<int, OutRel> Out = new();
        public readonly Dictionary<int, InRel> In = new();
        public double GrantTokens;
        public long GrantAt;
        public double GrantRate;
        public int Outstanding;
        public HashSet<int>? Signed;
        public long LastArrival = -1;
        public long LastStatus = -1;

        /// <summary>Δ5: the remote asked me not to push its backbone stripes to it.</summary>
        public bool QuietToRemote;

        /// <summary>Δ5: per backbone in-relation, copies that arrived first / after another, this object.</summary>
        public int BbFirst;
        public int BbDup;
        public bool QuietedByMe;
    }

    private sealed class OutRel
    {
        public int Seq;
        public readonly Dictionary<int, (Obj O, int I, long At)> Log = new();
        public long LastSent = -1;
        public bool StatusDue;
    }

    private sealed class InRel
    {
        public int SeqHi = -1;
        public readonly Dictionary<int, long> Missing = new();
        public readonly Dictionary<int, long> Nacked = new();
        public readonly Dictionary<int, int> NackTries = new();
        public int Qlen;
        public long QlenAt;
        public long LastPiece = -1;
        public long LastBacklog = -1;
        public readonly Queue<(long At, int Bytes)> Recent = new();
        public long RecentBytes;

        public void Note(long now, int bytes, int qlen)
        {
            LastPiece = now;
            Qlen = qlen;
            QlenAt = now;
            if (qlen > 0)
                LastBacklog = now;
            Recent.Enqueue((now, bytes));
            RecentBytes += bytes;
            Trim(now);
        }

        public void Trim(long now)
        {
            while (Recent.Count > 0 && now - Recent.Peek().At > 500 * Sim.Ms)
                RecentBytes -= Recent.Dequeue().Bytes;
        }
    }

    private PeerInfo Info(Peer p) => (PeerInfo)(p.State ??= new PeerInfo());

    public override void OnPeerAdded(Peer p) => p.State = new PeerInfo();

    // ---------------------------------------------------------------- objects

    private sealed class Obj
    {
        public required int Key;
        public required Content Content;
        public required int N;
        public required int Need;
        public required int PieceBytes;
        public required Bits Have;

        /// <summary>What digests show: received pieces, and at a source only the pieces whose first copy has left.</summary>
        public required Bits Advertised;
        public bool Source;
        public required Bits Known;
        public required long[] FirstKnown;
        public required Content?[] Pieces;
        public readonly Dictionary<Peer, Bits> PeerHave = new();
        public readonly HashSet<Peer> PeerDone = new();
        public readonly Dictionary<Peer, Bits> Sent = new();
        public readonly Dictionary<int, (Peer Peer, long Deadline, int Tries)> Pulling = new();
        public readonly HashSet<Peer> Bad = new();
        public readonly HashSet<int> Relayed = new();
        public bool Complete;
        public bool Dirty;
        public long LastChange;
        public bool FinalSent;
        public long Expires;
        public long LastRepair;
        public long LastChunkAt = -1;
        public long KnownAt;
        public readonly Dictionary<int, long> PullSentAt = new();
        public readonly HashSet<int> PullExtended = new();
    }

    private int ObjKeyOf(Content c) => _p.Coded ? c.Id : -1 - c.Set;

    private Obj GetObj(Content c)
    {
        int key = ObjKeyOf(c);
        if (_objs.TryGetValue(key, out Obj? o))
            return o;
        int n;
        int need;
        int pieceBytes;
        if (_p.Coded)
        {
            // K = uncompressed size / 16 KiB, as EIP-8411's scheme and SEACAST (the payload's snappy ratio is 0.7117).
            int kData = Math.Max(1, (int)Math.Ceiling(c.Bytes / _p.CompressionRatio / _p.ChunkInputBytes));
            n = 2 * kData;
            need = kData;
            pieceBytes = (c.Bytes + kData - 1) / kData + _p.ChunkHeaderBytes;
        }
        else
        {
            n = _tracker.Sets[c.Set].TotalPieces;
            need = n;
            pieceBytes = _p.VoteBytes;
        }

        o = new Obj
        {
            Key = key,
            Content = c,
            N = n,
            Need = need,
            PieceBytes = pieceBytes,
            Have = new Bits(n),
            Advertised = new Bits(n),
            Known = new Bits(n),
            FirstKnown = new long[n],
            Pieces = new Content?[n],
            Expires = Now + 24 * Sim.Sec,
            KnownAt = Now,
        };
        _objs[key] = o;
        ArmTick();
        return o;
    }

    public void OnObjectKnown(Content c)
    {
        if (_p.Coded)
            GetObj(c);
    }

    private int StripeOf(int i) => i % _p.K;

    private bool IsDuty(int j) => j == Duty || (RepushEnabled && RepushChildren.ContainsKey(j));

    // ---------------------------------------------------------------- E3 publish / inject

    public void Publish(Content c)
    {
        Obj o = GetObj(c);
        if (_p.Coded)
        {
            o.Have.SetAll();
            o.Source = true;
            o.Complete = true;
            _tracker.Deliver(Host.Id, c, Now);
            int parity = Math.Max((int)Math.Ceiling(_p.Omega * o.Need), (int)Math.Ceiling(o.Need / (double)(_p.K - 1)));
            bool fast = _p.RhoUp * Host.Net.UpBps / 8 * 0.1 >= 4.0 * c.Bytes;
            for (int i = 0; i < Math.Min(o.N, o.Need + parity); i++)
                Inject(o, i, fast);
            o.Dirty = true;
            return;
        }

        for (int k = 0; k < c.Pieces; k++)
        {
            int idx = c.Index + k;
            var piece = new Content
            {
                Id = _tracker.NextId(),
                Origin = c.Origin,
                Bytes = _p.VoteBytes,
                Pieces = 1,
                Slot = c.Slot,
                Set = c.Set,
                Topic = c.Topic,
                PublishTime = c.PublishTime,
                Parent = c,
                Index = idx,
            };
            o.Pieces[idx] = piece;
            o.Have.Set(idx);
            o.Advertised.Set(idx);
            o.Known.Set(idx);
            _tracker.Deliver(Host.Id, piece, Now);
            Inject(o, idx, fast: false);
        }

        o.Dirty = true;
        o.LastChange = Now;
        CheckComplete(o, null);
    }

    private int _injAlt;

    private void Inject(Obj o, int i, bool fast)
    {
        int j = StripeOf(i);
        if (j == Duty)
        {
            Peer? first = null;
            if (Bb.Count > 0)
            {
                first = Bb[_injAlt++ % Bb.Count];
                Enqueue(1, first, MakePiece(o, i, j, 0, path: 1));
            }

            foreach (Peer q in Bb)
            {
                if (q != first)
                    Enqueue(2, q, MakePiece(o, i, j, 0, path: 1));
            }

            foreach (Peer q in ChildrenOf(j))
                Enqueue(2, q, MakePiece(o, i, j, 0, path: 0));
            o.Relayed.Add(i);
            return;
        }

        if (!Injection.TryGetValue(j, out List<Peer>? targets) || targets.Count == 0)
        {
            // No parent for this stripe (connection budget): any connected relay of the stripe, else make it pullable.
            Peer? relay = Host.Peers.FirstOrDefault(q => q.Remote.Proto is Tartan t && t.Duty == j);
            if (relay != null)
            {
                Enqueue(1, relay, MakePiece(o, i, j, 0, path: 0));
            }
            else
            {
                o.Advertised.Set(i);
                o.Dirty = true;
            }

            return;
        }
        int copies = fast ? Math.Min(_p.InjR, targets.Count) : 1;
        if (copies == 1)
        {
            Enqueue(1, targets[_injAlt++ % Math.Min(2, targets.Count)], MakePiece(o, i, j, 0, path: 0));
        }
        else
        {
            for (int c = 0; c < copies; c++)
                Enqueue(1, targets[c], MakePiece(o, i, j, 0, path: 0));
        }
    }

    private IEnumerable<Peer> ChildrenOf(int j)
    {
        if (j == Duty)
        {
            foreach (Peer q in Children)
                yield return q;
        }

        if (RepushEnabled && RepushChildren.TryGetValue(j, out List<Peer>? extra))
        {
            foreach (Peer q in extra)
                yield return q;
        }
    }

    private TMsg MakePiece(Obj o, int i, int stripe, int hops, byte path) => new(o.PieceBytes, TMsg.Piece)
    {
        ObjKey = o.Key,
        Obj = o.Content,
        Index = i,
        PieceContent = o.Pieces[i],
        Stripe = stripe,
        Hops = hops,
        Path = path,
    };

    // ---------------------------------------------------------------- E5 receive

    public override void OnMessage(Peer from, Message msg)
    {
        var m = (TMsg)msg;
        switch (m.Kind)
        {
            case TMsg.Piece:
                OnPiece(from, m);
                break;
            case TMsg.Have:
                _stats.ControlRx += m.Size;
                OnHave(from, m);
                break;
            case TMsg.Pull:
                _stats.ControlRx += m.Size;
                OnPull(from, m);
                break;
            case TMsg.Nack:
                _stats.ControlRx += m.Size;
                OnNack(from, m);
                break;
            case TMsg.Status:
                _stats.ControlRx += m.Size;
                OnStatus(from, m);
                break;
        }
    }

    private void OnPiece(Peer from, TMsg m)
    {
        Obj o = GetObj(m.Obj!);
        int i = m.Index;
        int j = m.Stripe;
        if (m.Seq >= 0)
            TrackSeq(from, j, m.Seq, m.Qlen);
        else
            NoteQlen(from, j, m.Qlen);
        (o.PeerHave.TryGetValue(from, out Bits? ph) ? ph : o.PeerHave[from] = new Bits(o.N)).Set(i);
        PeerInfo fromInfo = Info(from);
        fromInfo.LastArrival = Now;
        if (!fromInfo.In.TryGetValue(j, out InRel? inRel))
            fromInfo.In[j] = inRel = new InRel();
        inRel.Note(Now, m.Size, m.Qlen);
        NoteRx(m.Size);
        o.LastChunkAt = Now;
        bool pulled = false;
        if (o.Pulling.Remove(i, out var pl))
        {
            Info(pl.Peer).Outstanding = Math.Max(0, Info(pl.Peer).Outstanding - 1);
            pulled = true;
        }
        bool duty = IsDuty(j);
        if (_p.Prune && j == Duty && Bb.Contains(from))
        {
            if (o.Have[i])
                fromInfo.BbDup++;
            else
                fromInfo.BbFirst++;
        }

        if (o.Have[i] || o.Complete)
        {
            _stats.DuplicateRx += m.Size;
            if (duty)
                _ts.DupDuty++;
            else
                _ts.DupNonDuty++;
            return;
        }

        _stats.UsefulRx += m.Size;
        if (duty)
            _ts.FirstDuty++;
        else
            _ts.FirstNonDuty++;
        switch (m.Path)
        {
            case 0: _ts.ByPush++; break;
            case 1: _ts.ByBackbone++; break;
            case 2: _ts.ByNack++; break;
            default: _ts.ByPull++; break;
        }

        o.Have.Set(i);
        o.Advertised.Set(i);
        o.Known.Set(i);
        o.Pieces[i] = m.PieceContent;

        // Δ2 line 12: a piece that came by PULL tells the parent so it can drop its queued copy.
        if (_p.Round2 && pulled && Parent.TryGetValue(j, out Peer? par) && par != from)
            SendControl(par, new TMsg(_p.ControlBase + Bits.WireBytes(o.N), TMsg.Have) { ObjKey = o.Key, Obj = o.Content, Bits = o.Advertised.Clone() });
        o.Dirty = true;
        o.LastChange = Now;
        if (!_p.Coded)
            _tracker.Deliver(Host.Id, m.PieceContent!, Now);
        CheckComplete(o, m);

        if (duty)
            Host.Cpu(_p.VerifyNs, KVerified, (o, i, from, m.Hops));
    }

    private void CheckComplete(Obj o, TMsg? last)
    {
        if (o.Complete || o.Have.Count < o.Need)
            return;
        o.Complete = true;
        if (_p.Prune)
            PruneBackbone();
        if (last != null)
        {
            _ts.LastHops.Add(last.Hops + 1);
            _ts.LastLatency.Add(Sim.ToSec(Now - o.Content.PublishTime));
        }

        if (_p.Coded)
        {
            _tracker.Deliver(Host.Id, o.Content, Now);
            foreach (var pending in o.Pulling.Values)
                Info(pending.Peer).Outstanding = Math.Max(0, Info(pending.Peer).Outstanding - 1);
            o.Pulling.Clear();
            var done = new TMsg(_p.ControlBase + Bits.WireBytes(o.N), TMsg.Have) { ObjKey = o.Key, Obj = o.Content, Bits = AllBits(o.N), Done = true };
            foreach (Peer q in Parent.Values.Concat(Bb).Concat(Lazy).Distinct())
                SendControl(q, done);

            // E12: regenerate the duty chunks never relayed (systematic + eager parity) and relay them.
            int parity = Math.Max((int)Math.Ceiling(_p.Omega * o.Need), (int)Math.Ceiling(o.Need / (double)(_p.K - 1)));
            for (int i = 0; i < Math.Min(o.N, o.Need + parity); i++)
            {
                if (IsDuty(StripeOf(i)) && !o.Relayed.Contains(i))
                    Relay(o, i, null, 0);
            }

            o.Have.SetAll();
            o.Advertised.SetAll();
        }
    }

    private static Bits AllBits(int n)
    {
        var b = new Bits(n);
        b.SetAll();
        return b;
    }

    public override void OnCpuDone(int kind, object? obj)
    {
        if (kind != KVerified)
            return;
        (Obj o, int i, Peer from, int hops) = ((Obj, int, Peer, int))obj!;
        Relay(o, i, from, hops + 1);
    }

    private void Relay(Obj o, int i, Peer? from, int hops)
    {
        if (!o.Relayed.Add(i))
            return;
        int j = StripeOf(i);
        if (j == Duty)
        {
            foreach (Peer q in Bb)
            {
                if (Info(q).QuietToRemote)
                    continue;
                if (q != from && !PeerHas(o, q, i))
                    Enqueue(1, q, MakePiece(o, i, j, hops, path: 1));
            }
        }

        foreach (Peer q in ChildrenOf(j))
        {
            if (q != from && !PeerHas(o, q, i))
                Enqueue(2, q, MakePiece(o, i, j, hops, path: 0));
        }
    }

    private bool PeerHas(Obj o, Peer q, int i) => o.PeerDone.Contains(q) || (o.PeerHave.TryGetValue(q, out Bits? b) && b[i]);

    // ---------------------------------------------------------------- E6/E7 relation loss repair (unreliable pieces)

    private void TrackSeq(Peer p, int j, int seq, int qlen)
    {
        PeerInfo info = Info(p);
        if (!info.In.TryGetValue(j, out InRel? r))
            info.In[j] = r = new InRel();
        for (int y = r.SeqHi + 1; y < seq; y++)
            r.Missing[y] = Now;
        r.SeqHi = Math.Max(r.SeqHi, seq);
        r.Missing.Remove(seq);
        r.Nacked.Remove(seq);
        r.Qlen = qlen;
    }

    private void NoteQlen(Peer p, int j, int qlen)
    {
        PeerInfo info = Info(p);
        if (!info.In.TryGetValue(j, out InRel? r))
            info.In[j] = r = new InRel();
        r.Qlen = qlen;
    }

    private void OnStatus(Peer p, TMsg m)
    {
        PeerInfo info = Info(p);
        if (!info.In.TryGetValue(m.Stripe, out InRel? r))
            info.In[m.Stripe] = r = new InRel();
        for (int y = r.SeqHi + 1; y <= m.Seq; y++)
            r.Missing[y] = Now;
        r.SeqHi = Math.Max(r.SeqHi, m.Seq);
        r.Qlen = m.Qlen;
        r.QlenAt = Now;
        if (m.Qlen > 0)
            r.LastBacklog = Now;
    }

    private void OnNack(Peer p, TMsg m)
    {
        PeerInfo info = Info(p);
        if (!info.Out.TryGetValue(m.Stripe, out OutRel? r))
            return;
        foreach (int y in m.List!)
        {
            if (!r.Log.TryGetValue(y, out var e) || PeerHas(e.O, p, e.I) || e.O.Complete && !_p.Coded && false)
                continue;
            Enqueue(1, p, MakePiece(e.O, e.I, m.Stripe, 0, path: 2));
        }
    }

    private void NackScan()
    {
        foreach (Peer p in Host.Peers)
        {
            if (p.State is not PeerInfo info)
                continue;
            foreach ((int j, InRel r) in info.In)
            {
                if (r.Missing.Count == 0)
                    continue;
                List<int>? nack = null;
                foreach ((int y, long at) in r.Missing)
                {
                    if (Now - at < _p.Reorder)
                        continue;
                    if (r.Nacked.TryGetValue(y, out long nat))
                    {
                        if (Now - nat > (long)(1.5 * p.In.SmoothedRtt) + 30 * Sim.Ms)
                        {
                            int tries = r.NackTries.GetValueOrDefault(y);
                            if (_p.Round2 && tries < 1)
                            {
                                r.NackTries[y] = tries + 1;
                                r.Nacked.Remove(y);
                                (nack ??= new()).Add(y);
                            }
                            else
                            {
                                (nack ??= new()).Add(-1 - y);
                            }
                        }

                        continue;
                    }

                    (nack ??= new()).Add(y);
                }

                if (nack == null)
                    continue;
                var send = new List<int>();
                foreach (int y in nack)
                {
                    if (y < 0)
                    {
                        r.Missing.Remove(-1 - y);
                        r.Nacked.Remove(-1 - y);
                        continue;
                    }

                    r.Nacked[y] = Now;
                    send.Add(y);
                }

                if (send.Count > 0)
                {
                    _ts.Nacks += send.Count;
                    SendControl(p, new TMsg(4 + 2 * send.Count, TMsg.Nack) { Stripe = j, List = send });
                }
            }
        }
    }

    private void StatusScan()
    {
        foreach (Peer p in Host.Peers)
        {
            if (p.State is not PeerInfo info)
                continue;
            int backlog = _q[1].Count(p) + _q[2].Count(p);
            if (_p.Round2 && backlog > 0 && Now - info.LastStatus >= 100 * Sim.Ms)
            {
                info.LastStatus = Now;
                foreach ((int j, OutRel r) in info.Out)
                    SendControl(p, new TMsg(6, TMsg.Status) { Stripe = j, Seq = r.Seq - 1, Qlen = backlog });
            }

            foreach ((int j, OutRel r) in info.Out)
            {
                if (r.StatusDue && Now - r.LastSent >= 20 * Sim.Ms)
                {
                    r.StatusDue = false;
                    SendControl(p, new TMsg(6, TMsg.Status) { Stripe = j, Seq = r.Seq - 1, Qlen = _q[1].Count(p) + _q[2].Count(p) });
                }

                if (r.Log.Count > 512)
                {
                    foreach (int y in r.Log.Where(kv => Now - kv.Value.At > 2 * Sim.Sec).Select(kv => kv.Key).ToList())
                        r.Log.Remove(y);
                }
            }
        }
    }

    // ---------------------------------------------------------------- E8/E9 digests and lazy path

    private void Digests()
    {
        foreach (Obj o in _objs.Values)
        {
            bool send = o.Dirty || (!o.FinalSent && Now - o.LastChange >= 2 * _p.TauH);
            if (!send)
                continue;
            if (!o.Dirty)
                o.FinalSent = true;
            o.Dirty = false;
            var m = new TMsg(_p.ControlBase + Bits.WireBytes(o.N), TMsg.Have) { ObjKey = o.Key, Obj = o.Content, Bits = o.Advertised.Clone(), Done = o.Complete && !o.Source };
            IEnumerable<Peer> targets = _p.Coded ? Lazy.Concat(Parent.Values).Concat(Bb).Distinct() : Lazy;
            foreach (Peer q in targets)
                SendControl(q, m);
        }
    }

    private void OnHave(Peer p, TMsg m)
    {
        Obj o = GetObj(m.Obj!);
        if (!o.PeerHave.TryGetValue(p, out Bits? ph))
            o.PeerHave[p] = ph = new Bits(o.N);
        foreach (int i in m.Bits!.Minus(ph))
        {
            ph.Set(i);
            if (o.Known.Set(i))
                o.FirstKnown[i] = Now;
        }

        if (m.Done)
            o.PeerDone.Add(p);
    }

    private readonly Queue<(long At, int Bytes)> _rx = new();
    private long _rxBytes;

    private void NoteRx(int bytes)
    {
        _rx.Enqueue((Now, bytes));
        _rxBytes += bytes;
        while (_rx.Count > 0 && Now - _rx.Peek().At > 500 * Sim.Ms)
            _rxBytes -= _rx.Dequeue().Bytes;
    }

    private bool Saturated()
    {
        while (_rx.Count > 0 && Now - _rx.Peek().At > 500 * Sim.Ms)
            _rxBytes -= _rx.Dequeue().Bytes;
        return _rxBytes >= _p.Sat * (_p.RhoDown * Host.Net.DownBps / 8) * 0.5;
    }

    /// <summary>Δ2 (design-r2 E9′): pull only on evidence that the eager path failed.</summary>
    private void RepairR2(Obj o)
    {
        if (o.Complete || Now > o.Expires || o.Known.Count <= o.Have.Count || Now - o.LastRepair < 20 * Sim.Ms)
            return;
        o.LastRepair = Now;
        double grantIn = _p.RhoDown * Host.Net.DownBps / 8 / (_p.K + 4);

        // Δ3 E11′: time out pulls; a holder that delivered anything since the PULL gets one extension.
        foreach (int i in o.Pulling.Where(kv => Now > kv.Value.Deadline).Select(kv => kv.Key).ToList())
        {
            (Peer h, long deadline, int tries) = o.Pulling[i];
            long sentAt = o.PullSentAt.GetValueOrDefault(i);
            if (Info(h).LastArrival > sentAt && o.PullExtended.Add(i))
            {
                o.Pulling[i] = (h, Now + (deadline - sentAt), tries);
                continue;
            }

            o.Pulling.Remove(i);
            o.Bad.Add(h);
            Info(h).Outstanding = Math.Max(0, Info(h).Outstanding - 1);
            _ts.PullTimeouts++;
        }

        bool sat = Saturated();
        var want = new List<int>();
        if (_p.Coded)
        {
            bool silent = Now - Math.Max(o.LastChunkAt, o.KnownAt) >= _p.TStall;
            bool aged = false;
            if (!sat)
            {
                foreach (int i in o.Known.Minus(o.Have))
                {
                    if (Now - o.FirstKnown[i] >= _p.TAgeB)
                    {
                        aged = true;
                        break;
                    }
                }
            }

            int room = o.Need - o.Have.Count - o.Pulling.Count;
            if ((silent || aged) && room > 0)
            {
                want = o.Known.Minus(o.Have).Where(i => !o.Pulling.ContainsKey(i))
                    .OrderBy(i => o.FirstKnown[i]).Take(room).ToList();
            }
        }
        else
        {
            double bStripe = o.N * (double)o.PieceBytes / _p.K;
            var byStripe = new Dictionary<int, List<int>>();
            foreach (int i in o.Known.Minus(o.Have))
            {
                if (o.Pulling.ContainsKey(i))
                    continue;
                int j = StripeOf(i);
                if (!byStripe.TryGetValue(j, out List<int>? l))
                    byStripe[j] = l = new List<int>();
                l.Add(i);
            }

            foreach ((int j, List<int> missing) in byStripe)
            {
                long lastPiece = -1, lastBacklog = -1, qlenAt = -1, bytes = 0;
                int qlen = 0;
                IEnumerable<Peer> sources = j == Duty ? Bb : Parent.TryGetValue(j, out Peer? par) ? new[] { par } : Array.Empty<Peer>();
                foreach (Peer src in sources)
                {
                    if (!Info(src).In.TryGetValue(j, out InRel? r))
                        continue;
                    r.Trim(Now);
                    lastPiece = Math.Max(lastPiece, r.LastPiece);
                    lastBacklog = Math.Max(lastBacklog, r.LastBacklog);
                    if (r.QlenAt > qlenAt)
                    {
                        qlenAt = r.QlenAt;
                        qlen = r.Qlen;
                    }

                    bytes += r.RecentBytes;
                }

                bool silent = Now - Math.Max(Math.Max(lastPiece, lastBacklog), o.KnownAt) >= _p.TStall;
                bool claims = qlen > 0 && Now - qlenAt < _p.TStall;
                bool slow = !sat && claims && bytes < 0.5 * bStripe / (_p.TSlow / 1e9);
                if (!silent && !slow)
                    continue;
                foreach (int i in missing)
                {
                    if (Now - o.FirstKnown[i] >= _p.TStall)
                        want.Add(i);
                }
            }
        }

        var perHolder = new Dictionary<Peer, List<int>>();
        foreach (int i in want)
        {
            Peer? best = null;
            double bestCost = double.MaxValue;
            foreach ((Peer h, Bits hb) in o.PeerHave)
            {
                if (!hb[i] || o.Bad.Contains(h) || Info(h).Outstanding >= _p.PullWindow)
                    continue;
                double cost = h.Out.SmoothedRtt / 1e9 + Info(h).Outstanding * o.PieceBytes / grantIn;
                if (cost < bestCost)
                {
                    bestCost = cost;
                    best = h;
                }
            }

            if (best == null)
                continue;
            int outstanding = ++Info(best).Outstanding;
            long deadline = Now + 2 * best.Out.SmoothedRtt + 50 * Sim.Ms + (long)(outstanding * o.PieceBytes / _p.PullRateMin * 1e9);
            o.Pulling[i] = (best, deadline, 1);
            o.PullSentAt[i] = Now;
            if (!perHolder.TryGetValue(best, out List<int>? l))
                perHolder[best] = l = new List<int>();
            l.Add(i);
        }

        foreach ((Peer h, List<int> l) in perHolder)
        {
            _ts.Pulls += l.Count;
            SendControl(h, new TMsg(10 + 2 * l.Count, TMsg.Pull) { ObjKey = o.Key, Obj = o.Content, List = l });
        }
    }

    private void Repair(Obj o)
    {
        if (_p.Round2)
        {
            RepairR2(o);
            return;
        }


        if (o.Complete || Now > o.Expires || o.Known.Count <= o.Have.Count)
            return;
        if (Now - o.LastRepair < 20 * Sim.Ms)
            return;
        o.LastRepair = Now;

        foreach (int i in o.Pulling.Where(kv => Now > kv.Value.Deadline).Select(kv => kv.Key).ToList())
        {
            (Peer h, _, int tries) = o.Pulling[i];
            o.Pulling.Remove(i);
            o.Bad.Add(h);
            Info(h).Outstanding = Math.Max(0, Info(h).Outstanding - 1);
            _ts.PullTimeouts++;
        }

        double grantIn = _p.RhoDown * Host.Net.DownBps / 8 / (_p.K + 4);
        var want = new List<int>();
        foreach (int i in o.Known.Minus(o.Have))
        {
            if (o.Pulling.ContainsKey(i))
                continue;
            int j = StripeOf(i);
            int qlen = 0;
            if (Parent.TryGetValue(j, out Peer? par) && Info(par).In.TryGetValue(j, out InRel? r))
                qlen = r.Qlen;
            long wait = Math.Min(_p.TLazy + (long)(qlen * o.PieceBytes / grantIn * 1e9), _p.TLagMax);
            if (Now - o.FirstKnown[i] >= wait)
                want.Add(i);
        }

        if (_p.Coded)
        {
            int inFlight = o.Pulling.Count;
            int need = o.Need - o.Have.Count - inFlight;
            if (want.Count > need)
                want = want.GetRange(0, Math.Max(0, need));
        }

        var perHolder = new Dictionary<Peer, List<int>>();
        foreach (int i in want)
        {
            Peer? best = null;
            double bestCost = double.MaxValue;
            foreach ((Peer h, Bits hb) in o.PeerHave)
            {
                if (!hb[i] || o.Bad.Contains(h) || Info(h).Outstanding >= _p.PullWindow)
                    continue;
                double cost = h.Out.SmoothedRtt / 1e9 + Info(h).Outstanding * o.PieceBytes / grantIn;
                if (cost < bestCost)
                {
                    bestCost = cost;
                    best = h;
                }
            }

            if (best == null)
                continue;
            Info(best).Outstanding++;
            o.Pulling[i] = (best, Now + (long)(1.5 * best.Out.SmoothedRtt) + (long)(o.PieceBytes / grantIn * 1e9) + 30 * Sim.Ms, 1);
            if (!perHolder.TryGetValue(best, out List<int>? l))
                perHolder[best] = l = new List<int>();
            l.Add(i);
        }

        foreach ((Peer h, List<int> l) in perHolder)
        {
            _ts.Pulls += l.Count;
            SendControl(h, new TMsg(10 + 2 * l.Count, TMsg.Pull) { ObjKey = o.Key, Obj = o.Content, List = l });
        }
    }

    private void OnPull(Peer p, TMsg m)
    {
        Obj o = GetObj(m.Obj!);
        if (!o.Sent.TryGetValue(p, out Bits? sent))
            o.Sent[p] = sent = new Bits(o.N);
        int cap = _p.Coded ? 4 : 64;
        foreach (int i in m.List!)
        {
            if (_p.Round2 && _q[3].Count(p) >= cap)
                break;
            if (!o.Have[i] || !sent.Set(i))
                continue;
            Enqueue(3, p, MakePiece(o, i, StripeOf(i), 0, path: 3));
        }
    }

    // ---------------------------------------------------------------- E13 uplink scheduler

    private sealed class RoundRobin
    {
        private readonly Dictionary<Peer, Queue<TMsg>> _byPeer = new();
        private readonly LinkedList<Peer> _ring = new();

        public int Total { get; private set; }

        public int Count(Peer p) => _byPeer.TryGetValue(p, out Queue<TMsg>? q) ? q.Count : 0;

        public void Add(Peer p, TMsg m)
        {
            if (!_byPeer.TryGetValue(p, out Queue<TMsg>? q))
                _byPeer[p] = q = new Queue<TMsg>();
            if (q.Count == 0)
                _ring.AddLast(p);
            q.Enqueue(m);
            Total++;
        }

        /// <summary>Next (peer, message) whose peer passes <paramref name="ready"/>, rotating the ring; null if none.</summary>
        public (Peer, TMsg)? Next(Func<Peer, TMsg, bool> ready, Func<Peer, TMsg, bool> useful, ref long dropped)
        {
            int n = _ring.Count;
            for (int k = 0; k < n; k++)
            {
                Peer p = _ring.First!.Value;
                _ring.RemoveFirst();
                Queue<TMsg> q = _byPeer[p];
                while (q.Count > 0 && !useful(p, q.Peek()))
                {
                    q.Dequeue();
                    Total--;
                    dropped++;
                }

                if (q.Count == 0)
                    continue;
                if (!ready(p, q.Peek()))
                {
                    _ring.AddLast(p);
                    continue;
                }

                TMsg m = q.Dequeue();
                Total--;
                if (q.Count > 0)
                    _ring.AddLast(p);
                return (p, m);
            }

            return null;
        }
    }

    private void Enqueue(int prio, Peer q, TMsg m)
    {
        _q[prio].Add(q, m);
        Pump();
    }

    private void SendControl(Peer q, TMsg m)
    {
        q.Send(m, StreamMode.Unreliable, 0);
        _stats.ControlTx += m.Size;
        _tokens -= m.Size;
    }

    private bool Useful(Peer q, TMsg m)
    {
        if (!_objs.TryGetValue(m.ObjKey, out Obj? o) || Now > o.Expires)
            return false;
        return !PeerHas(o, q, m.Index);
    }

    private bool Ready(Peer q, TMsg m)
    {
        if (q.Out.UnsentBytes > FlowSlackBytes)
            return false;
        PeerInfo info = Info(q);
        if (info.GrantRate <= 0 || _p.Grants && info.GrantRate <= 0)
            info.GrantRate = _p.RhoDown * q.Remote.Net.DownBps / 8 / (_p.K + 4);
        double depth = Math.Max(3 * m.Size, 3000);
        info.GrantTokens = Math.Min(depth, info.GrantTokens + (Now - info.GrantAt) / 1e9 * info.GrantRate);
        info.GrantAt = Now;
        return info.GrantTokens >= m.Size || info.GrantTokens >= depth - 1;
    }

    private void Pump()
    {
        double rate = _p.RhoUp * Host.Net.UpBps / 8;
        while (true)
        {
            _tokens = Math.Min(3000, _tokens + (Now - _tokensAt) / 1e9 * rate);
            _tokensAt = Now;
            if (_tokens < 0)
            {
                ArmBucket((long)(-_tokens / rate * 1e9) + 1);
                return;
            }

            (Peer, TMsg)? next = null;
            long dropped = 0;
            if (_q[3].Total > 0)
                next = _q[3].Next(Ready, Useful, ref dropped);
            for (int prio = 1; next == null && prio <= 2; prio++)
            {
                if (_q[prio].Total > 0)
                    next = _q[prio].Next(Ready, Useful, ref dropped);
            }

            _ts.Dropped += dropped;
            if (next == null)
            {
                if (_q[1].Total + _q[2].Total + _q[3].Total > 0)
                    ArmBucket(2 * Sim.Ms);
                return;
            }

            (Peer q, TMsg m) = next.Value;
            Send(q, m);
            _tokens -= m.Size + 58;
        }
    }

    private void Send(Peer q, TMsg m)
    {
        PeerInfo info = Info(q);
        if (_p.RootSignatureBytes > 0 && _objs.TryGetValue(m.ObjKey, out Obj? so)
            && !(so.PeerHave.TryGetValue(q, out Bits? qh) && qh.Count > 0) && (info.Signed ??= new HashSet<int>()).Add(m.ObjKey))
        {
            var signed = new TMsg(m.Size + _p.RootSignatureBytes, m.Kind)
            {
                ObjKey = m.ObjKey, Obj = m.Obj, Index = m.Index, PieceContent = m.PieceContent, Stripe = m.Stripe, Hops = m.Hops, Path = m.Path,
            };
            m = signed;
        }

        info.GrantTokens -= m.Size;
        if (!_objs.TryGetValue(m.ObjKey, out Obj? o))
            return;
        (o.PeerHave.TryGetValue(q, out Bits? ph) ? ph : o.PeerHave[q] = new Bits(o.N)).Set(m.Index);
        if (o.Source && o.Advertised.Set(m.Index))
            o.Dirty = true;
        StreamMode mode = _p.Coded ? StreamMode.OwnStream : StreamMode.Unreliable;
        m.Qlen = _q[1].Count(q) + _q[2].Count(q);
        if (!_p.Coded)
        {
            if (!info.Out.TryGetValue(m.Stripe, out OutRel? r))
                info.Out[m.Stripe] = r = new OutRel();
            m.Seq = r.Seq++;
            m.Qlen = _q[1].Count(q) + _q[2].Count(q);
            r.Log[m.Seq] = (o, m.Index, Now);
            r.LastSent = Now;
            r.StatusDue = true;
        }

        q.Out.Write(m, mode, 1);
        _stats.DataTx += m.Size;
    }

    private void ArmBucket(long delay)
    {
        if (_bucketArmed)
            return;
        _bucketArmed = true;
        SetTimer(Math.Max(1, delay), KBucket);
    }

    private void ArmTick()
    {
        if (_tickArmed)
            return;
        _tickArmed = true;
        SetTimer(Tick, KTick);
    }

    public override void OnWritable(Peer p) => Pump();

    private long _lastGrant;

    /// <summary>The remote side's record of me, i.e. where a control message I send takes effect.</summary>
    private static PeerInfo RemoteInfo(Peer q) => (PeerInfo)(((Peer)q.In.SenderTag!).State ??= new PeerInfo());

    /// <summary>Δ4 (design-r2 G1): half of the downlink spread evenly, half by declared backlog.</summary>
    private void UpdateGrants()
    {
        double total = _p.RhoDown * Host.Net.DownBps / 8;
        var rel = Parent.Values.Concat(Bb).Distinct().ToList();
        if (rel.Count == 0)
            return;
        double baseRate = total / (2.0 * rel.Count);
        double w = 0;
        var qlens = new double[rel.Count];
        for (int k = 0; k < rel.Count; k++)
        {
            foreach (InRel r in Info(rel[k]).In.Values)
            {
                if (r.Qlen > 0 && Now - r.QlenAt < _p.TStall)
                    qlens[k] += r.Qlen;
            }

            w += qlens[k];
        }

        for (int k = 0; k < rel.Count; k++)
        {
            double g = baseRate + (w > 0 ? total / 2 * qlens[k] / w : total / 2 / rel.Count);
            PeerInfo remote = RemoteInfo(rel[k]);
            if (remote.GrantRate <= 0 || Math.Abs(g - remote.GrantRate) > 0.25 * remote.GrantRate)
            {
                remote.GrantRate = g;
                _stats.ControlTx += 6;
            }
        }
    }

    /// <summary>Δ5 (design-r2 B1): at the close of an object, quiet backbone feeders whose copies almost always arrive second.</summary>
    private void PruneBackbone()
    {
        var pushing = Bb.Where(q => !Info(q).QuietedByMe).OrderByDescending(q => Info(q).BbDup / (double)Math.Max(1, Info(q).BbFirst + Info(q).BbDup)).ToList();
        foreach (Peer q in pushing.ToList())
        {
            PeerInfo inf = Info(q);
            int n = inf.BbFirst + inf.BbDup;
            if (pushing.Count > _p.BbKeep && n >= 20 && inf.BbDup >= _p.PruneShare * n)
            {
                inf.QuietedByMe = true;
                RemoteInfo(q).QuietToRemote = true;
                _stats.ControlTx += 5;
                pushing.Remove(q);
            }
        }

        foreach (Peer q in Bb)
        {
            Info(q).BbFirst = 0;
            Info(q).BbDup = 0;
        }
    }

    public override void OnTimer(int kind, int arg, object? obj)
    {
        switch (kind)
        {
            case KBucket:
                _bucketArmed = false;
                Pump();
                break;
            case KTick:
                _tickArmed = false;
                if (!_p.Coded)
                {
                    NackScan();
                    StatusScan();
                }

                if (_p.Grants && Now - _lastGrant >= 100 * Sim.Ms)
                {
                    _lastGrant = Now;
                    UpdateGrants();
                }

                if (Now - _lastTau >= _p.TauH)
                {
                    _lastTau = Now;
                    Digests();
                }

                foreach (Obj o in _objs.Values)
                    Repair(o);
                foreach (int key in _objs.Where(kv => Now > kv.Value.Expires).Select(kv => kv.Key).ToList())
                    _objs.Remove(key);
                Pump();
                if (_objs.Count > 0)
                    ArmTick();
                break;
        }
    }
}
