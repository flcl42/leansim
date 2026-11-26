using Netsim.Core;
using Netsim.Metrics;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Protocols;

/// <summary>SEACAST v0.10.2 constants (informed-diffusion-spec protocol.md §8.3), with the measured implementation's choices.</summary>
public sealed class SeacastParams
{
    /// <summary>Data chunks K (the payload is RS-coded to N = 2K); 64 for 1 MiB.</summary>
    public int K = 64;

    public int R = 2;
    public int RFast = 6;
    public double FastUplinkBps = 500e6;
    public double StripeUplinkBps = 1e9;
    public long IWantWindowNs = 200 * Sim.Ms;
    public long RetrySlackNs = 5 * Sim.Ms;
    public long PromiseNs = 400 * Sim.Ms;
    public long ParkNs = 30 * Sim.Sec;
    public long GuardGraceNs = 200 * Sim.Ms;
    public long RttRefNs = 112 * Sim.Ms;
    public long TargetNs = 20 * Sim.Ms;
    public int ChunkRefBytes = 12_000;
    public long WindowTimeoutNs = 500 * Sim.Ms;
    public long HeartbeatNs = 700 * Sim.Ms;
    public int DLazy = 6;
    public double GossipFactor = 0.25;
    public int MaxOffers = 16;

    /// <summary>Chunk message overhead: slot, block root, group key, descriptor, index, 7-hash proof, RPC framing.</summary>
    public int ChunkOverheadBytes = 365;

    public int N => 2 * K;

    public int HaveBytes => 37 + Bits.WireBytes(N) + 6;

    public int IHaveBytes => HaveBytes + 48;

    public int IWantBytes = 47;

    /// <summary>Signature over the Merkle root, sent with a chunk only while the peer may lack it (0: in the bid).</summary>
    public int RootSignatureBytes;
}

public sealed class ScMsg : Message
{
    public const byte Chunk = 0;
    public const byte Have = 1;
    public const byte IHave = 2;
    public const byte IWant = 3;

    public ScMsg(int size, byte kind, Content obj, int index, Bits? bits) : base(size)
    {
        Kind = kind;
        Obj = obj;
        Index = index;
        Bits = bits;
    }

    public byte Kind { get; }

    public Content Obj { get; }

    public int Index { get; }

    public Bits? Bits { get; }

    /// <summary>True for a chunk sent in answer to an ask.</summary>
    public bool Solicited { get; init; }
}

/// <summary>
/// SEACAST (Informed Diffusion, tier 4) for one-source broadcast, re-implemented from the v0.10.2 rules over a static
/// gossipsub-style mesh (D = 8). Like the measured implementation, completion is the K-th distinct chunk, chunks are
/// claimed on arrival and the source announces at publish. Not modelled: repair after decode, the last-resort timer,
/// relabelling defences and the IHAVE limits.
/// </summary>
public sealed class Seacast : Protocol, IPublisher, IObjectAware
{
    private const int KHeartbeat = 1;
    private const int KRetry = 2;
    private const int KPromise = 3;
    private const int KSlotTimeout = 4;
    private const int KPace = 5;

    private readonly SeacastParams _p;
    private readonly Tracker _tracker;
    private readonly AppStats _stats;
    private readonly Dictionary<int, Obj> _objs = new();
    private readonly Queue<Peer> _slotLine = new();
    private readonly Queue<(Peer Peer, Obj Obj)> _paceQueue = new();
    private int _window;
    private int _inFlight;
    private bool _pacing;

    public Seacast(SeacastParams p, Tracker tracker, AppStats stats)
    {
        _p = p;
        _tracker = tracker;
        _stats = stats;
    }

    /// <summary>Mesh peers, set by the world builder (symmetric, static).</summary>
    public List<Peer> Mesh { get; } = new();

    private sealed class Writer
    {
        public readonly Queue<ScMsg> Urgent = new();
        public readonly List<ScMsg> Normal = new();
        public bool InLine;
        public bool Waiting;
    }

    private sealed class PeerObj
    {
        public required Bits Has;
        public required Bits Pushed;
        public required Bits SentTo;
        public bool AnyHave;
        public long FirstPush = -1;
        public int PushCount;
        public long ParkedUntil;
        public bool SignedSent;
        public readonly Dictionary<int, long> InFlight = new();
    }

    private sealed class Obj
    {
        public required Content Content;
        public required Bits Received;
        public required Bits Mine;
        public required int ChunkBytes;
        public bool StopPull;
        public bool Complete;
        public bool Source;
        public readonly Dictionary<Peer, PeerObj> Peers = new();
        public readonly int[] Holders;
        public readonly List<Peer>?[] Offers;
        public readonly Dictionary<Peer, long>?[] Tried;
        public readonly long[] AskedAt;

        public Obj(int n)
        {
            Holders = new int[n];
            Offers = new List<Peer>?[n];
            Tried = new Dictionary<Peer, long>?[n];
            AskedAt = new long[n];
            Array.Fill(AskedAt, -1L);
        }
    }

    private Writer W(Peer p) => (Writer)p.State!;

    /// <summary>Debug summary of this node's state.</summary>
    public string Diag()
    {
        var parts = _objs.Values.Select(o => $"recv={o.Received.Count} mine={o.Mine.Count} src={o.Source} complete={o.Complete}");
        int urgent = Host.Peers.Sum(p => W(p).Urgent.Count);
        int normal = Host.Peers.Sum(p => W(p).Normal.Count);
        return $"node {Host.Id} mesh={Mesh.Count} peers={Host.Peers.Count} window={_inFlight}/{_window} line={_slotLine.Count} urgentQ={urgent} normalQ={normal} {string.Join(";", parts)}";
    }

    public override void OnPeerAdded(Peer p) => p.State = new Writer();

    public override void OnStart()
    {
        _window = (int)Math.Ceiling(Host.Net.UpBps / 8 * (_p.RttRefNs + _p.TargetNs) / 1e9 / _p.ChunkRefBytes);
        SetTimer((long)(Rng.NextDouble() * _p.HeartbeatNs), KHeartbeat);
    }

    private int ChunkMsgBytes(Obj o) => o.ChunkBytes + _p.ChunkOverheadBytes;

    private Obj GetOrCreate(Content c)
    {
        if (_objs.TryGetValue(c.Id, out Obj? o))
            return o;
        o = new Obj(_p.N)
        {
            Content = c,
            Received = new Bits(_p.N),
            Mine = new Bits(_p.N),
            ChunkBytes = (c.Bytes + _p.K - 1) / _p.K,
        };
        foreach (Peer q in Host.Peers)
            o.Peers[q] = new PeerObj { Has = new Bits(_p.N), Pushed = new Bits(_p.N), SentTo = new Bits(_p.N) };
        _objs[c.Id] = o;
        return o;
    }

    public void OnObjectKnown(Content c) => GetOrCreate(c);

    // ------------------------------------------------------------------ source (R1)

    public void Publish(Content c)
    {
        Obj o = GetOrCreate(c);
        o.Source = true;
        o.Complete = true;
        o.StopPull = true;
        o.Mine.SetAll();
        o.Received.SetAll();
        _tracker.Deliver(Host.Id, c, Now);

        List<Peer> cands = Host.Net.UpBps >= _p.StripeUplinkBps ? Host.Peers : Mesh;
        var plan = new List<Peer>[_p.N];
        for (int i = 0; i < _p.N; i++)
        {
            plan[i] = ChoosePush(o, i, cands, _p.R, source: true);
            foreach (Peer q in plan[i])
                o.Peers[q].Pushed.Set(i);
        }

        for (int copy = 0; copy < _p.R; copy++)
        {
            for (int i = 0; i < _p.N; i++)
            {
                if (copy >= plan[i].Count)
                    continue;
                Peer q = plan[i][copy];
                PeerObj po = o.Peers[q];
                if (po.FirstPush < 0)
                {
                    po.FirstPush = Now;
                    Enqueue(q, new ScMsg(_p.HaveBytes, ScMsg.Have, c, -1, o.Mine.Clone()), urgent: true);
                }

                po.PushCount++;
                Enqueue(q, new ScMsg(ChunkMsgBytes(o), ScMsg.Chunk, c, i, null), urgent: false);
            }
        }

        // The measured implementation announces every chunk to the mesh at publish (behind the pushes).
        foreach (Peer q in Mesh)
        {
            PeerObj po = o.Peers[q];
            var offer = new Bits(_p.N);
            for (int i = 0; i < _p.N; i++)
            {
                if (!po.Pushed[i])
                    offer.Set(i);
            }

            if (offer.Count > 0)
                Enqueue(q, new ScMsg(_p.IHaveBytes, ScMsg.IHave, c, -1, offer), urgent: false);
        }
    }

    // ------------------------------------------------------------------ receive

    public override void OnMessage(Peer from, Message msg)
    {
        var m = (ScMsg)msg;
        Obj o = GetOrCreate(m.Obj);
        switch (m.Kind)
        {
            case ScMsg.Chunk:
                OnChunk(o, from, m);
                break;
            case ScMsg.Have:
                _stats.ControlRx += m.Size;
                OnHave(o, from, m.Bits!);
                break;
            case ScMsg.IHave:
                _stats.ControlRx += m.Size;
                OnIHave(o, from, m.Bits!);
                break;
            case ScMsg.IWant:
                _stats.ControlRx += m.Size;
                if (o.Received[m.Index] || o.Source)
                    Enqueue(from, new ScMsg(ChunkMsgBytes(o), ScMsg.Chunk, o.Content, m.Index, null) { Solicited = true }, urgent: false);
                break;
        }
    }

    private void OnChunk(Obj o, Peer from, ScMsg m)
    {
        int i = m.Index;
        PeerObj fp = o.Peers[from];
        if (fp.Has.Set(i))
            o.Holders[i]++;
        if (o.Received[i])
        {
            _stats.DuplicateRx += m.Size;
            Enqueue(from, new ScMsg(_p.HaveBytes, ScMsg.Have, o.Content, -1, o.Mine.Clone()), urgent: true);
            return;
        }

        _stats.UsefulRx += m.Size;
        o.Received.Set(i);
        bool claim = o.Mine.Set(i);
        var have = new ScMsg(_p.HaveBytes, ScMsg.Have, o.Content, -1, o.Mine.Clone());
        if (claim)
        {
            foreach (Peer q in Mesh)
                Enqueue(q, have, urgent: true);
            if (!Mesh.Contains(from))
                Enqueue(from, have, urgent: true);
        }
        else
        {
            Enqueue(from, have, urgent: true);
        }

        Forward(o, i, from);

        if (!o.Complete && o.Received.Count >= _p.K)
        {
            o.Complete = true;
            o.StopPull = true;
            o.Mine.SetAll();
            _tracker.Deliver(Host.Id, o.Content, Now);
            var all = new ScMsg(_p.HaveBytes, ScMsg.Have, o.Content, -1, o.Mine.Clone());
            foreach (Peer q in Mesh)
                Enqueue(q, all, urgent: true);
        }
    }

    private void OnHave(Obj o, Peer from, Bits bits)
    {
        PeerObj po = o.Peers[from];
        po.AnyHave = true;
        foreach (int i in bits.Minus(po.Has))
        {
            po.Has.Set(i);
            o.Holders[i]++;
            if (po.InFlight.Remove(i))
                ReleaseSlot();
        }
    }

    private void OnIHave(Obj o, Peer from, Bits bits)
    {
        foreach (int i in bits.Ones())
        {
            if (o.Mine[i])
                continue;
            List<Peer> offers = o.Offers[i] ??= new List<Peer>(4);
            if (!offers.Contains(from) && offers.Count < _p.MaxOffers)
                offers.Add(from);
            if (o.StopPull)
                continue;
            if (o.Peers[from].ParkedUntil > Now)
                continue;
            MayAsk(o, i, from);
        }
    }

    private bool AskedRecently(Obj o, int i) => o.AskedAt[i] >= 0 && Now - o.AskedAt[i] < _p.IWantWindowNs;

    private bool MayAsk(Obj o, int i, Peer p)
    {
        if (AskedRecently(o, i))
            return false;
        o.AskedAt[i] = Now;
        (o.Tried[i] ??= new Dictionary<Peer, long>())[p] = Now;
        Enqueue(p, new ScMsg(_p.IWantBytes, ScMsg.IWant, o.Content, i, null), urgent: false);
        SetTimer(_p.IWantWindowNs + _p.RetrySlackNs, KRetry, i, o);
        SetTimer(_p.PromiseNs, KPromise, i, (o, p));
        return true;
    }

    private void RetryOffer(Obj o, int i)
    {
        if (o.Received[i] || o.StopPull || AskedRecently(o, i))
            return;
        List<Peer>? offers = o.Offers[i];
        if (offers == null)
            return;
        Dictionary<Peer, long>? tried = o.Tried[i];
        Peer? best = null;
        long bestAt = long.MaxValue;
        foreach (Peer q in offers)
        {
            if (o.Peers[q].ParkedUntil > Now)
                continue;
            long at = tried != null && tried.TryGetValue(q, out long t) ? t : long.MinValue;
            if (at < bestAt)
            {
                best = q;
                bestAt = at;
            }
        }

        if (best != null)
            MayAsk(o, i, best);
    }

    // ------------------------------------------------------------------ forwarding (R3)

    private void Forward(Obj o, int i, Peer from)
    {
        int holding = 0;
        var cands = new List<Peer>();
        foreach (Peer q in Mesh)
        {
            if (o.Peers[q].Has[i])
                holding++;
            else if (q != from)
                cands.Add(q);
        }

        int rNode = Host.Net.UpBps >= _p.FastUplinkBps ? _p.RFast : _p.R;
        int budget = Math.Max(0, rNode - holding);
        List<Peer> targets = budget >= cands.Count ? cands : ChoosePush(o, i, cands, budget, source: false);
        foreach (Peer q in targets)
        {
            PeerObj po = o.Peers[q];
            po.Pushed.Set(i);
            if (po.FirstPush < 0)
                po.FirstPush = Now;
            po.PushCount++;
            Enqueue(q, new ScMsg(ChunkMsgBytes(o), ScMsg.Chunk, o.Content, i, null), urgent: false);
        }

        foreach (Peer q in cands)
        {
            if (targets.Contains(q))
                continue;
            PeerObj po = o.Peers[q];
            if (po.Pushed[i] || po.Has[i])
                continue;
            var offer = new Bits(_p.N);
            offer.Set(i);
            Enqueue(q, new ScMsg(_p.IHaveBytes, ScMsg.IHave, o.Content, -1, offer), urgent: false);
        }
    }

    private List<Peer> ChoosePush(Obj o, int i, List<Peer> cands, int budget, bool source)
    {
        var ranked = new List<(Peer Q, bool Unproven, int Known, ulong Tie)>();
        int rNode = Host.Net.UpBps >= _p.FastUplinkBps ? _p.RFast : _p.R;
        foreach (Peer q in cands)
        {
            PeerObj po = o.Peers[q];
            if (po.Has[i])
                continue;
            bool unproven = !source && po.PushCount >= rNode && po.FirstPush >= 0 && Now - po.FirstPush > _p.GuardGraceNs && !po.AnyHave;
            int known = po.Has.CountUnion(po.Pushed);
            ulong tie = (ulong)(o.Content.Id * 1_000_003L + i * 7919L + q.RemoteId * 104_729L) * 0x9E3779B97F4A7C15UL;
            ranked.Add((q, unproven, known, tie));
        }

        ranked.Sort((a, b) => a.Unproven != b.Unproven ? a.Unproven.CompareTo(b.Unproven) : a.Known != b.Known ? a.Known.CompareTo(b.Known) : a.Tie.CompareTo(b.Tie));
        if (source)
            return ranked.Take(budget).Select(x => x.Q).ToList();

        var ok = ranked.Where(x => !x.Unproven).ToList();
        int median = ok.Count > 0 ? ok[(ok.Count - 1) / 2].Known : 0;
        var pool = ok.Where(x => x.Known <= median).Select(x => x.Q).ToList();
        Rng.Shuffle(pool);
        var result = pool.Take(budget).ToList();
        foreach (var x in ranked)
        {
            if (result.Count >= budget)
                break;
            if (!result.Contains(x.Q))
                result.Add(x.Q);
        }

        return result;
    }

    // ------------------------------------------------------------------ writer, window (R9)

    private void Enqueue(Peer p, ScMsg m, bool urgent)
    {
        Writer w = W(p);
        if (urgent)
            w.Urgent.Enqueue(m);
        else
            w.Normal.Add(m);
        Pump(p);
    }

    private void Pump(Peer p)
    {
        Writer w = W(p);
        Flow f = p.Out;
        while (true)
        {
            if (f.Conn.Closed)
                return;
            if (w.Urgent.Count > 0)
            {
                if (f.UnsentBytes >= _p.ChunkRefBytes)
                {
                    WaitWritable(p);
                    return;
                }

                Write(p, w.Urgent.Dequeue());
                continue;
            }

            if (w.Normal.Count == 0)
                return;

            // Control entries at the head go at once; otherwise take the rarest chunk before the first control entry.
            int pick = -1;
            int best = int.MaxValue;
            for (int k = 0; k < w.Normal.Count; k++)
            {
                ScMsg e = w.Normal[k];
                if (e.Kind != ScMsg.Chunk)
                {
                    if (pick < 0)
                        pick = k;
                    break;
                }

                Obj eo = _objs[e.Obj.Id];
                int holders = eo.Holders[e.Index];
                if (holders < best)
                {
                    best = holders;
                    pick = k;
                }
            }

            ScMsg m = w.Normal[pick];
            if (m.Kind != ScMsg.Chunk)
            {
                if (f.UnsentBytes >= _p.ChunkRefBytes)
                {
                    WaitWritable(p);
                    return;
                }

                w.Normal.RemoveAt(pick);
                if (m.Kind == ScMsg.IHave)
                {
                    Obj io = _objs[m.Obj.Id];
                    PeerObj ip = io.Peers[p];
                    var bits = new Bits(_p.N);
                    foreach (int i in m.Bits!.Ones())
                    {
                        if (!ip.Pushed[i] && !ip.Has[i])
                            bits.Set(i);
                    }

                    if (bits.Count == 0)
                        continue;
                    m = new ScMsg(_p.IHaveBytes, ScMsg.IHave, m.Obj, -1, bits);
                }

                Write(p, m);
                continue;
            }

            Obj o = _objs[m.Obj.Id];
            PeerObj po = o.Peers[p];
            if (po.Has[m.Index])
            {
                w.Normal.RemoveAt(pick);
                continue;
            }

            if (!m.Solicited && po.Has.Count + 2 * po.SentTo.CountMinus(po.Has) >= _p.K)
            {
                w.Normal.RemoveAt(pick);
                po.Pushed.Clear(m.Index);
                if (!o.Source || true)
                {
                    var offer = new Bits(_p.N);
                    offer.Set(m.Index);
                    w.Normal.Add(new ScMsg(_p.IHaveBytes, ScMsg.IHave, o.Content, -1, offer));
                }

                continue;
            }

            if (f.UnsentBytes >= _p.ChunkRefBytes)
            {
                WaitWritable(p);
                return;
            }

            if (_inFlight >= _window)
            {
                if (!w.InLine)
                {
                    w.InLine = true;
                    _slotLine.Enqueue(p);
                }

                return;
            }

            w.Normal.RemoveAt(pick);
            _inFlight++;
            po.InFlight[m.Index] = Now;
            po.SentTo.Set(m.Index);
            SetTimer(_p.WindowTimeoutNs, KSlotTimeout, m.Index, (po, m.Index, Now));
            Write(p, m);
        }
    }

    private void Write(Peer p, ScMsg m)
    {
        if (m.Kind == ScMsg.Chunk && _p.RootSignatureBytes > 0)
        {
            PeerObj po = _objs[m.Obj.Id].Peers[p];
            if (!po.SignedSent && po.Has.Count == 0)
            {
                po.SignedSent = true;
                m = new ScMsg(m.Size + _p.RootSignatureBytes, m.Kind, m.Obj, m.Index, m.Bits) { Solicited = m.Solicited };
            }
        }

        p.Send(m);
        if (m.Kind == ScMsg.Chunk)
            _stats.DataTx += m.Size;
        else
            _stats.ControlTx += m.Size;
    }

    private void WaitWritable(Peer p)
    {
        Writer w = W(p);
        if (w.Waiting)
            return;
        w.Waiting = true;
        p.Out.NotifyWhenWritable(_p.ChunkRefBytes);
    }

    public override void OnWritable(Peer p)
    {
        W(p).Waiting = false;
        Pump(p);
    }

    private void ReleaseSlot()
    {
        _inFlight = Math.Max(0, _inFlight - 1);
        while (_slotLine.Count > 0 && _inFlight < _window)
        {
            Peer next = _slotLine.Dequeue();
            W(next).InLine = false;
            Pump(next);
        }
    }

    // ------------------------------------------------------------------ timers, gossip (R5, R8)

    public override void OnTimer(int kind, int arg, object? obj)
    {
        switch (kind)
        {
            case KHeartbeat:
                Heartbeat();
                SetTimer(_p.HeartbeatNs, KHeartbeat);
                break;
            case KRetry:
                RetryOffer((Obj)obj!, arg);
                break;
            case KPromise:
            {
                (Obj o, Peer p) = ((Obj, Peer))obj!;
                if (!o.Received[arg] && !o.StopPull)
                    o.Peers[p].ParkedUntil = Now + _p.ParkNs;
                break;
            }

            case KSlotTimeout:
            {
                (PeerObj po, int i, long at) = ((PeerObj, int, long))obj!;
                if (po.InFlight.TryGetValue(i, out long sentAt) && sentAt == at)
                {
                    po.InFlight.Remove(i);
                    ReleaseSlot();
                }

                break;
            }

            case KPace:
                _pacing = false;
                PaceNext();
                break;
        }
    }

    private void Heartbeat()
    {
        _paceQueue.Clear();
        var eligible = Host.Peers.Where(q => !Mesh.Contains(q)).ToList();
        int n = Math.Min(eligible.Count, Math.Max(_p.DLazy, (int)(_p.GossipFactor * eligible.Count)));
        Rng.Shuffle(eligible);
        foreach (Obj o in _objs.Values)
        {
            if (o.Received.Count == 0 || Now - o.Content.PublishTime > 3 * _p.HeartbeatNs + 2 * Sim.Sec)
                continue;
            for (int k = 0; k < n; k++)
                _paceQueue.Enqueue((eligible[k], o));
        }

        PaceNext();
    }

    private void PaceNext()
    {
        if (_pacing || _paceQueue.Count == 0)
            return;
        (Peer q, Obj o) = _paceQueue.Dequeue();
        PeerObj po = o.Peers[q];
        var bits = new Bits(_p.N);
        foreach (int i in o.Received.Ones())
        {
            if (!po.Pushed[i] && !po.Has[i])
                bits.Set(i);
        }

        if (bits.Count > 0)
            Enqueue(q, new ScMsg(_p.IHaveBytes, ScMsg.IHave, o.Content, -1, bits), urgent: false);
        _pacing = true;
        SetTimer(_p.HeartbeatNs / 16, KPace);
    }
}
