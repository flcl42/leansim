using Netsim.Core;
using Netsim.Metrics;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Protocols;

/// <summary>Constants of EIP-8334 over Waggle (sukunrt/EIPs eip-8334-waggle).</summary>
public sealed class WaggleVotesParams
{
    public long TickNs = 20 * Sim.Ms;
    public int PushFactor = 8;
    public int AdvertiseFactor = 2;
    public long AdvertiseIntervalNs = 100 * Sim.Ms;
    public long VerifyPerPieceNs = 400 * Sim.Us;

    /// <summary>objectID, framing and one AttestationData shared by a bundle.</summary>
    public int BundleBaseBytes = 60 + 128;

    /// <summary>Validator index carried next to each signature.</summary>
    public int PerAttestationExtra = 8;

    public int MetaBaseBytes = 60;
    public int PerIndexBytes = 8;
}

public sealed class WvBundle : Message
{
    public WvBundle(int size, List<Content> contents) : base(size) => Contents = contents;

    public List<Content> Contents { get; }
}

public sealed class WvMeta : Message
{
    public WvMeta(int size, List<Content>? available, List<int>? requests) : base(size)
    {
        Available = available;
        Requests = requests;
    }

    public List<Content>? Available { get; }

    public List<int>? Requests { get; }
}

/// <summary>
/// Attestation (vote) dissemination as in EIP-8334's Waggle draft: every 20 ms a node pushes the attestations it newly
/// validated to 8 random peers not known to hold them, bundled per peer; every 100 ms it advertises the validator
/// indices it holds and has not yet advertised to 2 random peers; a node receiving an advertisement requests what it
/// lacks and the advertiser answers with a bundle. A content (one publisher's signatures) is the unit here.
/// </summary>
public sealed class WaggleVotes : Protocol, IPublisher
{
    private const int KTick = 1;
    private const int KAdvertise = 2;
    private const int KValidate = 3;

    private readonly WaggleVotesParams _p;
    private readonly Tracker _tracker;
    private readonly AppStats _stats;
    private readonly DenseBitSet _have = new();
    private readonly DenseBitSet _validating = new();
    private readonly Dictionary<int, Content> _byId = new();
    private readonly List<Content> _fresh = new();
    private readonly List<Content> _held = new();
    private bool _tickArmed;

    public WaggleVotes(WaggleVotesParams p, Tracker tracker, AppStats stats)
    {
        _p = p;
        _tracker = tracker;
        _stats = stats;
    }

    private sealed class PeerState
    {
        public readonly DenseBitSet Known = new();
        public readonly DenseBitSet Advertised = new();
    }

    private PeerState St(Peer p) => (PeerState)p.State!;

    public override void OnPeerAdded(Peer p) => p.State = new PeerState();

    public override void OnStart()
    {
        SetTimer((long)(Rng.NextDouble() * _p.AdvertiseIntervalNs), KAdvertise);
    }

    public void Publish(Content c)
    {
        if (!_have.Add(c.Id))
            return;
        _byId[c.Id] = c;
        _held.Add(c);
        _tracker.Deliver(Host.Id, c, Now);
        _fresh.Add(c);
        ArmTick();
    }

    private void ArmTick()
    {
        if (_tickArmed)
            return;
        _tickArmed = true;
        long next = (Now / _p.TickNs + 1) * _p.TickNs;
        SetTimer(next - Now, KTick);
    }

    private int BundleBytes(List<Content> cs) => _p.BundleBaseBytes + cs.Sum(c => c.Bytes + c.Pieces * _p.PerAttestationExtra);

    public override void OnMessage(Peer from, Message msg)
    {
        PeerState st = St(from);
        switch (msg)
        {
            case WvBundle b:
            {
                bool anyNew = false;
                foreach (Content c in b.Contents)
                {
                    st.Known.Add(c.Id);
                    if (_have.Contains(c.Id) || _validating.Contains(c.Id))
                        continue;
                    anyNew = true;
                    _validating.Add(c.Id);
                    _tracker.Deliver(Host.Id, c, Now);
                    Host.Cpu(_p.VerifyPerPieceNs * c.Pieces, KValidate, c);
                }

                if (anyNew)
                    _stats.UsefulRx += msg.Size;
                else
                    _stats.DuplicateRx += msg.Size;
                break;
            }

            case WvMeta m:
            {
                _stats.ControlRx += msg.Size;
                List<int>? want = null;
                if (m.Available != null)
                {
                    foreach (Content c in m.Available)
                    {
                        st.Known.Add(c.Id);
                        _byId.TryAdd(c.Id, c);
                        if (!_have.Contains(c.Id) && !_validating.Contains(c.Id))
                            (want ??= new List<int>()).Add(c.Id);
                    }
                }

                if (want != null)
                {
                    int pieces = want.Sum(id => _byId[id].Pieces);
                    var req = new WvMeta(_p.MetaBaseBytes + _p.PerIndexBytes * pieces, null, want);
                    from.Send(req);
                    _stats.ControlTx += req.Size;
                }

                if (m.Requests != null)
                {
                    var answer = new List<Content>();
                    foreach (int id in m.Requests)
                    {
                        if (_have.Contains(id))
                        {
                            answer.Add(_byId[id]);
                            st.Known.Add(id);
                        }
                    }

                    if (answer.Count > 0)
                    {
                        var b = new WvBundle(BundleBytes(answer), answer);
                        from.Send(b);
                        _stats.DataTx += b.Size;
                    }
                }

                break;
            }
        }
    }

    public override void OnCpuDone(int kind, object? obj)
    {
        var c = (Content)obj!;
        _validating.Remove(c.Id);
        if (!_have.Add(c.Id))
            return;
        _byId[c.Id] = c;
        _held.Add(c);
        _fresh.Add(c);
        ArmTick();
    }

    public override void OnTimer(int kind, int arg, object? obj)
    {
        switch (kind)
        {
            case KTick:
                _tickArmed = false;
                PushFresh();
                break;
            case KAdvertise:
                Advertise();
                SetTimer(_p.AdvertiseIntervalNs, KAdvertise);
                break;
        }
    }

    private void PushFresh()
    {
        if (_fresh.Count == 0)
            return;
        var perPeer = new Dictionary<Peer, List<Content>>();
        var cands = new List<Peer>();
        foreach (Content c in _fresh)
        {
            cands.Clear();
            foreach (Peer q in Host.Peers)
            {
                if (!St(q).Known.Contains(c.Id))
                    cands.Add(q);
            }

            for (int k = 0; k < _p.PushFactor && cands.Count > 0; k++)
            {
                int j = Rng.Next(cands.Count);
                Peer q = cands[j];
                cands[j] = cands[^1];
                cands.RemoveAt(cands.Count - 1);
                St(q).Known.Add(c.Id);
                if (!perPeer.TryGetValue(q, out List<Content>? list))
                    perPeer[q] = list = new List<Content>();
                list.Add(c);
            }
        }

        _fresh.Clear();
        foreach ((Peer q, List<Content> list) in perPeer)
        {
            var b = new WvBundle(BundleBytes(list), list);
            q.Send(b);
            _stats.DataTx += b.Size;
        }
    }

    private void Advertise()
    {
        if (_held.Count == 0 || Host.Peers.Count == 0)
            return;
        for (int k = 0; k < _p.AdvertiseFactor; k++)
        {
            Peer q = Host.Peers[Rng.Next(Host.Peers.Count)];
            PeerState st = St(q);
            List<Content>? avail = null;
            int pieces = 0;
            foreach (Content c in _held)
            {
                if (Now - c.PublishTime > 12 * Sim.Sec)
                    continue;
                if (!st.Advertised.Add(c.Id))
                    continue;
                (avail ??= new List<Content>()).Add(c);
                pieces += c.Pieces;
            }

            if (avail == null)
                continue;
            var m = new WvMeta(_p.MetaBaseBytes + _p.PerIndexBytes * pieces, avail, null);
            q.Send(m);
            _stats.ControlTx += m.Size;
        }

        _held.RemoveAll(c => Now - c.PublishTime > 12 * Sim.Sec);
    }
}
