using Netsim.Core;

namespace Netsim.Net;

/// <summary>City-level latency model: a symmetric RTT matrix between cities plus a continent per city.</summary>
public sealed class Geo
{
    public Geo(string[] names, int[] continent, double[,] rttMs, double intraCityRttMs)
    {
        if (rttMs.GetLength(0) != names.Length || rttMs.GetLength(1) != names.Length || continent.Length != names.Length)
            throw new ArgumentException("Geo dimensions do not match");
        Names = names;
        Continent = continent;
        RttMs = rttMs;
        IntraCityRttMs = intraCityRttMs;
    }

    public string[] Names { get; }

    public int[] Continent { get; }

    public double[,] RttMs { get; }

    public double IntraCityRttMs { get; }

    public int Count => Names.Length;

    public double Rtt(int a, int b) => a == b && RttMs[a, a] == 0 ? IntraCityRttMs : RttMs[a, b];
}

/// <summary>
/// Packet transport between access links. A packet handed to <see cref="Transmit"/> is serialised on the sender's
/// uplink FIFO, crosses the path (access delays, city RTT/2, jitter, loss), waits in the receiver's downlink FIFO and is
/// then delivered to the transport half that owns it. Packets of one direction of a connection never reorder.
/// </summary>
public sealed class Network
{
    public const int KDeliverData = 10;
    public const int KDeliverAck = 11;

    public const int FlagAck = 1;
    public const int FlagUnreliable = 2;
    public const int FlagRetransmit = 4;
    public const int FlagProbe = 8;

    private readonly Rng _rng;

    public Network(Sim sim, Geo geo, double backboneLossSameContinent, double backboneLossCrossContinent)
    {
        Sim = sim;
        Geo = geo;
        BackboneLossSame = backboneLossSameContinent;
        BackboneLossCross = backboneLossCrossContinent;
        _rng = sim.Rng.Fork();
    }

    public Sim Sim { get; }

    public Geo Geo { get; }

    public double BackboneLossSame { get; }

    public double BackboneLossCross { get; }

    public List<NodeNet> Nodes { get; } = new();

    public NodeNet AddNode()
    {
        var n = new NodeNet(this, Nodes.Count);
        Nodes.Add(n);
        return n;
    }

    /// <summary>Optional per-pair multiplier on the city-to-city part of the latency (e.g. the SEACAST harness's 0.8–1.2).</summary>
    public Func<NodeNet, NodeNet, double>? PairScale { get; set; }

    public long BaseOneWayNs(NodeNet a, NodeNet b)
    {
        double scale = PairScale?.Invoke(a, b) ?? 1.0;
        return (long)(Geo.Rtt(a.City, b.City) * scale * Sim.Ms / 2) + a.AccessDelayNs + b.AccessDelayNs;
    }

    public double PathLoss(NodeNet a, NodeNet b)
    {
        double backbone = Geo.Continent[a.City] == Geo.Continent[b.City] ? BackboneLossSame : BackboneLossCross;
        return 1 - (1 - a.AccessLoss) * (1 - backbone) * (1 - b.AccessLoss);
    }

    /// <summary>
    /// Sends one packet. Data packets travel <c>h.Src → h.Dst</c>; ACKs (<see cref="FlagAck"/>) travel back.
    /// Returns false if the sender's uplink queue dropped it.
    /// </summary>
    public bool Transmit(Flow h, int wireBytes, int flags, int a, int d, long l, object obj)
    {
        bool ack = (flags & FlagAck) != 0;
        NodeNet src = ack ? h.Dst : h.Src;
        NodeNet dst = ack ? h.Src : h.Dst;
        long now = Sim.Now;

        long start = Math.Max(now, src.UpBusyUntil);
        long wait = start - now;
        if (wait > src.UpQueueLimitNs)
        {
            src.Stats.DropsUpQueue++;
            return false;
        }

        long depart = start + src.TxTimeUp(wireBytes);
        src.UpBusyUntil = depart;
        src.Stats.BytesUp += wireBytes;
        src.Stats.PacketsUp++;
        src.Stats.UpQueueDelaySum += wait;
        if (ack)
            src.Stats.AckBytesUp += wireBytes;
        if ((flags & FlagRetransmit) != 0)
            src.Stats.RetransmitBytesUp += wireBytes;

        if (_rng.Chance(h.Conn.LossProb))
        {
            src.Stats.LostOnPath++;
            return true;
        }

        long arrive = depart + h.Conn.BaseOneWayNs;
        if (src.JitterMeanNs > 0)
            arrive += (long)_rng.Exp(src.JitterMeanNs);
        if (dst.JitterMeanNs > 0)
            arrive += (long)_rng.Exp(dst.JitterMeanNs);

        if (ack)
        {
            arrive = Math.Max(arrive, h.LastAckArrival);
            h.LastAckArrival = arrive;
        }
        else
        {
            arrive = Math.Max(arrive, h.LastDataArrival);
            h.LastDataArrival = arrive;
        }

        Sim.At(arrive, dst, NodeNet.KArrive, a, wireBytes, flags, d, l, 0, obj);
        return true;
    }

    internal void OnArrive(NodeNet dst, ref Event e)
    {
        long now = Sim.Now;
        int wireBytes = e.B;
        long start = Math.Max(now, dst.DownBusyUntil);
        long wait = start - now;
        if (wait > dst.DownQueueLimitNs ||
            (dst.DownCodel != null && dst.DownCodel.ShouldDrop(now, wait, (long)(wait * dst.DownBps / 8e9))))
        {
            dst.Stats.DropsDownQueue++;
            return;
        }

        long deliver = start + dst.TxTimeDown(wireBytes);
        dst.DownBusyUntil = deliver;
        dst.Stats.BytesDown += wireBytes;
        dst.Stats.PacketsDown++;
        dst.Stats.DownQueueDelaySum += wait;
        bool ack = (e.C & FlagAck) != 0;
        if (ack)
        {
            dst.Stats.AckBytesDown += wireBytes;
            var h = (Flow)e.Obj!;
            Sim.At(deliver, h, KDeliverAck, e.A, wireBytes, e.C, e.D, e.L, 0, h);
        }
        else
        {
            var s = (SendStream)e.Obj!;
            Sim.At(deliver, s.Flow, KDeliverData, e.A, wireBytes, e.C, e.D, e.L, 0, s);
        }
    }
}
