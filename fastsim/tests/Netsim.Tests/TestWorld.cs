using Netsim.Core;
using Netsim.Net;
using Netsim.Proto;

namespace Netsim.Tests;

internal sealed class Blob : Message
{
    public Blob(int size, int seq) : base(size) => Seq = seq;

    public int Seq { get; }
}

internal sealed class Recorder : Protocol
{
    public readonly List<(long Time, int Seq)> Received = new();

    public override void OnMessage(Peer from, Message msg) => Received.Add((Now, ((Blob)msg).Seq));
}

/// <summary>A two-node world for transport tests.</summary>
internal sealed class Pair
{
    public Pair(TransportConfig cfg, double upMbps, double downMbps, double rttMs, double loss, ulong seed = 1)
    {
        Sim = new Sim(seed);
        var geo = new Geo(new[] { "x" }, new[] { 0 }, new double[1, 1], rttMs);
        Net = new Network(Sim, geo, 0, 0);
        NodeNet a = Net.AddNode();
        NodeNet b = Net.AddNode();
        foreach (NodeNet n in new[] { a, b })
        {
            n.UpBps = upMbps * 1e6;
            n.DownBps = downMbps * 1e6;
        }

        A = new NodeHost(0, Sim, a, new NodeProfile(), new Recorder(), Sim.Rng.Fork());
        B = new NodeHost(1, Sim, b, new NodeProfile(), new Recorder(), Sim.Rng.Fork());
        Conn = new Conn(0, Net, a, b, A, B, cfg) { LossProb = loss };
        PeerAtA = A.AddPeer(B, Conn, outbound: true);
        PeerAtB = B.AddPeer(A, Conn, outbound: false);
    }

    public Sim Sim { get; }

    public Network Net { get; }

    public NodeHost A { get; }

    public NodeHost B { get; }

    public Conn Conn { get; }

    public Peer PeerAtA { get; }

    public Peer PeerAtB { get; }

    public Recorder ReceiverB => (Recorder)B.Proto;
}
