using Netsim.Core;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Protocols;
using Netsim.Scenario;
using Netsim.Workloads;

namespace Netsim.Tests;

/// <summary>Every protocol must deliver every object to every node on a small, loss-free, unloaded network.</summary>
public class ProtocolTests
{
    private static WorldConfig SmallWorld(int nodes = 60) => new()
    {
        Nodes = nodes,
        Seed = 3,
        AccessLossScale = 0,
        BackboneLossSame = 0,
        BackboneLossCross = 0,
        NatShare = 0,
        UniformPeerTarget = 12,
    };

    public static IEnumerable<object[]> VoteProtocols() => new[]
    {
        new object[] { "gossipsub" },
        new object[] { "waggle-votes" },
        new object[] { "tartan" },
    };

    [Theory]
    [MemberData(nameof(VoteProtocols))]
    public void VotesReachEveryNode(string proto)
    {
        Func<World, int, NodeProfile, Protocol> factory = proto switch
        {
            "gossipsub" => (w, i, p) => new Gossipsub(new GossipsubParams(), w.Tracker, w.Stats[i]),
            "waggle-votes" => (w, i, p) => new WaggleVotes(new WaggleVotesParams(), w.Tracker, w.Stats[i]),
            "tartan" => (w, i, p) => new Tartan(TartanParams.Votes(), w.Tracker, w.Stats[i], new TartanStats()),
            _ => throw new ArgumentException(proto),
        };
        var vc = new VoteWorkloadConfig { SignaturesPerSlot = 100, Slots = 3, WarmupNs = 10 * Sim.Sec };
        WorldConfig wc = SmallWorld();
        Action<World>? setup = null;
        TransportConfig transport = TransportConfig.TcpShadow();
        if (proto == "tartan")
        {
            wc.NoRandomGraph = true;
            transport = TransportConfig.Quic();
            setup = w => TartanOverlay.Build(w, TartanParams.Votes(), 100 * 2430 / 16.0, transport, w.Sim.Rng.Fork());
        }

        VoteRunResult r = VoteExperiment.Run(wc, transport, vc, proto, factory, firstMeasuredSlot: 1, setup: setup);
        Assert.All(r.Classes, c => Assert.Equal(100.0, c.CompleteWorstPct));
    }

    public static IEnumerable<object[]> PayloadProtocols() => new[]
    {
        new object[] { "gossipsub-whole" },
        new object[] { "gossipsub-chunked" },
        new object[] { "waggle" },
        new object[] { "ecbroadcast" },
        new object[] { "seacast" },
        new object[] { "tartan" },
    };

    [Theory]
    [MemberData(nameof(PayloadProtocols))]
    public void PayloadReachesEveryNode(string proto)
    {
        var pc = new PayloadWorkloadConfig { Count = 2, WarmupNs = 5 * Sim.Sec, PayloadBytes = 256 * 1024 };
        Action<World>? setup = null;
        Func<World, int, NodeProfile, Protocol> factory;
        switch (proto)
        {
            case "gossipsub-whole":
                factory = (w, i, p) => new Gossipsub(new GossipsubParams { VerifyPerPieceNs = 0 }, w.Tracker, w.Stats[i]);
                break;
            case "gossipsub-chunked":
                pc.Pieces = 16;
                factory = (w, i, p) => new Gossipsub(new GossipsubParams { VerifyPerPieceNs = 0, PublishChunks = 16 }, w.Tracker, w.Stats[i]);
                break;
            case "waggle":
                factory = (w, i, p) => new Waggle(new WaggleParams { Chunks = 16 }, w.Tracker, w.Stats[i]);
                break;
            case "ecbroadcast":
                factory = (w, i, p) => new EcBroadcast(new EcBroadcastParams(), w.Tracker, w.Stats[i]);
                break;
            case "seacast":
                factory = (w, i, p) => new Seacast(new SeacastParams { K = 16 }, w.Tracker, w.Stats[i]);
                setup = w => MeshBuilder.Build(w, h => ((Seacast)h.Proto).Mesh, 8, 12, w.Sim.Rng.Fork());
                break;
            case "tartan":
                factory = (w, i, p) => new Tartan(TartanParams.Objects(), w.Tracker, w.Stats[i], new TartanStats());
                setup = w => TartanOverlay.Build(w, TartanParams.Objects(), 30_000, TransportConfig.Quic(), w.Sim.Rng.Fork());
                break;
            default:
                throw new ArgumentException(proto);
        }

        WorldConfig wc = SmallWorld();
        wc.NoRandomGraph = proto == "tartan";
        PayloadRunResult r = PayloadExperiment.Run(wc, TransportConfig.Quic(), pc, proto, factory, setup: setup, firstWarm: 0);
        Assert.Equal(0, r.IncompletePct);
        Assert.True(r.P99 < 3.0, $"p99 {r.P99}");
    }
}
