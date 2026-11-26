using Netsim.Protocols;
using Netsim.Scenario;

namespace Netsim.Tests;

/// <summary>design-r3 Δ8: with partner matching a coded scope fits the W2 benchmark's 16-connection budget.</summary>
public class TartanOverlayTests
{
    [Fact]
    public void PartnerOverlayRespectsConnectionBudgetAndCoversStripes()
    {
        var o = new Options(new[] { "--net", "seacast-home", "--nodes", "500" });
        WorldConfig wc = Cli.PayloadWorld(o, out _);
        wc.NoRandomGraph = true;
        TartanParams tp = TartanParams.Objects().WithRound2();
        tp.ConnMax = 16;
        tp.Headroom = true;
        tp.Partners = true;
        World world = World.Build(wc, Net.TransportConfig.Quic(), (w, i, p) => new Tartan(tp, w.Tracker, w.Stats[i], new TartanStats()));
        TartanOverlay.Build(world, tp, 112_000, Net.TransportConfig.Quic(), world.Sim.Rng.Fork());
        var t = world.Hosts.Select(h => (Tartan)h.Proto).ToList();
        File.WriteAllText("C:/Temp/invent-better-networking/dbg/partners.txt",
            $"conns avg {world.Hosts.Average(h => h.Peers.Count):F1} max {world.Hosts.Max(h => h.Peers.Count)} p99 {world.Hosts.Select(h => h.Peers.Count).OrderBy(x => x).ElementAt(494)} | parents avg {t.Average(x => x.Parent.Count):F2} min {t.Min(x => x.Parent.Count)} | children avg {t.Average(x => x.Children.Count):F1} max {t.Max(x => x.Children.Count)}");
        Assert.All(t, x => Assert.Equal(tp.K - 1, x.Parent.Count));
        Assert.True(world.Hosts.Average(h => h.Peers.Count) <= 16.0);
    }
}
