using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Netsim.Core;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Scenario;

public sealed class PayloadClassResult
{
    public string Class { get; set; } = "";
    public int Nodes { get; set; }
    public double P50 { get; set; }
    public double P90 { get; set; }
    public double P99 { get; set; }
    public double Max { get; set; }
    public double IncompletePct { get; set; }
    public double RxMiB { get; set; }
    public double TxMiB { get; set; }
    public double RxCopies { get; set; }
}

public sealed class PayloadRunResult
{
    public string Protocol { get; set; } = "";
    public string Label { get; set; } = "";
    public string Network { get; set; } = "";
    public int Nodes { get; set; }
    public int PayloadBytes { get; set; }
    public int CompressedBytes { get; set; }
    public int Payloads { get; set; }
    public ulong Seed { get; set; }
    public string Transport { get; set; } = "";
    public double WallSeconds { get; set; }
    public long Events { get; set; }

    /// <summary>Median over warm payloads of the p99 completion time across receivers (s).</summary>
    public double P99 { get; set; }

    public double P50 { get; set; }
    public double P90 { get; set; }
    public double Max { get; set; }

    /// <summary>Median over warm payloads of the mean wire bytes received per node until the last node completed (MiB).</summary>
    public double RxMiB { get; set; }

    public double RxCopies { get; set; }
    public double BuilderTxMiB { get; set; }
    public double IncompletePct { get; set; }
    public double LowerBoundSec { get; set; }
    public List<PayloadClassResult> Classes { get; set; } = new();
    public List<double> PerPayloadP99 { get; set; } = new();
    public Dictionary<string, string> Params { get; set; } = new();
}

/// <summary>Runs a sequence of large single-source payloads over a world and summarises completion time and bytes.</summary>
public static class PayloadExperiment
{
    private const long GridNs = 20 * Sim.Ms;

    public static PayloadRunResult Run(WorldConfig wc, TransportConfig transport, PayloadWorkloadConfig pc, string protocol,
        Func<World, int, NodeProfile, Protocol> factory, string label = "", Dictionary<string, string>? parameters = null,
        int firstWarm = 1, Action<World>? setup = null)
    {
        var sw = Stopwatch.StartNew();
        World world = World.Build(wc, transport, factory);
        setup?.Invoke(world);
        var driver = new Driver(world);
        List<Content> payloads = PayloadWorkload.Schedule(world, driver, pc, world.Sim.Rng.Fork(), firstSetId: 0);

        int n = world.Hosts.Count;
        int gridPoints = (int)(pc.IntervalNs / GridNs);
        var rxGrid = new long[pc.Count][][];
        var txGrid = new long[pc.Count][][];
        for (int k = 0; k < pc.Count; k++)
        {
            rxGrid[k] = new long[gridPoints + 1][];
            txGrid[k] = new long[gridPoints + 1][];
            for (int g = 0; g <= gridPoints; g++)
            {
                int kk = k;
                int gg = g;
                driver.At(payloads[k].PublishTime + g * GridNs - (g == 0 ? 1 : 0), () =>
                {
                    var rx = new long[n];
                    var tx = new long[n];
                    for (int i = 0; i < n; i++)
                    {
                        rx[i] = world.Hosts[i].Net.Stats.BytesDown;
                        tx[i] = world.Hosts[i].Net.Stats.BytesUp;
                    }

                    rxGrid[kk][gg] = rx;
                    txGrid[kk][gg] = tx;
                });
            }
        }

        world.Start();
        world.Sim.Run(pc.WarmupNs + pc.Count * pc.IntervalNs + 1);
        sw.Stop();

        var result = new PayloadRunResult
        {
            Protocol = protocol,
            Label = label,
            Network = wc.GeoModel,
            Nodes = n,
            PayloadBytes = pc.PayloadBytes,
            CompressedBytes = pc.CompressedBytes,
            Payloads = pc.Count,
            Seed = wc.Seed,
            Transport = transport.Kind.ToString(),
            WallSeconds = sw.Elapsed.TotalSeconds,
            Events = world.Sim.EventsProcessed,
            Params = parameters ?? new Dictionary<string, string>(),
        };

        var p50s = new List<double>();
        var p90s = new List<double>();
        var p99s = new List<double>();
        var maxes = new List<double>();
        var rxs = new List<double>();
        var builderTx = new List<double>();
        var incomplete = new List<double>();
        var perClass = new Dictionary<string, List<(double P50, double P90, double P99, double Max, double Inc, double Rx, double Tx)>>();

        for (int k = firstWarm; k < pc.Count; k++)
        {
            Content c = payloads[k];
            ContentSet set = world.Tracker.Sets[c.Set];
            var times = new List<double>();
            long last = c.PublishTime;
            int missing = 0;
            for (int i = 0; i < n; i++)
            {
                if (i == c.Origin)
                    continue;
                long at = set.CompletedAt[i];
                if (at < 0)
                {
                    missing++;
                    times.Add(double.PositiveInfinity);
                    continue;
                }

                times.Add(Sim.ToSec(at - c.PublishTime));
                last = Math.Max(last, at);
            }

            times.Sort();
            p50s.Add(Pct(times, 0.50));
            p90s.Add(Pct(times, 0.90));
            p99s.Add(Pct(times, 0.99));
            maxes.Add(times[^1]);
            incomplete.Add(100.0 * missing / (n - 1));

            int g = Math.Min(gridPoints, (int)Math.Ceiling((last - c.PublishTime) / (double)GridNs));
            long[] rx0 = rxGrid[k][0];
            long[] rx1 = rxGrid[k][g];
            long[] tx0 = txGrid[k][0];
            long[] tx1 = txGrid[k][g];
            double rxSum = 0;
            for (int i = 0; i < n; i++)
            {
                if (i != c.Origin)
                    rxSum += rx1[i] - rx0[i];
            }

            rxs.Add(rxSum / (n - 1) / (1 << 20));
            builderTx.Add((tx1[c.Origin] - tx0[c.Origin]) / (double)(1 << 20));

            foreach (string cls in world.Hosts.Select(h => h.Profile.Class).Distinct())
            {
                var members = Enumerable.Range(0, n).Where(i => i != c.Origin && world.Hosts[i].Profile.Class == cls).ToList();
                if (members.Count == 0)
                    continue;
                var ct = members.Select(i => set.CompletedAt[i] >= 0 ? Sim.ToSec(set.CompletedAt[i] - c.PublishTime) : double.PositiveInfinity).OrderBy(x => x).ToList();
                double inc = 100.0 * ct.Count(double.IsPositiveInfinity) / ct.Count;
                double crx = members.Sum(i => (double)(rx1[i] - rx0[i])) / members.Count / (1 << 20);
                double ctx = members.Sum(i => (double)(tx1[i] - tx0[i])) / members.Count / (1 << 20);
                if (!perClass.TryGetValue(cls, out var list))
                    perClass[cls] = list = new();
                list.Add((Pct(ct, 0.5), Pct(ct, 0.9), Pct(ct, 0.99), ct[^1], inc, crx, ctx));
            }
        }

        result.P50 = Median(p50s);
        result.P90 = Median(p90s);
        result.P99 = Median(p99s);
        result.Max = Median(maxes);
        result.RxMiB = Median(rxs);
        result.RxCopies = result.RxMiB * (1 << 20) / pc.CompressedBytes;
        result.BuilderTxMiB = Median(builderTx);
        result.IncompletePct = incomplete.Average();
        result.PerPayloadP99 = p99s;
        foreach ((string cls, var list) in perClass.OrderBy(kv => kv.Key))
        {
            result.Classes.Add(new PayloadClassResult
            {
                Class = cls,
                Nodes = world.Hosts.Count(h => h.Profile.Class == cls),
                P50 = Median(list.Select(x => x.P50).ToList()),
                P90 = Median(list.Select(x => x.P90).ToList()),
                P99 = Median(list.Select(x => x.P99).ToList()),
                Max = Median(list.Select(x => x.Max).ToList()),
                IncompletePct = list.Average(x => x.Inc),
                RxMiB = Median(list.Select(x => x.Rx).ToList()),
                TxMiB = Median(list.Select(x => x.Tx).ToList()),
                RxCopies = Median(list.Select(x => x.Rx).ToList()) * (1 << 20) / pc.CompressedBytes,
            });
        }

        result.LowerBoundSec = LowerBound(world, payloads[0].Origin, pc.CompressedBytes);
        return result;
    }

    /// <summary>
    /// A simple lower bound for one node to receive a C-byte object from the builder: the builder must upload at least one
    /// copy (C / up), every receiver must download it (C / down), and the first byte needs the one-way delay; the bound is
    /// the 99th percentile over receivers of max(C/up_b, C/down_i) + one-way(b, i).
    /// </summary>
    private static double LowerBound(World world, int builder, int bytes)
    {
        NodeNet b = world.Hosts[builder].Net;
        var t = new List<double>();
        foreach (NodeHost h in world.Hosts)
        {
            if (h.Id == builder)
                continue;
            double tx = bytes * 8.0 / b.UpBps;
            double rx = bytes * 8.0 / h.Net.DownBps;
            t.Add(Math.Max(tx, rx) + world.Net.BaseOneWayNs(b, h.Net) / 1e9);
        }

        t.Sort();
        return Pct(t, 0.99);
    }

    private static double Pct(List<double> sorted, double q)
    {
        int idx = Math.Clamp((int)Math.Ceiling(q * sorted.Count) - 1, 0, sorted.Count - 1);
        return sorted[idx];
    }

    private static double Median(List<double> xs)
    {
        var s = xs.OrderBy(x => x).ToList();
        return s.Count == 0 ? double.NaN : s.Count % 2 == 1 ? s[s.Count / 2] : (s[s.Count / 2 - 1] + s[s.Count / 2]) / 2;
    }

    public static string Format(PayloadRunResult r)
    {
        CultureInfo ci = CultureInfo.InvariantCulture;
        var sb = new StringBuilder();
        sb.AppendLine(string.Format(ci,
            "{0} {1} | {2} {3} nodes | payload {4} B ({5} B compressed) x{6} | seed {7} | {8} | {9:F0}s wall, {10:N0} events",
            r.Protocol, r.Label, r.Network, r.Nodes, r.PayloadBytes, r.CompressedBytes, r.Payloads, r.Seed, r.Transport, r.WallSeconds, r.Events));
        sb.AppendLine(string.Format(ci,
            "  completion p50/p90/p99/max {0:F3} / {1:F3} / {2:F3} / {3:F3} s (bound {4:F3}) | rx {5:F2} MiB/node = {6:F2} copies | builder tx {7:F2} MiB | incomplete {8:F2} % | p99 per payload [{9}]",
            r.P50, r.P90, r.P99, r.Max, r.LowerBoundSec, r.RxMiB, r.RxCopies, r.BuilderTxMiB, r.IncompletePct,
            string.Join(", ", r.PerPayloadP99.Select(x => x.ToString("F3", ci)))));
        foreach (PayloadClassResult c in r.Classes)
        {
            sb.AppendLine(string.Format(ci, "    {0,-12} {1,5} nodes  p50/p90/p99/max {2:F3} / {3:F3} / {4:F3} / {5:F3} s  rx {6:F2} MiB ({7:F2} copies)  tx {8:F2} MiB  incomplete {9:F2} %",
                c.Class, c.Nodes, c.P50, c.P90, c.P99, c.Max, c.RxMiB, c.RxCopies, c.TxMiB, c.IncompletePct));
        }

        return sb.ToString();
    }

    public static string ToJson(PayloadRunResult r) => JsonSerializer.Serialize(r, new JsonSerializerOptions
    {
        NumberHandling = System.Text.Json.Serialization.JsonNumberHandling.AllowNamedFloatingPointLiterals,
    });
}
