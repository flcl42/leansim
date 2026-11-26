using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Netsim.Core;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Scenario;

/// <summary>Per node class results of a vote run, over the measured slots.</summary>
public sealed class VoteClassResult
{
    public string Class { get; set; } = "";
    public int Nodes { get; set; }
    public double CompleteWorstPct { get; set; }
    public double CompleteMeanPct { get; set; }
    public double MissingPct { get; set; }
    public double LastSigP50 { get; set; }
    public double LastSigP90 { get; set; }
    public double LastSigP99 { get; set; }
    public double UpPct48 { get; set; }
    public double UpPct45 { get; set; }
    public double DownPct48 { get; set; }
    public double DownPct45 { get; set; }
    public double UpMbps48 { get; set; }
    public double DownMbps48 { get; set; }
    public double RxMBPerSlot { get; set; }
    public double TxMBPerSlot { get; set; }
    public double Copies { get; set; }
    public double ControlRxKBPerSlot { get; set; }
    public double QueueDropsPerSlot { get; set; }
    public bool Pass { get; set; }
}

public sealed class VoteRunResult
{
    public string Protocol { get; set; } = "";
    public string Label { get; set; } = "";
    public int Nodes { get; set; }
    public int Signatures { get; set; }
    public int MessagesPerSlot { get; set; }
    public double MBPerSlot { get; set; }
    public int Slots { get; set; }
    public ulong Seed { get; set; }
    public string Transport { get; set; } = "";
    public double AccessLossScale { get; set; }
    public double WallSeconds { get; set; }
    public long Events { get; set; }
    public bool Pass { get; set; }
    public List<VoteClassResult> Classes { get; set; } = new();
    public Dictionary<string, string> Params { get; set; } = new();
}

/// <summary>Builds a world, runs the PQ vote workload over it and summarises per node class.</summary>
public static class VoteExperiment
{
    public static readonly string[] ClassOrder = { "home", "home-staker", "dc" };

    public static VoteRunResult Run(WorldConfig wc, TransportConfig transport, VoteWorkloadConfig vc, string protocol,
        Func<World, int, NodeProfile, Protocol> factory, int firstMeasuredSlot = 2, string label = "",
        Dictionary<string, string>? parameters = null, Action<World>? setup = null)
    {
        var sw = Stopwatch.StartNew();
        World world = World.Build(wc, transport, factory);
        setup?.Invoke(world);
        var driver = new Driver(world);
        var sampler = new Sampler(world);
        VoteWorkload.Schedule(world, driver, vc, world.Sim.Rng.Fork());
        for (int slot = 0; slot < vc.Slots; slot++)
        {
            long t0 = vc.WarmupNs + slot * vc.SlotNs;
            sampler.SnapAt(driver, t0 + Sim.FromSec(vc.PublishStartSec), slot, "start");
            sampler.SnapAt(driver, t0 + Sim.FromSec(vc.PublishStartSec + 1), slot, "start+1");
            sampler.SnapAt(driver, t0 + Sim.FromSec(vc.DeadlineSec), slot, "deadline");
            sampler.SnapAt(driver, t0 + vc.SlotNs + Sim.FromSec(vc.PublishStartSec) - 1, slot, "end");
            sampler.HoldingsAtDeadline(driver, world.Tracker.Sets[slot]);
        }

        world.Start();
        long end = vc.WarmupNs + vc.Slots * vc.SlotNs + 4 * Sim.Sec;
        world.Sim.Run(end);
        sw.Stop();

        var result = new VoteRunResult
        {
            Protocol = protocol,
            Label = label,
            Nodes = wc.Nodes,
            Signatures = vc.SignaturesPerSlot,
            Slots = vc.Slots,
            Seed = wc.Seed,
            Transport = transport.Kind.ToString(),
            AccessLossScale = wc.AccessLossScale,
            WallSeconds = sw.Elapsed.TotalSeconds,
            Events = world.Sim.EventsProcessed,
            Params = parameters ?? new Dictionary<string, string>(),
        };

        var sets = Enumerable.Range(firstMeasuredSlot, vc.Slots - firstMeasuredSlot).Select(s => world.Tracker.Sets[s]).ToList();
        result.MessagesPerSlot = (int)Math.Round(sets.Average(s => s.ContentCount));
        result.MBPerSlot = sets.Average(s => s.TotalPieces) * vc.SignatureBytes / 1e6;

        foreach (string cls in ClassOrder)
        {
            int[] members = Enumerable.Range(0, world.Hosts.Count).Where(i => world.Hosts[i].Profile.Class == cls).ToArray();
            if (members.Length == 0)
                continue;
            result.Classes.Add(Summarise(world, sampler, sets, members, cls, vc));
        }

        result.Pass = result.Classes.All(c => c.Pass);
        return result;
    }

    private static VoteClassResult Summarise(World world, Sampler sampler, List<ContentSet> sets, int[] members, string cls, VoteWorkloadConfig vc)
    {
        var r = new VoteClassResult { Class = cls, Nodes = members.Length };
        var completes = new List<double>();
        var missing = new List<double>();
        var lastSig = new List<double>();
        double up48 = 0, up45 = 0, down48 = 0, down45 = 0, upBits48 = 0, downBits48 = 0, rx = 0, tx = 0, useful = 0, dup = 0, ctrl = 0, drops = 0;
        int samples = 0;

        foreach (ContentSet set in sets)
        {
            int[] held = sampler.HeldAtDeadline(set.Id)!;
            int complete = 0;
            long heldSum = 0;
            long slotStart = set.Start - Sim.FromSec(vc.PublishStartSec);
            foreach (int i in members)
            {
                if (set.CompletedAt[i] >= 0 && set.CompletedAt[i] <= set.Deadline)
                    complete++;
                heldSum += Math.Min(held[i], set.TotalPieces);
                lastSig.Add(set.CompletedAt[i] >= 0 ? Sim.ToSec(set.CompletedAt[i] - slotStart) : double.PositiveInfinity);
            }

            completes.Add(100.0 * complete / members.Length);
            missing.Add(100.0 * (1 - heldSum / ((double)set.TotalPieces * members.Length)));

            NodeSnap[] s0 = sampler.Get(set.Slot, "start")!;
            NodeSnap[] s1 = sampler.Get(set.Slot, "start+1")!;
            NodeSnap[] s4 = sampler.Get(set.Slot, "deadline")!;
            NodeSnap[] se = sampler.Get(set.Slot, "end")!;
            double window = vc.DeadlineSec - vc.PublishStartSec;
            foreach (int i in members)
            {
                NodeNet nn = world.Hosts[i].Net;
                up48 += (s4[i].Up - s0[i].Up) * 8 / window / nn.UpBps;
                up45 += (s1[i].Up - s0[i].Up) * 8 / 1.0 / nn.UpBps;
                down48 += (s4[i].Down - s0[i].Down) * 8 / window / nn.DownBps;
                down45 += (s1[i].Down - s0[i].Down) * 8 / 1.0 / nn.DownBps;
                upBits48 += (s4[i].Up - s0[i].Up) * 8 / window;
                downBits48 += (s4[i].Down - s0[i].Down) * 8 / window;
                rx += se[i].Down - s0[i].Down;
                tx += se[i].Up - s0[i].Up;
                useful += se[i].UsefulRx - s0[i].UsefulRx;
                dup += se[i].DuplicateRx - s0[i].DuplicateRx;
                ctrl += se[i].ControlRx - s0[i].ControlRx;
                drops += se[i].QueueDrops - s0[i].QueueDrops;
                samples++;
            }
        }

        lastSig.Sort();
        r.CompleteWorstPct = completes.Min();
        r.CompleteMeanPct = completes.Average();
        r.MissingPct = missing.Average();
        r.LastSigP50 = Percentile(lastSig, 0.50);
        r.LastSigP90 = Percentile(lastSig, 0.90);
        r.LastSigP99 = Percentile(lastSig, 0.99);
        r.UpPct48 = 100 * up48 / samples;
        r.UpPct45 = 100 * up45 / samples;
        r.DownPct48 = 100 * down48 / samples;
        r.DownPct45 = 100 * down45 / samples;
        r.UpMbps48 = upBits48 / samples / 1e6;
        r.DownMbps48 = downBits48 / samples / 1e6;
        r.RxMBPerSlot = rx / samples / 1e6;
        r.TxMBPerSlot = tx / samples / 1e6;
        r.Copies = useful > 0 ? (useful + dup) / useful : 0;
        r.ControlRxKBPerSlot = ctrl / samples / 1e3;
        r.QueueDropsPerSlot = drops / samples;
        r.Pass = r.CompleteWorstPct >= 99.0;
        return r;
    }

    private static double Percentile(List<double> sorted, double q)
    {
        if (sorted.Count == 0)
            return double.NaN;
        int idx = Math.Clamp((int)Math.Ceiling(q * sorted.Count) - 1, 0, sorted.Count - 1);
        return sorted[idx];
    }

    public static string Format(VoteRunResult r)
    {
        var sb = new StringBuilder();
        CultureInfo ci = CultureInfo.InvariantCulture;
        sb.AppendLine(string.Format(ci, "{0} {1} | nodes {2} | {3} sigs/slot in {4} msgs ({5:F2} MB) | slots {6} | seed {7} | {8} | loss x{9} | {10:F0}s wall, {11:N0} events | {12}",
            r.Protocol, r.Label, r.Nodes, r.Signatures, r.MessagesPerSlot, r.MBPerSlot, r.Slots, r.Seed, r.Transport, r.AccessLossScale, r.WallSeconds, r.Events, r.Pass ? "PASS" : "FAIL"));
        sb.AppendLine("  class        nodes  complete worst/mean  missing%  last-sig p50/p90/p99 s   up% 4-8/4-5   down% 4-8/4-5   up/down Mbit/s 4-8  rx/tx MB/slot  copies  ctrl KB  drops");
        foreach (VoteClassResult c in r.Classes)
        {
            sb.AppendLine(string.Format(ci,
                "  {0,-12} {1,5}  {2,6:F1} / {3,5:F1}      {4,7:F3}   {5,5:F2} / {6,5:F2} / {7,5:F2}    {8,4:F0} / {9,4:F0}    {10,4:F0} / {11,4:F0}     {12,6:F1} / {13,6:F1}    {14,5:F1} / {15,5:F1}  {16,5:F2}  {17,6:F0}  {18,6:F0}",
                c.Class, c.Nodes, c.CompleteWorstPct, c.CompleteMeanPct, c.MissingPct, c.LastSigP50, c.LastSigP90, c.LastSigP99,
                c.UpPct48, c.UpPct45, c.DownPct48, c.DownPct45, c.UpMbps48, c.DownMbps48, c.RxMBPerSlot, c.TxMBPerSlot, c.Copies, c.ControlRxKBPerSlot, c.QueueDropsPerSlot));
        }

        return sb.ToString();
    }

    public static string ToJson(VoteRunResult r) => JsonSerializer.Serialize(r, new JsonSerializerOptions
    {
        NumberHandling = System.Text.Json.Serialization.JsonNumberHandling.AllowNamedFloatingPointLiterals,
    });
}
