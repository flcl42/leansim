using System.Diagnostics;
using System.Text.Json;
using Netsim.Core;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Scenario;

/// <summary>One row of leansim's proof-propagation-data.json, extended with the simulator that produced it.</summary>
public sealed class ProofRow
{
    public string Strategy { get; set; } = "";
    public int Copies { get; set; }
    public int Seed { get; set; }
    public string? Mesh { get; set; }
    public int? Pieces { get; set; }
    public double P50 { get; set; }
    public double P95 { get; set; }
    public double P99 { get; set; }
    public double Last { get; set; }
    public int By4 { get; set; }
    public double Mb { get; set; }
    public long Deliveries { get; set; }
    public long Possible { get; set; }
    public int Hosts { get; set; }
    public int Connections { get; set; }
    public double WallSeconds { get; set; }
    public Dictionary<string, string> Params { get; set; } = new();
}

/// <summary>
/// leansim's committee-proof scenario (leansim-html/reports/proof-propagation-report.html): 3,713 hosts placed by country
/// as in the report (671 supernodes at 1,000/1,000 Mbit/s, the rest 50 up / 100 down), country-to-country latency from
/// leansim's data/country_latencies.json, lossless, no jitter; 16 committees with 1, 2 or 4 producers, each releasing a
/// 200,000-byte proof at the same instant. A host is ready when it holds a complete proof of every committee.
/// </summary>
public static class ProofExperiment
{
    public const int Committees = 16;
    public const long ReleaseNs = 5 * Sim.Sec;
    public const long RunNs = 25 * Sim.Sec;

    /// <summary>Builds the network of the report from leansim's data files.</summary>
    public static WorldConfig LeansimNetwork(string leansimDir, int seed, out Geo geo)
    {
        using JsonDocument lat = JsonDocument.Parse(File.ReadAllText(Path.Combine(leansimDir, "data", "country_latencies.json")));
        using JsonDocument rep = JsonDocument.Parse(File.ReadAllText(Path.Combine(leansimDir, "leansim-html", "reports", "proof-propagation-data.json")));
        JsonElement net = rep.RootElement.GetProperty("network").GetProperty("42");
        var countries = new List<(string Name, int Super, int Regular)>();
        foreach (JsonElement c in net.GetProperty("by_country").EnumerateArray())
            countries.Add((c.GetProperty("country").GetString()!, c.GetProperty("supernodes").GetInt32(), c.GetProperty("regular").GetInt32()));

        int nc = countries.Count;
        double OneWay(string a, string b)
        {
            JsonElement row = lat.RootElement.GetProperty(a);
            if (row.TryGetProperty(b, out JsonElement v))
                return v.GetDouble();
            if (lat.RootElement.GetProperty(b).TryGetProperty(a, out JsonElement w))
                return w.GetDouble();
            return row.TryGetProperty("default", out JsonElement d) ? d.GetDouble() : 100.0;
        }

        // Shadow routes over a random host graph whose edges carry the country latency; a path of up to three edges
        // (min-plus closure) stands in for its shortest path.
        var d1 = new double[nc, nc];
        for (int a = 0; a < nc; a++)
        {
            for (int b = 0; b < nc; b++)
                d1[a, b] = OneWay(countries[a].Name, countries[b].Name);
        }

        double[,] best = (double[,])d1.Clone();
        for (int hop = 2; hop <= 3; hop++)
        {
            var next = (double[,])best.Clone();
            for (int a = 0; a < nc; a++)
            {
                for (int b = 0; b < nc; b++)
                {
                    for (int c = 0; c < nc; c++)
                        next[a, b] = Math.Min(next[a, b], best[a, c] + d1[c, b]);
                }
            }

            best = next;
        }

        var rtt = new double[nc, nc];
        for (int a = 0; a < nc; a++)
        {
            for (int b = 0; b < nc; b++)
                rtt[a, b] = 2 * best[a, b];
        }

        geo = new Geo(countries.Select(c => c.Name).ToArray(), Enumerable.Range(0, nc).ToArray(), rtt, intraCityRttMs: 2);

        // Hosts by country and class, then validators per host from the report's histogram.
        var city = new List<int>();
        var super = new List<bool>();
        for (int c = 0; c < nc; c++)
        {
            for (int k = 0; k < countries[c].Super; k++)
            {
                city.Add(c);
                super.Add(true);
            }

            for (int k = 0; k < countries[c].Regular; k++)
            {
                city.Add(c);
                super.Add(false);
            }
        }

        var rng = new Rng((ulong)seed * 7919 + 1);
        var validators = new int[city.Count];
        var bins = net.GetProperty("validators_per_host").EnumerateArray()
            .Select(b => (Range: ParseBin(b.GetProperty("bin").GetString()!), Super: b.GetProperty("super").GetInt32(), Regular: b.GetProperty("regular").GetInt32())).ToList();
        foreach (bool cls in new[] { true, false })
        {
            var hosts = Enumerable.Range(0, city.Count).Where(i => super[i] == cls).ToList();
            rng.Shuffle(hosts);
            int at = 0;
            foreach (var bin in bins)
            {
                int n = cls ? bin.Super : bin.Regular;
                for (int k = 0; k < n && at < hosts.Count; k++, at++)
                    validators[hosts[at]] = bin.Range.Lo + rng.Next(bin.Range.Hi - bin.Range.Lo + 1);
            }
        }

        return new WorldConfig
        {
            Nodes = city.Count,
            Seed = (ulong)seed,
            CustomGeo = geo,
            CustomCity = city.ToArray(),
            CustomSuper = super.ToArray(),
            CustomValidators = validators,
            DcUp = 1000,
            DcDown = 1000,
            StakerUp = 50,
            StakerDown = 100,
            HomeUp = 50,
            HomeDown = 100,
            AccessLines = false,
            AccessLossScale = 0,
            BackboneLossSame = 0,
            BackboneLossCross = 0,
            NatShare = 0,
            SlowCpuShare = 0,
            UniformPeerTarget = 33,
        };
    }

    private static (int Lo, int Hi) ParseBin(string s)
    {
        string[] parts = s.Split(new[] { '-', '–', 'â', '€', '“' }, StringSplitOptions.RemoveEmptyEntries);
        int lo = int.Parse(parts[0]);
        int hi = parts.Length > 1 ? int.Parse(parts[^1]) : lo;
        return (lo, hi);
    }

    public static ProofRow Run(WorldConfig wc, TransportConfig transport, string strategy, int copies, int proofBytes, int piecesPerProof,
        Func<World, int, NodeProfile, Protocol> factory, Action<World>? setup, string? mesh, Dictionary<string, string> parameters)
    {
        var sw = Stopwatch.StartNew();
        World world = World.Build(wc, transport, factory);
        setup?.Invoke(world);
        var driver = new Driver(world) { NotifyObjectKnown = false };

        // Producers: hosts holding validators, drawn in proportion to their validators; copies = k uses the first k of a
        // committee's roster, so smaller rosters are prefixes of larger ones.
        var rng = new Rng(wc.Seed * 104_729 + 3);
        var holders = Enumerable.Range(0, world.Hosts.Count).Where(i => world.Hosts[i].Profile.Validators > 0).ToList();
        double total = holders.Sum(i => (double)world.Hosts[i].Profile.Validators);
        var used = new HashSet<int>();
        var proofs = new List<(int Committee, Content C)>();
        for (int committee = 0; committee < Committees; committee++)
        {
            var roster = new List<int>();
            while (roster.Count < copies)
            {
                double u = rng.NextDouble() * total;
                int pick = holders[^1];
                foreach (int h in holders)
                {
                    u -= world.Hosts[h].Profile.Validators;
                    if (u < 0)
                    {
                        pick = h;
                        break;
                    }
                }

                if (used.Add(pick))
                    roster.Add(pick);
            }

            foreach (int producer in roster)
            {
                int setId = proofs.Count;
                world.Tracker.AddSet(setId, $"proof{setId}", committee, ReleaseNs, RunNs);
                var c = new Content
                {
                    Id = world.Tracker.NextId(),
                    Origin = producer,
                    Bytes = proofBytes,
                    Pieces = piecesPerProof,
                    Slot = committee,
                    Set = setId,
                    PublishTime = ReleaseNs,
                };
                driver.SchedulePublish(c);
                proofs.Add((committee, c));
            }
        }

        world.Start();
        world.Sim.Run(RunNs);
        sw.Stop();

        int n = world.Hosts.Count;
        var ready = new double[n];
        long deliveries = 0;
        for (int h = 0; h < n; h++)
        {
            long worst = 0;
            for (int committee = 0; committee < Committees; committee++)
            {
                long first = long.MaxValue;
                foreach ((int cm, Content c) in proofs)
                {
                    if (cm != committee)
                        continue;
                    long at = world.Tracker.Sets[c.Set].CompletedAt[h];
                    if (at >= 0)
                    {
                        first = Math.Min(first, at);
                        if (c.Origin != h)
                            deliveries++;
                    }
                }

                worst = Math.Max(worst, first);
            }

            ready[h] = worst == long.MaxValue ? double.PositiveInfinity : Sim.ToSec(worst - ReleaseNs);
        }

        double[] sorted = ready.OrderBy(x => x).ToArray();
        double Pct(double q) => sorted[Math.Clamp((int)Math.Ceiling(q * n) - 1, 0, n - 1)];
        long written = world.Hosts.Sum(h => h.Peers.Sum(p => p.Out.AppBytesWritten));
        return new ProofRow
        {
            Strategy = strategy,
            Copies = copies,
            Seed = (int)wc.Seed,
            Mesh = mesh,
            Pieces = piecesPerProof > 1 ? piecesPerProof : null,
            P50 = Math.Round(Pct(0.50), 3),
            P95 = Math.Round(Pct(0.95), 3),
            P99 = Math.Round(Pct(0.99), 3),
            Last = Math.Round(sorted[^1], 3),
            By4 = ready.Count(r => r <= 4.0),
            Mb = Math.Round(written / (double)n / 1e6, 3),
            Deliveries = deliveries,
            Possible = (long)proofs.Count * (n - 1),
            Hosts = n,
            Connections = world.Conns.Count,
            WallSeconds = Math.Round(sw.Elapsed.TotalSeconds, 1),
            Params = parameters,
        };
    }
}
