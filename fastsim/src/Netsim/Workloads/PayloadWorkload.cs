using Netsim.Core;
using Netsim.Scenario;

namespace Netsim.Workloads;

public sealed class PayloadWorkloadConfig
{
    /// <summary>Uncompressed payload size; 1 MiB by default.</summary>
    public int PayloadBytes = 1 << 20;

    /// <summary>Snappy ratio of mainnet-like payloads (SEACAST harness: 1 MiB → 746,262 B).</summary>
    public double CompressionRatio = 746_262.0 / (1 << 20);

    public int Count = 6;
    public long IntervalNs = 12 * Sim.Sec;
    public long WarmupNs = 10 * Sim.Sec;

    /// <summary>"dc" picks a random datacenter node as the builder, "home" a random home node, "any" any node.</summary>
    public string Source = "any";

    public int Topic;

    /// <summary>Pieces a node must hold to complete a payload: 1 when the protocol reports decodability, K for plain chunked gossip.</summary>
    public int Pieces = 1;

    public int CompressedBytes => (int)Math.Round(PayloadBytes * CompressionRatio);
}

/// <summary>A sequence of large single-source objects, each a set of its own that every node must complete.</summary>
public static class PayloadWorkload
{
    public static List<Content> Schedule(World world, Driver driver, PayloadWorkloadConfig cfg, Rng rng, int firstSetId)
    {
        var contents = new List<Content>();
        int[] candidates = cfg.Source switch
        {
            "dc" => world.Hosts.Where(h => h.Profile.Class == "dc").Select(h => h.Id).ToArray(),
            "home" => world.Hosts.Where(h => h.Profile.Class != "dc").Select(h => h.Id).ToArray(),
            _ => world.Hosts.Select(h => h.Id).ToArray(),
        };
        if (candidates.Length == 0)
            throw new InvalidOperationException($"No candidate builder for source '{cfg.Source}'");
        int builder = candidates[rng.Next(candidates.Length)];

        for (int k = 0; k < cfg.Count; k++)
        {
            long t = cfg.WarmupNs + k * cfg.IntervalNs;
            int setId = firstSetId + k;
            world.Tracker.AddSet(setId, $"payload{k}", k, t, t + cfg.IntervalNs);
            var c = new Content
            {
                Id = world.Tracker.NextId(),
                Origin = builder,
                Bytes = cfg.CompressedBytes,
                Pieces = cfg.Pieces,
                Slot = k,
                Set = setId,
                Topic = cfg.Topic,
                PublishTime = t,
            };
            driver.SchedulePublish(c);
            contents.Add(c);
        }

        return contents;
    }
}
