using Netsim.Core;
using Netsim.Proto;
using Netsim.Scenario;

namespace Netsim.Workloads;

/// <summary>A protocol that can originate content.</summary>
public interface IPublisher
{
    void Publish(Content c);
}

/// <summary>
/// A protocol that must know an object before its pieces arrive (e.g. a payload whose commitment is in the beacon block).
/// The driver tells every node at publish time, i.e. the block is assumed known everywhere when the payload is published.
/// </summary>
public interface IObjectAware
{
    void OnObjectKnown(Content c);
}

/// <summary>Fires publish events and timed callbacks for workloads.</summary>
public sealed class Driver : IEventTarget
{
    private const int KPublish = 1;
    private const int KCall = 2;

    private readonly World _world;

    public Driver(World world)
    {
        _world = world;
    }

    public long Published { get; private set; }

    /// <summary>
    /// When true (payloads), every node learns of an object at its publish time (its commitment is in the block).
    /// False for objects nobody can anticipate, such as committee proofs: nodes first hear of them from the network.
    /// </summary>
    public bool NotifyObjectKnown { get; set; } = true;

    public void SchedulePublish(Content c)
    {
        _world.Tracker.Register(c);
        _world.Sim.At(c.PublishTime, this, KPublish, obj: c);
    }

    public void At(long time, Action action) => _world.Sim.At(time, this, KCall, obj: action);

    public void OnEvent(ref Event e)
    {
        switch (e.Kind)
        {
            case KPublish:
                var c = (Content)e.Obj!;
                NodeHost h = _world.Hosts[c.Origin];
                if (!h.Online)
                    return;
                if (NotifyObjectKnown)
                {
                    foreach (NodeHost other in _world.Hosts)
                    {
                        if (other != h && other.Online && other.Proto is IObjectAware aware)
                            aware.OnObjectKnown(c);
                    }
                }

                ((IPublisher)h.Proto).Publish(c);
                Published++;
                break;
            case KCall:
                ((Action)e.Obj!)();
                break;
        }
    }
}

public sealed class VoteWorkloadConfig
{
    public int SignaturesPerSlot = 1600;
    public int SignatureBytes = 2404;
    public int BundleMax = 16;
    public double PublishStartSec = 4.0;
    public double PublishWindowSec = 0.5;
    public double DeadlineSec = 8.0;
    public int Slots = 20;
    public long SlotNs = 12 * Sim.Sec;
    public long WarmupNs = 30 * Sim.Sec;
    public int Topic;
}

/// <summary>
/// One PQ vote subnet: each slot, signers drawn with replacement in proportion to host validators, each signature ready at
/// start + U[0, window); per host the signatures are sorted and packed into bundles of at most <see cref="VoteWorkloadConfig.BundleMax"/>,
/// a bundle published when its last signature is ready (dc-networking gen_config.py flood mode).
/// </summary>
public static class VoteWorkload
{
    public static void Schedule(World world, Driver driver, VoteWorkloadConfig cfg, Rng rng)
    {
        int n = world.Hosts.Count;
        var cumulative = new double[n];
        double total = 0;
        for (int i = 0; i < n; i++)
        {
            total += world.Hosts[i].Profile.Validators;
            cumulative[i] = total;
        }

        if (total <= 0)
            throw new InvalidOperationException("No validators in the world");

        for (int slot = 0; slot < cfg.Slots; slot++)
        {
            long t0 = cfg.WarmupNs + slot * cfg.SlotNs;
            ContentSet set = world.Tracker.AddSet(slot, $"votes-slot{slot}", slot,
                t0 + Sim.FromSec(cfg.PublishStartSec), t0 + Sim.FromSec(cfg.DeadlineSec));

            var byHost = new Dictionary<int, List<long>>();
            for (int k = 0; k < cfg.SignaturesPerSlot; k++)
            {
                double u = rng.NextDouble() * total;
                int host = Array.BinarySearch(cumulative, u);
                if (host < 0)
                    host = ~host;
                long ready = t0 + Sim.FromSec(cfg.PublishStartSec + rng.NextDouble() * cfg.PublishWindowSec);
                if (!byHost.TryGetValue(host, out List<long>? list))
                    byHost[host] = list = new List<long>();
                list.Add(ready);
            }

            var slotContents = new List<Content>();
            foreach ((int host, List<long> times) in byHost.OrderBy(kv => kv.Key))
            {
                times.Sort();
                for (int start = 0; start < times.Count; start += cfg.BundleMax)
                {
                    int count = Math.Min(cfg.BundleMax, times.Count - start);
                    var c = new Content
                    {
                        Id = world.Tracker.NextId(),
                        Origin = host,
                        Bytes = count * cfg.SignatureBytes,
                        Pieces = count,
                        Slot = slot,
                        Set = set.Id,
                        Topic = cfg.Topic,
                        PublishTime = times[start + count - 1],
                    };
                    slotContents.Add(c);
                }
            }

            // Committee positions: bundles take consecutive positions in a random order, so position i is one signer's vote.
            rng.Shuffle(slotContents);
            int position = 0;
            foreach (Content c in slotContents)
            {
                c.Index = position;
                position += c.Pieces;
                driver.SchedulePublish(c);
            }
        }
    }
}
