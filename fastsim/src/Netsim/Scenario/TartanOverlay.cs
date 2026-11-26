using Netsim.Core;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Protocols;

namespace Netsim.Scenario;

/// <summary>
/// Builds TARTAN's relations once before the first object (design-r1.md §6.2: E1 for every node in random order):
/// duty = hash(node id) mod k; per duty stripe BB_OUT backbone links (nearest of 4 probed + 1 random); per other stripe
/// PROBE candidate relays, ordered by load under 100 %, reciprocity and RTT, the first becoming the active parent;
/// 8 lazy peers (4 relation peers, 4 random). Connections are dialled as needed (a NAT'd node dials all its relations).
/// </summary>
public static class TartanOverlay
{
    public static int DutyOf(int nodeId, int k)
    {
        ulong h = (ulong)nodeId * 0x9E3779B97F4A7C15UL;
        h ^= h >> 31;
        h *= 0xBF58476D1CE4E5B9UL;
        h ^= h >> 29;
        return (int)(h % (ulong)k);
    }

    public static void Build(World w, TartanParams p, double bytesPerStripe, TransportConfig transport, Rng rng)
    {
        int n = w.Hosts.Count;
        Tartan T(int i) => (Tartan)w.Hosts[i].Proto;
        var relays = new List<int>[p.K];
        for (int j = 0; j < p.K; j++)
            relays[j] = new List<int>();
        for (int i = 0; i < n; i++)
        {
            T(i).Duty = DutyOf(i, p.K);
            relays[T(i).Duty].Add(i);
            if (p.Repush && p.RhoUp * w.Hosts[i].Net.UpBps / 8 * (p.TB / 1e9) > 4 * p.K * bytesPerStripe)
                T(i).RepushEnabled = true;
        }

        var repushers = Enumerable.Range(0, n).Where(i => T(i).RepushEnabled).ToList();
        double Rtt(int a, int b) => w.Net.BaseOneWayNs(w.Hosts[a].Net, w.Hosts[b].Net);

        (Peer Mine, Peer Theirs)? Link(int a, int b)
        {
            Conn? c = w.Connect(a, b, transport);
            if (c == null)
                return null;
            return (w.PeerOf(a, c), w.PeerOf(b, c));
        }

        bool Accepts(int relay)
        {
            Tartan r = T(relay);
            int count = r.Children.Count + r.Bb.Count;
            return count < p.K + 3 || (r.LoadWithOneMore(bytesPerStripe) < 1.0 && r.Children.Count < p.MaxChildren);
        }

        var order = Enumerable.Range(0, n).ToArray();
        rng.Shuffle(order.AsSpan());

        // Backbones first, so that relays know their load when children ask.
        foreach (int v in order)
        {
            Tartan me = T(v);
            List<int> rel = relays[me.Duty];
            List<int> cands = Sample(rel, 4, v, rng);
            if (p.LatencyAware)
                cands.Sort((a, b) => Rtt(v, a).CompareTo(Rtt(v, b)));
            int chosen = 0;
            foreach (int u in cands.Take(1).Concat(Sample(rel, 8, v, rng)))
            {
                if (chosen >= p.BbOut)
                    break;
                if (T(u).Bb.Count >= p.BbMax || me.Bb.Any(x => x.RemoteId == u))
                    continue;
                if (Link(v, u) is not { } l)
                    continue;
                me.Bb.Add(l.Mine);
                T(u).Bb.Add(l.Theirs);
                chosen++;
            }
        }

        int ConnMax(int u) => p.ConnMax > 0 ? p.ConnMax : Math.Max(p.K + 12, w.Hosts[u].Profile.PeerTarget);
        bool HasRoom(int u, int other) => w.Hosts[u].Peers.Count < ConnMax(u) || w.Hosts[u].Peers.Any(x => x.RemoteId == other);

        // Δ1 (design-r2): accept only under 100 % load; a last-resort subscription may push a relay to LOAD_HARD.
        bool AcceptsR2(int relay, int child, bool lastResort)
        {
            Tartan r = T(relay);
            // A relay keeps a connection free for each parent it still has to find.
            int reserve = Math.Max(0, p.K - 1 - r.Parent.Count);
            bool connected = w.Hosts[relay].Peers.Any(x => x.RemoteId == child);
            if (!connected && w.Hosts[relay].Peers.Count + reserve >= ConnMax(relay))
                return false;
            double load = r.LoadWithOneMore(bytesPerStripe);
            if (load < 1.0 && r.Children.Count < p.MaxChildren)
                return true;
            return lastResort && (load < p.LoadHard || r.Children.Count + r.Bb.Count < p.K + 3);
        }

        if (p.Partners)
        {
            BuildPartners(w, p, relays, order, Rtt, Link, rng);
            foreach (int v in order)
                AddLazy(w, p, T(v), v, rng, Link, u => HasRoom(v, u) && HasRoom(u, v), with2Random: true);
            SymmetricLazy(w, order, T);
            return;
        }

        foreach (int v in order)
        {
            Tartan me = T(v);
            bool fastSource = p.RhoUp * w.Hosts[v].Net.UpBps / 8 * 0.1 >= 4 * bytesPerStripe * p.K;
            if (p.Round2)
            {
                for (int j = 0; j < p.K; j++)
                {
                    if (j == me.Duty || me.Parent.ContainsKey(j))
                        continue;
                    List<int> probed = Sample(relays[j], p.ProbeR2, v, rng);
                    var ok = probed.Where(u => HasRoom(v, u) && AcceptsR2(u, v, false)).ToList();
                    if (ok.Count == 0)
                    {
                        List<int> more = probed.Concat(Sample(relays[j], p.ProbeMax - probed.Count, v, rng)).Distinct()
                            .Where(u => HasRoom(v, u)).OrderBy(u => T(u).LoadWithOneMore(bytesPerStripe)).ToList();
                        int pick = more.FirstOrDefault(u => AcceptsR2(u, v, true), -1);
                        if (pick >= 0)
                            ok.Add(pick);
                    }

                    if (ok.Count == 0)
                        continue;
                    int Key(int u) => p.Headroom ? -T(u).HeadroomBucket(bytesPerStripe) : (int)Math.Floor(T(u).LoadWithOneMore(bytesPerStripe) / 0.25);
                    ok = ok.OrderBy(Key).ThenBy(u => p.LatencyAware ? Rtt(v, u) : rng.NextDouble()).ToList();
                    double bestRtt = Rtt(v, ok[0]);
                    int bestBucket = Key(ok[0]);
                    int recip = ok.FindIndex(u => Key(u) == bestBucket
                        && Rtt(v, u) - bestRtt <= p.RttTie && !T(u).Parent.ContainsKey(me.Duty) && me.LoadWithOneMore(bytesPerStripe) < 1.0);
                    if (recip > 0)
                        (ok[0], ok[recip]) = (ok[recip], ok[0]);

                    var inj = new List<Peer>();
                    foreach (int u in ok.Take(fastSource ? p.InjR : 2))
                    {
                        if (Link(v, u) is not { } l)
                            continue;
                        if (inj.Count == 0)
                        {
                            me.Parent[j] = l.Mine;
                            Tartan relay = T(u);
                            relay.Children.Add(l.Theirs);
                            if (!relay.Parent.ContainsKey(me.Duty) && me.LoadWithOneMore(bytesPerStripe) < 1.0)
                            {
                                relay.Parent[me.Duty] = l.Theirs;
                                relay.Injection[me.Duty] = new List<Peer> { l.Theirs };
                                me.Children.Add(l.Mine);
                            }
                        }

                        inj.Add(l.Mine);
                    }

                    if (inj.Count > 0)
                        me.Injection[j] = inj;
                }

                continue;
            }

            for (int j = 0; j < p.K; j++)
            {
                if (j == me.Duty || me.Parent.ContainsKey(j))
                    continue;
                List<int> pool = p.Repush ? relays[j].Concat(repushers).Distinct().ToList() : relays[j];
                List<int> cands = Sample(pool, fastSource ? Math.Max(p.Probe, p.InjR) : p.Probe, v, rng)
                    .Where(Accepts).ToList();
                if (cands.Count == 0)
                    cands = Sample(pool, 1, v, rng);
                cands = cands
                    .OrderBy(u => T(u).LoadWithOneMore(bytesPerStripe) < 1.0 ? 0 : 1)
                    .ThenBy(u => T(u).Duty == j && !T(u).Parent.ContainsKey(me.Duty) ? 0 : 1)
                    .ThenBy(u => p.LatencyAware ? Rtt(v, u) : rng.NextDouble())
                    .ToList();
                var inj = new List<Peer>();
                foreach (int u in cands)
                {
                    if (Link(v, u) is not { } l)
                        continue;
                    if (inj.Count == 0)
                    {
                        me.Parent[j] = l.Mine;
                        Tartan relay = T(u);
                        if (relay.Duty == j)
                        {
                            relay.Children.Add(l.Theirs);
                        }
                        else
                        {
                            if (!relay.RepushChildren.TryGetValue(j, out List<Peer>? rc))
                                relay.RepushChildren[j] = rc = new List<Peer>();
                            rc.Add(l.Theirs);
                        }

                        // R1 reciprocity: the relay takes me as its parent for my duty stripe if it lacks one.
                        if (relay.Duty == j && !relay.Parent.ContainsKey(me.Duty) && Accepts(v))
                        {
                            relay.Parent[me.Duty] = l.Theirs;
                            relay.Injection[me.Duty] = new List<Peer> { l.Theirs };
                            me.Children.Add(l.Mine);
                        }
                    }

                    inj.Add(l.Mine);
                    if (inj.Count >= (fastSource ? p.InjR : 2))
                        break;
                }

                if (inj.Count > 0)
                    me.Injection[j] = inj;
            }

            AddLazy(w, p, me, v, rng, Link, _ => true);
        }

        // Δ1: lazy links only after every node has its parents, so they never take a parent's connection slot.
        if (p.Round2)
        {
            foreach (int v in order)
                AddLazy(w, p, T(v), v, rng, Link, u => HasRoom(v, u) && HasRoom(u, v));
        }

        SymmetricLazy(w, order, T);
    }

    /// <summary>Digests go both ways on a lazy relation.</summary>
    private static void SymmetricLazy(World w, int[] order, Func<int, Tartan> T)
    {
        foreach (int v in order)
        {
            foreach (Peer q in T(v).Lazy.ToList())
            {
                Tartan other = T(q.RemoteId);
                if (other.Lazy.All(x => x.RemoteId != v))
                    other.Lazy.Add(w.PeerOf(q.RemoteId, q.Conn));
            }
        }
    }

    /// <summary>
    /// Δ8 (design-r3): one partner per other stripe, on one connection — the partner is my parent for its stripe and my
    /// child for mine. Per stripe pair, cross pairs are matched greedily by RTT (the stable outcome of "propose to the
    /// nearest, a relay swaps for a nearer proposer"); nodes left over by unequal stripe populations take the nearest relay
    /// of the stripe with the fewest children as a one-way parent.
    /// </summary>
    private static void BuildPartners(World w, TartanParams p, List<int>[] relays, int[] order, Func<int, int, double> rtt,
        Func<int, int, (Peer Mine, Peer Theirs)?> link, Rng rng)
    {
        Tartan T(int i) => (Tartan)w.Hosts[i].Proto;
        for (int a = 0; a < p.K; a++)
        {
            for (int b = a + 1; b < p.K; b++)
            {
                var pairs = new List<(double R, int U, int V)>(relays[a].Count * relays[b].Count);
                foreach (int u in relays[a])
                {
                    foreach (int v in relays[b])
                        pairs.Add((p.LatencyAware ? rtt(u, v) : rng.NextDouble(), u, v));
                }

                pairs.Sort((x, y) => x.R.CompareTo(y.R));
                foreach ((_, int u, int v) in pairs)
                {
                    if (T(u).Parent.ContainsKey(b) || T(v).Parent.ContainsKey(a))
                        continue;
                    if (link(u, v) is not { } l)
                        continue;
                    T(u).Parent[b] = l.Mine;
                    T(u).Injection[b] = new List<Peer> { l.Mine };
                    T(u).Children.Add(l.Mine);
                    T(v).Parent[a] = l.Theirs;
                    T(v).Injection[a] = new List<Peer> { l.Theirs };
                    T(v).Children.Add(l.Theirs);
                }
            }
        }

        foreach (int v in order)
        {
            Tartan me = T(v);
            for (int j = 0; j < p.K; j++)
            {
                if (j == me.Duty || me.Parent.ContainsKey(j))
                    continue;
                int best = relays[j].Where(u => u != v).OrderBy(u => T(u).Children.Count).ThenBy(u => rtt(v, u)).FirstOrDefault(-1);
                if (best < 0 || link(v, best) is not { } l)
                    continue;
                me.Parent[j] = l.Mine;
                me.Injection[j] = new List<Peer> { l.Mine };
                T(best).Children.Add(l.Theirs);
            }
        }
    }

    /// <summary>Lazy peers: half of them relation peers, the rest dialled at random (subject to <paramref name="room"/>).</summary>
    private static void AddLazy(World w, TartanParams p, Tartan me, int v, Rng rng, Func<int, int, (Peer Mine, Peer Theirs)?> link, Func<int, bool> room, bool with2Random = false)
    {
        if (with2Random)
        {
            // Δ8: lazy peers are relation peers, plus at most two random links.
            List<Peer> rel = me.Parent.Values.Concat(me.Bb).Distinct().ToList();
            rng.Shuffle(rel);
            foreach (Peer q in rel.Take(p.LazyCount - 2))
                me.Lazy.Add(q);
            for (int t = 0, added = 0; t < 20 && added < 2; t++)
            {
                int u = rng.Next(w.Hosts.Count);
                if (u != v && me.Lazy.All(x => x.RemoteId != u) && room(u) && link(v, u) is { } l)
                {
                    me.Lazy.Add(l.Mine);
                    added++;
                }
            }

            return;
        }

        List<Peer> relationPeers = me.Parent.Values.Concat(me.Bb).Concat(me.Children).Distinct().ToList();
        rng.Shuffle(relationPeers);
        foreach (Peer q in relationPeers.Take(p.LazyCount / 2))
            me.Lazy.Add(q);
        int tries = 0;
        int n = w.Hosts.Count;
        while (me.Lazy.Count < p.LazyCount && tries++ < 40)
        {
            int u = rng.Next(n);
            if (u == v || me.Lazy.Any(x => x.RemoteId == u) || !room(u))
                continue;
            if (link(v, u) is { } l)
                me.Lazy.Add(l.Mine);
        }
    }

    private static List<int> Sample(List<int> pool, int count, int exclude, Rng rng)
    {
        var result = new List<int>();
        if (pool.Count == 0)
            return result;
        for (int t = 0; t < count * 4 && result.Count < count; t++)
        {
            int u = pool[rng.Next(pool.Count)];
            if (u != exclude && !result.Contains(u))
                result.Add(u);
        }

        return result;
    }
}
