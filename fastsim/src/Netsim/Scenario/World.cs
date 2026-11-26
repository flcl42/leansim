using Netsim.Core;
using Netsim.Metrics;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Scenario;

/// <summary>An Ethereum client profile: peer target and its gossipsub deviations from the defaults.</summary>
public sealed record ClientKind(string Name, double Share, int PeerTarget, Action<Protocols.GossipsubParams>? Tune = null);

/// <summary>Parameters of a simulated network. Defaults follow the dc-networking PQ Gasper Shadow study.</summary>
public sealed class WorldConfig
{
    public int Nodes = 2048;
    public ulong Seed = 1;

    /// <summary>"eth12" (12 cities, dc-networking) or "seacast5" (5 regions, SEACAST harness).</summary>
    public string GeoModel = "eth12";

    // Link classes (Mbit/s).
    public double DcUp = 1000, DcDown = 1000;
    public double StakerUp = 25, StakerDown = 50;
    public double HomeUp = 15, HomeDown = 50;

    /// <summary>Hosts with more validators than this are on datacenter links.</summary>
    public int FastAbove = 8;

    /// <summary>Share of the remaining hosts also on datacenter links.</summary>
    public double FastShareOfRest = 0.2;

    /// <summary>When set, every host is on the home links except a random share <see cref="UniformDcShare"/> (SEACAST-style networks).</summary>
    public bool UniformValidatorBlind;

    public double UniformDcShare;

    /// <summary>Multiplier on access-line loss (1 = fiber 0.05 %, cable 0.1 %, DSL 0.25 % per direction; 0 = loss-free lines).</summary>
    public double AccessLossScale = 1.0;

    public bool AccessLines = true;
    public double BackboneLossSame = 0.0001;
    public double BackboneLossCross = 0.0005;
    public double NatShare = 0.3;
    public double SlowCpuShare = 0.2;
    public double SlowCpuFactor = 3.0;
    public bool DownlinkCoDel = true;
    public long CoDelTargetNs = 10 * Sim.Ms;
    public long CoDelIntervalNs = 100 * Sim.Ms;

    /// <summary>Use a single peer target for every node (SEACAST-style d-regular-ish graphs) instead of the client mix.</summary>
    public int UniformPeerTarget;

    public List<ClientKind> Clients = DefaultClients();

    /// <summary>Skip random dialling: the protocol builds its own overlay with <see cref="World.Connect(int, int, Net.TransportConfig)"/>.</summary>
    public bool NoRandomGraph;

    /// <summary>An explicit network (e.g. leansim's): latency model, per-host city, supernode flag and validators.</summary>
    public Geo? CustomGeo;

    public int[]? CustomCity;
    public bool[]? CustomSuper;
    public int[]? CustomValidators;

    public static List<ClientKind> DefaultClients() => new()
    {
        new ClientKind("lighthouse", 0.526, 200, p =>
        {
            p.D = 5;
            p.DLow = 3;
            p.DHigh = 10;
            p.DLazy = 3;
            p.HeartbeatNs = 1 * Sim.Sec;
            p.McacheLen = 12;
            p.McacheGossip = 3;
        }),
        new ClientKind("prysm", 0.208, 70),
        new ClientKind("nimbus", 0.089, 160, p =>
        {
            p.FloodPublish = true;
            p.GossipFactor = 0.05;
            p.DOut = 3;
        }),
        new ClientKind("teku", 0.078, 100, p => p.FloodPublish = true),
        new ClientKind("lodestar", 0.028, 200, p => p.FloodPublish = true),
        new ClientKind("other", 0.070, 200),
    };
}

/// <summary>A built network: nodes with links, profiles, protocol instances and connections.</summary>
public sealed class World
{
    private World(WorldConfig cfg, Sim sim, Network net)
    {
        Config = cfg;
        Sim = sim;
        Net = net;
        Tracker = new Tracker(cfg.Nodes);
    }

    public WorldConfig Config { get; }

    public Sim Sim { get; }

    public Network Net { get; }

    public Tracker Tracker { get; }

    public List<NodeHost> Hosts { get; } = new();

    public AppStats[] Stats { get; private set; } = Array.Empty<AppStats>();

    public string[] ClientOf { get; private set; } = Array.Empty<string>();

    public List<Conn> Conns { get; } = new();

    public static World Build(WorldConfig cfg, TransportConfig transport, Func<World, int, NodeProfile, Protocol> protocolFactory)
    {
        var sim = new Sim(cfg.Seed);
        Rng rng = sim.Rng.Fork();
        (Geo geo, double[] weights) = cfg.CustomGeo != null ? (cfg.CustomGeo, new double[cfg.CustomGeo.Count]) : cfg.GeoModel switch
        {
            "eth12" => Presets.Ethereum12(),
            "seacast5" => Presets.Seacast5(),
            _ => throw new ArgumentException($"Unknown geo model {cfg.GeoModel}"),
        };

        var net = new Network(sim, geo, cfg.BackboneLossSame, cfg.BackboneLossCross);
        if (cfg.GeoModel == "seacast5")
        {
            net.PairScale = (a, b) =>
            {
                ulong h = (ulong)Math.Min(a.Id, b.Id) * 0x9E3779B97F4A7C15UL ^ (ulong)Math.Max(a.Id, b.Id) * 0xC2B2AE3D27D4EB4FUL;
                h ^= h >> 29;
                return 0.8 + 0.4 * (h % 1024) / 1024.0;
            };
        }

        var w = new World(cfg, sim, net);
        int n = cfg.Nodes;
        w.Stats = new AppStats[n];
        w.ClientOf = new string[n];
        double wsum = weights.Sum();

        for (int i = 0; i < n; i++)
        {
            NodeNet nn = net.AddNode();
            nn.City = cfg.CustomCity != null ? cfg.CustomCity[i] : Pick(rng, weights, wsum);
            int validators = cfg.CustomValidators != null ? cfg.CustomValidators[i] : SampleValidators(rng);
            ClientKind client = PickClient(rng, cfg.Clients);

            bool dc;
            if (cfg.CustomSuper != null)
                dc = cfg.CustomSuper[i];
            else if (cfg.UniformValidatorBlind)
                dc = rng.Chance(cfg.UniformDcShare);
            else
                dc = validators > cfg.FastAbove || rng.Chance(cfg.FastShareOfRest);

            var profile = new NodeProfile
            {
                Validators = validators,
                Client = client.Name,
                PeerTarget = cfg.UniformPeerTarget > 0 ? cfg.UniformPeerTarget : client.PeerTarget,
                Class = dc ? "dc" : validators > 0 ? "home-staker" : "home",
                CpuWorkers = dc ? 8 : 4,
            };

            if (dc)
            {
                nn.Access = AccessKind.Datacenter;
                nn.UpBps = cfg.DcUp * 1e6;
                nn.DownBps = cfg.DcDown * 1e6;
                nn.JitterMeanNs = 150 * Sim.Us;
            }
            else
            {
                bool staker = validators > 0 || cfg.UniformValidatorBlind;
                nn.UpBps = (staker ? cfg.StakerUp : cfg.HomeUp) * 1e6;
                nn.DownBps = (staker ? cfg.StakerDown : cfg.HomeDown) * 1e6;
                nn.Nat = rng.Chance(cfg.NatShare);
                if (cfg.AccessLines)
                {
                    double u = rng.NextDouble();
                    (AccessKind kind, double delayMs, double jitterMs, double loss) = u < 0.45
                        ? (AccessKind.Fiber, 4.0, 0.5, 0.0005)
                        : u < 0.78
                            ? (AccessKind.Cable, 8.0, 1.5, 0.001)
                            : (AccessKind.Dsl, 13.0, 2.5, 0.0025);
                    nn.Access = kind;
                    nn.AccessDelayNs = Sim.FromMs(delayMs);
                    nn.JitterMeanNs = Sim.FromMs(jitterMs) + 150 * Sim.Us;
                    nn.AccessLoss = loss * cfg.AccessLossScale;
                }
                else
                {
                    nn.Access = AccessKind.Fiber;
                }

                if (rng.Chance(cfg.SlowCpuShare))
                    profile.CpuFactor = cfg.SlowCpuFactor;
            }

            if (cfg.DownlinkCoDel)
                nn.DownCodel = new CoDel(cfg.CoDelTargetNs, cfg.CoDelIntervalNs);

            w.Stats[i] = new AppStats();
            w.ClientOf[i] = client.Name;
            Protocol proto = protocolFactory(w, i, profile);
            w.Hosts.Add(new NodeHost(i, sim, nn, profile, proto, rng.Fork()));
        }

        if (!cfg.NoRandomGraph)
            w.Connect(transport, rng);
        return w;
    }

    public static ClientKind ClientByName(WorldConfig cfg, string name) => cfg.Clients.First(c => c.Name == name);

    private static int Pick(Rng rng, double[] weights, double sum)
    {
        double u = rng.NextDouble() * sum;
        for (int i = 0; i < weights.Length; i++)
        {
            u -= weights[i];
            if (u < 0)
                return i;
        }

        return weights.Length - 1;
    }

    private static ClientKind PickClient(Rng rng, List<ClientKind> clients)
    {
        double sum = clients.Sum(c => c.Share);
        double u = rng.NextDouble() * sum;
        foreach (ClientKind c in clients)
        {
            u -= c.Share;
            if (u < 0)
                return c;
        }

        return clients[^1];
    }

    /// <summary>
    /// Validators per host, a synthetic stand-in for the mainnet crawl the Shadow study sampled (which is not public):
    /// 20 % of hosts run none, 60 % run 1–8, 20 % run a Pareto(9, 0.75) number capped at 8,000. On 2,048 hosts this gives
    /// about 295 bundles of ≤16 per 1,600 signatures and ~3 % of signatures from home stakers, against the study's 302 and 2.4 %.
    /// </summary>
    private static int SampleValidators(Rng rng)
    {
        double u = rng.NextDouble();
        if (u < 0.20)
            return 0;
        if (u < 0.797)
        {
            ReadOnlySpan<double> w = [0.35, 0.18, 0.12, 0.09, 0.08, 0.06, 0.06, 0.06];
            double x = rng.NextDouble();
            for (int k = 0; k < w.Length; k++)
            {
                x -= w[k];
                if (x < 0)
                    return k + 1;
            }

            return 8;
        }

        double pareto = 9 * Math.Pow(1 - rng.NextDouble(), -1 / 0.75);
        return (int)Math.Min(8000, pareto);
    }

    /// <summary>
    /// Random dialling up to each node's peer target, a few dials per node per round so that inbound slots are shared;
    /// NAT'd nodes accept no inbound connections; inbound cap = round(1.1 × target) + 1.
    /// </summary>
    private void Connect(TransportConfig transport, Rng rng)
    {
        int n = Hosts.Count;
        var deg = new int[n];
        var connected = new HashSet<long>();
        var acceptors = Enumerable.Range(0, n).Where(i => !Hosts[i].Net.Nat).ToArray();
        int Cap(int i) => (int)Math.Round(1.1 * Hosts[i].Profile.PeerTarget) + 1;
        int Target(int i) => Math.Min(Hosts[i].Profile.PeerTarget, n - 1);

        var order = Enumerable.Range(0, n).ToArray();
        for (int round = 0; round < 400; round++)
        {
            bool progress = false;
            rng.Shuffle(order.AsSpan());
            foreach (int i in order)
            {
                int dials = 0;
                int misses = 0;
                while (deg[i] < Target(i) && dials < 8 && misses < 30)
                {
                    int j = acceptors[rng.Next(acceptors.Length)];
                    long key = j < i ? ((long)j << 32) | (uint)i : ((long)i << 32) | (uint)j;
                    if (j == i || deg[j] >= Cap(j) || connected.Contains(key))
                    {
                        misses++;
                        continue;
                    }

                    connected.Add(key);
                    AddConnection(i, j, transport);
                    deg[i]++;
                    deg[j]++;
                    dials++;
                    progress = true;
                }
            }

            if (!progress)
                break;
        }
    }

    private readonly Dictionary<long, Conn> _byPair = new();

    /// <summary>Returns the connection between two nodes, dialling it if needed (dialer first). Null if both are behind NAT.</summary>
    public Conn? Connect(int dialer, int listener, TransportConfig transport)
    {
        long key = dialer < listener ? ((long)dialer << 32) | (uint)listener : ((long)listener << 32) | (uint)dialer;
        if (_byPair.TryGetValue(key, out Conn? c))
            return c;
        if (Hosts[listener].Net.Nat)
        {
            if (Hosts[dialer].Net.Nat)
                return null;
            (dialer, listener) = (listener, dialer);
        }

        return AddConnection(dialer, listener, transport);
    }

    public Peer PeerOf(int local, Conn c) => Hosts[local].Peers.First(p => p.Conn == c);

    public Conn AddConnection(int dialer, int listener, TransportConfig transport)
    {
        NodeHost a = Hosts[dialer];
        NodeHost b = Hosts[listener];
        var c = new Conn(Conns.Count, Net, a.Net, b.Net, a, b, transport);
        Conns.Add(c);
        _byPair[dialer < listener ? ((long)dialer << 32) | (uint)listener : ((long)listener << 32) | (uint)dialer] = c;
        Peer pa = a.AddPeer(b, c, outbound: true);
        Peer pb = b.AddPeer(a, c, outbound: false);
        a.Proto.OnPeerAdded(pa);
        b.Proto.OnPeerAdded(pb);
        return c;
    }

    public void Start()
    {
        foreach (NodeHost h in Hosts)
            h.Proto.OnStart();
    }
}
