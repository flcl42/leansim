using System.Globalization;
using System.Text.Json;
using Netsim.Core;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Protocols;
using Netsim.Scenario;

namespace Netsim;

/// <summary>Parsed <c>--key value</c> options.</summary>
public sealed class Options
{
    private readonly Dictionary<string, string> _values = new(StringComparer.OrdinalIgnoreCase);
    private readonly HashSet<string> _used = new(StringComparer.OrdinalIgnoreCase);

    public Options(IEnumerable<string> args)
    {
        string? key = null;
        foreach (string a in args)
        {
            if (a.StartsWith("--", StringComparison.Ordinal))
            {
                if (key != null)
                    _values[key] = "true";
                key = a[2..];
            }
            else if (key != null)
            {
                _values[key] = a;
                key = null;
            }
            else
            {
                throw new ArgumentException($"Unexpected argument '{a}'");
            }
        }

        if (key != null)
            _values[key] = "true";
    }

    public string Str(string key, string def)
    {
        _used.Add(key);
        return _values.TryGetValue(key, out string? v) ? v : def;
    }

    public int Int(string key, int def) => int.Parse(Str(key, def.ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);

    public double Dbl(string key, double def) => double.Parse(Str(key, def.ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);

    public bool Flag(string key) => Str(key, "false") == "true";

    public IEnumerable<string> Unused => _values.Keys.Where(k => !_used.Contains(k));

    public Dictionary<string, string> All => new(_values);
}

/// <summary>Command-line entry: <c>netsim votes|payload [--option value ...]</c>.</summary>
public static class Cli
{
    public static int Run(string[] args)
    {
        if (args.Length == 0)
        {
            Console.Error.WriteLine("usage: netsim votes [--proto gossipsub|gossipsub-default] [--nodes N] [--sigs S] [--slots K] [--seed X] [--transport tcp-shadow|tcp-linux|quic] [--loss scale] [--out file.jsonl]");
            return 1;
        }

        var o = new Options(args.Skip(1));
        int rc = args[0] switch
        {
            "votes" => RunVotes(o),
            "payload" => RunPayload(o),
            "proofs" => RunProofs(o),
            _ => throw new ArgumentException($"Unknown command {args[0]}"),
        };

        foreach (string k in o.Unused)
            Console.Error.WriteLine($"warning: unused option --{k}");
        return rc;
    }

    public static WorldConfig WorldFrom(Options o)
    {
        var wc = new WorldConfig
        {
            Nodes = o.Int("nodes", 2048),
            Seed = (ulong)o.Int("seed", 1),
            GeoModel = o.Str("geo", "eth12"),
            AccessLossScale = o.Dbl("loss", 1.0),
            StakerUp = o.Dbl("staker-up", 25),
            StakerDown = o.Dbl("staker-down", 50),
            HomeUp = o.Dbl("home-up", 15),
            HomeDown = o.Dbl("home-down", 50),
            FastShareOfRest = o.Dbl("fast-share", 0.2),
            NatShare = o.Dbl("nat", 0.3),
            SlowCpuShare = o.Dbl("slow-cpu", 0.2),
            DownlinkCoDel = !o.Flag("no-codel"),
            UniformPeerTarget = o.Int("peers", 0),
        };
        return wc;
    }

    public static TransportConfig TransportFrom(Options o, string def)
    {
        string t = o.Str("transport", def);
        int window = o.Int("window-kb", 256) * 1024;
        TransportConfig cfg = t switch
        {
            "tcp-shadow" => TransportConfig.TcpShadow(),
            "tcp-linux" => TransportConfig.TcpLinux(),
            "quic" => TransportConfig.Quic(),
            _ => throw new ArgumentException($"Unknown transport {t}"),
        };
        cfg.WindowBytes = window;
        cfg.SendBufferBytes = o.Int("sndbuf-kb", 4096) * 1024;
        if (o.Flag("no-ssai"))
            cfg.SlowStartAfterIdle = false;
        cfg.LossTolerant = o.Str("cc", "cubic") == "bbr";
        cfg.InitialCwndPackets = o.Int("init-cwnd", cfg.InitialCwndPackets);
        return cfg;
    }

    public static string FormatTartan(TartanStats t)
    {
        double nonDuty = t.FirstNonDuty + t.DupNonDuty;
        double duty = t.FirstDuty + t.DupDuty;
        long first = Math.Max(1, t.FirstDuty + t.FirstNonDuty);
        List<int> hops = t.LastHops.OrderBy(x => x).ToList();
        string P(double q) => hops.Count == 0 ? "-" : hops[Math.Min(hops.Count - 1, (int)(q * hops.Count))].ToString(CultureInfo.InvariantCulture);
        return string.Format(CultureInfo.InvariantCulture,
            "tartan: copies non-duty {0:F3} duty {1:F3} | arrival push {2:P1} backbone {3:P1} nack {4:P1} pull {5:P1} | nacks {6} pulls {7} pull-timeouts {8} dropped-at-send {9} | last-piece hops p50 {10} p90 {11} max {12}",
            nonDuty / Math.Max(1, t.FirstNonDuty), duty / Math.Max(1, t.FirstDuty),
            t.ByPush / (double)first, t.ByBackbone / (double)first, t.ByNack / (double)first, t.ByPull / (double)first,
            t.Nacks, t.Pulls, t.PullTimeouts, t.Dropped, P(0.5), P(0.9), hops.Count == 0 ? "-" : hops[^1].ToString(CultureInfo.InvariantCulture));
    }

    /// <summary>
    /// Network presets for payload runs. "seacast-home" / "seacast-dcb20" reproduce the SEACAST study's networks
    /// (5 regions, 16 connections, every node 50 up / 100 down, or a fifth of nodes and the builder at 1 Gbit/s, no random
    /// loss, CoDel 5 ms); "eth12" is the PQ Gasper study's network.
    /// </summary>
    public static WorldConfig PayloadWorld(Options o, out string builder)
    {
        string net = o.Str("net", "seacast-home");
        WorldConfig wc;
        if (net.StartsWith("seacast", StringComparison.Ordinal))
        {
            double up = o.Dbl("home-up", 50);
            wc = new WorldConfig
            {
                Nodes = o.Int("nodes", 500),
                Seed = (ulong)o.Int("seed", 7),
                GeoModel = "seacast5",
                UniformValidatorBlind = true,
                UniformDcShare = net == "seacast-dcb20" || net == "seacast-dc20" ? 0.2 : 0.0,
                StakerUp = up,
                StakerDown = o.Dbl("home-down", 2 * up),
                AccessLines = false,
                NatShare = 0,
                SlowCpuShare = 0,
                BackboneLossSame = 0,
                BackboneLossCross = 0,
                UniformPeerTarget = o.Int("peers", 16),
                CoDelTargetNs = 5 * Sim.Ms,
                DownlinkCoDel = !o.Flag("no-codel"),
            };
            builder = o.Str("builder", net == "seacast-dcb20" ? "dc" : "home");
        }
        else
        {
            wc = WorldFrom(o);
            builder = o.Str("builder", "dc");
        }

        return wc;
    }

    private static int RunPayload(Options o)
    {
        WorldConfig wc = PayloadWorld(o, out string builder);
        string proto = o.Str("proto", "gossipsub-whole");
        var pc = new Workloads.PayloadWorkloadConfig
        {
            PayloadBytes = o.Int("payload-kb", 1024) * 1024,
            Count = o.Int("count", 6),
            IntervalNs = Sim.FromSec(o.Dbl("interval", 12)),
            WarmupNs = Sim.FromSec(o.Dbl("warmup", 10)),
            Source = builder,
        };

        TransportConfig transport;
        Func<World, int, NodeProfile, Protocol> factory;
        Action<World>? meshSetup = null;
        TartanStats? tartanStats = null;
        switch (proto)
        {
            case "gossipsub-whole":
            case "gossipsub-chunked":
            {
                transport = TransportFrom(o, "quic");
                int chunks = proto == "gossipsub-chunked" ? o.Int("chunks", 64) : 0;
                pc.Pieces = chunks > 0 ? chunks : 1;
                bool idontwant = !o.Flag("no-idontwant");
                factory = (w, i, profile) => new Gossipsub(
                    new GossipsubParams { IDontWant = idontwant, PublishChunks = chunks, VerifyPerPieceNs = 0 }, w.Tracker, w.Stats[i]);
                break;
            }

            case "waggle":
            {
                transport = TransportFrom(o, "quic");
                var wp = new WaggleParams { Chunks = o.Int("chunks", 64), PushPeers = o.Int("push", 2) };
                factory = (w, i, profile) => new Waggle(wp, w.Tracker, w.Stats[i]);
                break;
            }

            case "tartan":
            {
                transport = TransportFrom(o, "quic");
                wc.NoRandomGraph = true;
                TartanParams tp = TartanParams.Objects();
                tp.K = o.Int("k", 8);
                tp.Omega = o.Dbl("omega", 1.0 / 8);
                tp.LatencyAware = !o.Flag("random-parents");
                tp.Repush = o.Flag("repush");
                tp.TLazy = Sim.FromMs(o.Dbl("tlazy-ms", tp.TLazy / 1e6));
                tp.TLagMax = Sim.FromMs(o.Dbl("tlagmax-ms", tp.TLagMax / 1e6));
                tp.TauH = Sim.FromMs(o.Dbl("tauh-ms", tp.TauH / 1e6));
                if (o.Int("round", 1) >= 2)
                    tp.WithRound2();
                if (o.Int("round", 1) >= 3)
                {
                    tp.Grants = true;
                    tp.Prune = true;
                }

                if (o.Int("round", 1) >= 4)
                {
                    tp.Headroom = true;
                    tp.Partners = tp.Coded && !o.Flag("no-partners");
                }

                tp.RhoDown = o.Dbl("rho-down", tp.RhoDown);
                tp.ConnMax = o.Int("conn-max", 16);
                tartanStats = new TartanStats();
                TartanStats ts = tartanStats;
                factory = (w, i, profile) => new Tartan(tp, w.Tracker, w.Stats[i], ts);
                int kData = (int)Math.Ceiling(pc.PayloadBytes / 16384.0);
                double chunk = pc.CompressedBytes / (double)kData + tp.ChunkHeaderBytes;
                double perStripe = (kData + Math.Ceiling(kData * tp.Omega)) / tp.K * chunk;
                TransportConfig tt = transport;
                meshSetup = w => TartanOverlay.Build(w, tp, perStripe, tt, w.Sim.Rng.Fork());
                break;
            }

            case "ecbroadcast":
            {
                transport = TransportFrom(o, "quic");
                var ep = new EcBroadcastParams { ForwardMultiplier = o.Int("multiplier", 4) };
                factory = (w, i, profile) => new EcBroadcast(ep, w.Tracker, w.Stats[i]);
                break;
            }

            case "seacast":
            {
                transport = TransportFrom(o, "quic");
                var sp = new SeacastParams { K = o.Int("k", Math.Max(1, (int)Math.Ceiling(pc.PayloadBytes / 16384.0))) };
                factory = (w, i, profile) => new Seacast(sp, w.Tracker, w.Stats[i]);
                meshSetup = w => MeshBuilder.Build(w, h => ((Seacast)h.Proto).Mesh, 8, 12, w.Sim.Rng.Fork());
                break;
            }

            default:
                throw new ArgumentException($"Unknown protocol {proto}");
        }

        string label = o.Str("label", "");
        string? outFile = o.Str("out", "") is { Length: > 0 } f ? f : null;
        PayloadRunResult r = PayloadExperiment.Run(wc, transport, pc, proto, factory, label, o.All, setup: meshSetup);
        if (tartanStats != null)
            r.Params["tartan"] = FormatTartan(tartanStats);
        Console.WriteLine(PayloadExperiment.Format(r));
        if (tartanStats != null)
            Console.WriteLine("  " + r.Params["tartan"]);
        if (outFile != null)
            File.AppendAllText(outFile, PayloadExperiment.ToJson(r) + Environment.NewLine);
        return 0;
    }

    /// <summary>
    /// leansim's committee-proof scenario. Strategies: announce_pull, gossipsub (whole proof), pieces (64 signed pieces on
    /// gossipsub), waggle (64 pieces, signature only while the peer may lack it), seacast, tartan.
    /// </summary>
    private static int RunProofs(Options o)
    {
        string dir = o.Str("leansim", "..");
        int seed = o.Int("seed", 42);
        int copies = o.Int("copies", 4);
        int proofBytes = o.Int("proof-bytes", 200_000);
        int signature = o.Int("signature-bytes", 2_400);
        string strategy = o.Str("strategy", "gossipsub");
        WorldConfig wc = ProofExperiment.LeansimNetwork(dir, seed, out _);
        TransportConfig transport = TransportFrom(o, "quic");
        string? mesh = null;
        int pieces = 1;
        Action<World>? setup = null;
        Func<World, int, NodeProfile, Protocol> factory;
        switch (strategy)
        {
            case "announce_pull":
                factory = (w, i, p) => new AnnouncePull(w.Tracker, w.Stats[i]);
                break;
            case "gossipsub":
            case "pieces":
            {
                int[] m = o.Str("mesh", strategy == "pieces" ? "3,4,6" : "4,8,12").Split(',').Select(int.Parse).ToArray();
                mesh = $"{m[0]}/{m[1]}/{m[2]}";
                int chunks = strategy == "pieces" ? o.Int("chunks", 64) : 0;
                pieces = Math.Max(1, chunks);
                factory = (w, i, p) => new Gossipsub(new GossipsubParams
                {
                    DLow = m[0],
                    D = m[1],
                    DHigh = m[2],
                    HeartbeatNs = 300 * Sim.Ms,
                    IDontWantThreshold = 1000,
                    VerifyPerPieceNs = 0,
                    PublishChunks = chunks,
                    ChunkOverheadBytes = 192 + signature,
                }, w.Tracker, w.Stats[i]);
                break;
            }

            case "waggle":
            {
                var wp = new WaggleParams { Chunks = o.Int("chunks", 64), ChunkOverheadBytes = 192 + 16, RootSignatureBytes = signature };
                factory = (w, i, p) => new Waggle(wp, w.Tracker, w.Stats[i]);
                break;
            }

            case "seacast":
            {
                var sp = new SeacastParams { K = (int)Math.Ceiling(proofBytes / 16384.0), RootSignatureBytes = signature };
                factory = (w, i, p) => new Seacast(sp, w.Tracker, w.Stats[i]);
                setup = w => MeshBuilder.Build(w, h => ((Seacast)h.Proto).Mesh, 8, 12, w.Sim.Rng.Fork());
                break;
            }

            case "tartan":
            {
                wc.NoRandomGraph = true;
                TartanParams tp = TartanParams.Objects().WithRound2();
                tp.Grants = true;
                tp.Prune = true;
                tp.Headroom = true;
                tp.Partners = !o.Flag("no-partners");
                tp.K = o.Int("k", 8);
                tp.CompressionRatio = 1.0;
                tp.RootSignatureBytes = signature;
                tp.ConnMax = o.Int("conn-max", 34);
                var ts = new TartanStats();
                factory = (w, i, p) => new Tartan(tp, w.Tracker, w.Stats[i], ts);
                int kData = (int)Math.Ceiling(proofBytes / 16384.0);
                int parity = Math.Max((int)Math.Ceiling(tp.Omega * kData), (int)Math.Ceiling(kData / (double)(tp.K - 1)));
                double perStripe = (kData + parity) / (double)tp.K * (proofBytes / (double)kData + tp.ChunkHeaderBytes);
                setup = w => TartanOverlay.Build(w, tp, perStripe, transport, w.Sim.Rng.Fork());
                break;
            }

            default:
                throw new ArgumentException($"Unknown strategy {strategy}");
        }

        ProofRow r = ProofExperiment.Run(wc, transport, strategy, copies, proofBytes, pieces, factory, setup, mesh, o.All);
        string line = JsonSerializer.Serialize(r, new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
            NumberHandling = System.Text.Json.Serialization.JsonNumberHandling.AllowNamedFloatingPointLiterals,
        });
        Console.WriteLine(line);
        string? outFile = o.Str("out", "") is { Length: > 0 } f ? f : null;
        if (outFile != null)
            File.AppendAllText(outFile, line + Environment.NewLine);
        return 0;
    }

    private static int RunVotes(Options o)
    {
        WorldConfig wc = WorldFrom(o);
        string proto = o.Str("proto", "gossipsub");
        var vc = new Workloads.VoteWorkloadConfig
        {
            SignaturesPerSlot = o.Int("sigs", 1600),
            SignatureBytes = o.Int("sig-bytes", 2404),
            BundleMax = o.Int("bundle", 16),
            Slots = o.Int("slots", 10),
            WarmupNs = Sim.FromSec(o.Dbl("warmup", 30)),
        };

        TransportConfig transport;
        Func<World, int, NodeProfile, Protocol> factory;
        Action<World>? setup = null;
        TartanStats? tartanStats = null;
        switch (proto)
        {
            case "gossipsub":
            case "gossipsub-default":
            {
                transport = TransportFrom(o, "tcp-shadow");
                bool mix = proto == "gossipsub";
                bool idontwant = !o.Flag("no-idontwant");
                factory = (w, i, profile) =>
                {
                    var p = new GossipsubParams { IDontWant = idontwant };
                    if (mix)
                        World.ClientByName(w.Config, profile.Client).Tune?.Invoke(p);
                    return new Gossipsub(p, w.Tracker, w.Stats[i]);
                };
                break;
            }

            case "gossipsub-d4home":
            {
                transport = TransportFrom(o, "tcp-shadow");
                factory = (w, i, profile) =>
                {
                    var p = new GossipsubParams();
                    World.ClientByName(w.Config, profile.Client).Tune?.Invoke(p);
                    if (profile.IsHome)
                    {
                        p.D = 4;
                        p.DLow = 3;
                        p.DHigh = Math.Min(p.DHigh, 8);
                    }

                    return new Gossipsub(p, w.Tracker, w.Stats[i]);
                };
                break;
            }

            case "gossipsub-leaf":
            {
                // Two-tier mesh (dc-networking superseded/gossip-2000-improvements.md): datacenter nodes form the core
                // (D 8, D_high 16, 3 s forward queues); home nodes are leaves that graft only core peers, keep a small
                // mesh, never forward, and repair through IHAVE/IWANT.
                transport = TransportFrom(o, "tcp-shadow");
                int leafD = o.Int("leaf-d", 2);
                factory = (w, i, profile) =>
                {
                    var p = new GossipsubParams();
                    if (profile.IsHome)
                    {
                        p.NoForward = true;
                        p.D = leafD;
                        p.DLow = Math.Max(1, leafD - 1);
                        p.DHigh = leafD + 1;
                        p.GraftFilter = q => !q.Remote.Profile.IsHome;
                    }
                    else
                    {
                        p.DHigh = 16;
                        p.ForwardQueueNs = 3 * Sim.Sec;
                        p.GraftFilter = q => !q.Remote.Profile.IsHome;
                    }

                    return new Gossipsub(p, w.Tracker, w.Stats[i]);
                };
                break;
            }

            case "tartan":
            {
                transport = TransportFrom(o, "quic");
                wc.NoRandomGraph = true;
                TartanParams tp = TartanParams.Votes();
                tp.K = o.Int("k", 16);

                // design-r1 §2.9 static-half elision with a warm cache: a vote travels as its 1,219 B bottom half.
                tp.VoteBytes = o.Int("vote-bytes", tp.VoteBytes);
                tp.LatencyAware = !o.Flag("random-parents");
                tp.Repush = o.Flag("repush");
                tp.TLazy = Sim.FromMs(o.Dbl("tlazy-ms", tp.TLazy / 1e6));
                tp.TLagMax = Sim.FromMs(o.Dbl("tlagmax-ms", tp.TLagMax / 1e6));
                if (o.Int("round", 1) >= 2)
                    tp.WithRound2();
                if (o.Int("round", 1) >= 3)
                {
                    tp.Grants = true;
                    tp.Prune = true;
                }

                if (o.Int("round", 1) >= 4)
                {
                    tp.Headroom = true;
                    tp.Partners = tp.Coded && !o.Flag("no-partners");
                }

                tp.RhoDown = o.Dbl("rho-down", tp.RhoDown);
                tp.ConnMax = o.Int("conn-max", 0);
                tartanStats = new TartanStats();
                TartanStats ts = tartanStats;
                factory = (w, i, profile) => new Tartan(tp, w.Tracker, w.Stats[i], ts);
                double perStripe = vc.SignaturesPerSlot * (double)tp.VoteBytes / tp.K;
                TransportConfig tt = transport;
                setup = w => TartanOverlay.Build(w, tp, perStripe, tt, w.Sim.Rng.Fork());
                break;
            }

            case "waggle-votes":
            {
                transport = TransportFrom(o, "tcp-shadow");
                var wp = new WaggleVotesParams { PushFactor = o.Int("push", 8) };
                factory = (w, i, profile) => new WaggleVotes(wp, w.Tracker, w.Stats[i]);
                break;
            }

            default:
                throw new ArgumentException($"Unknown protocol {proto}");
        }

        string label = o.Str("label", "");
        Dictionary<string, string> all = o.All;
        string? outFile = o.Str("out", "") is { Length: > 0 } f ? f : null;
        VoteRunResult r = VoteExperiment.Run(wc, transport, vc, proto, factory, label: label, parameters: all, setup: setup);
        if (tartanStats != null)
            r.Params["tartan"] = FormatTartan(tartanStats);
        Console.WriteLine(VoteExperiment.Format(r));
        if (tartanStats != null)
            Console.WriteLine("  " + r.Params["tartan"]);
        if (outFile != null)
            File.AppendAllText(outFile, VoteExperiment.ToJson(r) + Environment.NewLine);
        return 0;
    }
}
