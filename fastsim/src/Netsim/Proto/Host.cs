using Netsim.Core;
using Netsim.Net;

namespace Netsim.Proto;

/// <summary>A node's view of one connected peer.</summary>
public sealed class Peer
{
    internal Peer(NodeHost local, NodeHost remote, Conn conn, bool outbound)
    {
        Local = local;
        Remote = remote;
        Conn = conn;
        Outbound = outbound;
        Out = conn.From(local.Net);
        In = conn.From(remote.Net);
    }

    public NodeHost Local { get; }

    public NodeHost Remote { get; }

    public Conn Conn { get; }

    /// <summary>True when the local node dialled the connection.</summary>
    public bool Outbound { get; }

    /// <summary>Local → remote direction.</summary>
    public Flow Out { get; }

    /// <summary>Remote → local direction.</summary>
    public Flow In { get; }

    public int RemoteId => Remote.Id;

    /// <summary>Index in <see cref="NodeHost.Peers"/>.</summary>
    public int Index { get; internal set; }

    /// <summary>Protocol-specific per-peer state.</summary>
    public object? State;

    public void Send(Message msg, StreamMode mode = StreamMode.Ordered, int priority = 1) => Out.Write(msg, mode, priority);

    public override string ToString() => $"{Local.Id}->{Remote.Id}";
}

/// <summary>The protocol logic of one node. Event handlers run on the simulator thread.</summary>
public abstract class Protocol
{
    public NodeHost Host { get; internal set; } = null!;

    public Sim Sim => Host.Sim;

    public long Now => Host.Sim.Now;

    public Rng Rng => Host.Rng;

    public virtual void OnStart()
    {
    }

    public virtual void OnPeerAdded(Peer p)
    {
    }

    public abstract void OnMessage(Peer from, Message msg);

    public virtual void OnWritable(Peer p)
    {
    }

    public virtual void OnTimer(int kind, int arg, object? obj)
    {
    }

    public virtual void OnCpuDone(int kind, object? obj)
    {
    }

    protected void SetTimer(long delay, int kind, int arg = 0, object? obj = null) => Host.SetTimer(delay, kind, arg, obj);
}

/// <summary>Static facts about a node used by workloads and protocols.</summary>
public sealed class NodeProfile
{
    public int Validators;
    public string Client = "generic";
    public double CpuFactor = 1.0;
    public int CpuWorkers = 4;

    /// <summary>Target number of connections.</summary>
    public int PeerTarget = 50;

    /// <summary>Node class for reporting, e.g. "dc", "home-staker", "home".</summary>
    public string Class = "home";

    public bool IsHome => Class != "dc";
}

/// <summary>Hosts one node: its access link, connections, protocol instance, timers and CPU workers.</summary>
public sealed class NodeHost : IEndpoint, IEventTarget
{
    private const int KTimer = 30;
    private const int KCpu = 31;

    private readonly long[] _workerFree;

    public NodeHost(int id, Sim sim, NodeNet net, NodeProfile profile, Protocol proto, Rng rng)
    {
        Id = id;
        Sim = sim;
        Net = net;
        Profile = profile;
        Proto = proto;
        Rng = rng;
        proto.Host = this;
        _workerFree = new long[Math.Max(1, profile.CpuWorkers)];
    }

    public int Id { get; }

    public Sim Sim { get; }

    public NodeNet Net { get; }

    public NodeProfile Profile { get; }

    public Protocol Proto { get; }

    public Rng Rng { get; }

    public List<Peer> Peers { get; } = new();

    public bool Online { get; set; } = true;

    public Peer AddPeer(NodeHost remote, Conn conn, bool outbound)
    {
        var p = new Peer(this, remote, conn, outbound) { Index = Peers.Count };
        Peers.Add(p);
        p.Out.SenderTag = p;
        p.In.ReceiverTag = p;
        return p;
    }

    public void SetTimer(long delay, int kind, int arg, object? obj)
        => Sim.After(Math.Max(0, delay), this, KTimer, kind, arg, obj: obj);

    /// <summary>
    /// Queues CPU work of <paramref name="costNs"/> (scaled by the node's CPU factor) on the earliest free worker and calls
    /// <see cref="Protocol.OnCpuDone"/> when it completes.
    /// </summary>
    public void Cpu(long costNs, int kind, object? obj)
    {
        int best = 0;
        for (int i = 1; i < _workerFree.Length; i++)
        {
            if (_workerFree[i] < _workerFree[best])
                best = i;
        }

        long start = Math.Max(Sim.Now, _workerFree[best]);
        long done = start + (long)(costNs * Profile.CpuFactor);
        _workerFree[best] = done;
        Sim.At(done, this, KCpu, kind, obj: obj);
    }

    public void OnMessage(Flow via, Message msg)
    {
        if (!Online)
            return;
        Proto.OnMessage((Peer)via.ReceiverTag!, msg);
    }

    public void OnWritable(Flow h)
    {
        if (!Online)
            return;
        Proto.OnWritable((Peer)h.SenderTag!);
    }

    public void OnEvent(ref Event e)
    {
        if (!Online)
            return;
        switch (e.Kind)
        {
            case KTimer:
                Proto.OnTimer(e.A, e.B, e.Obj);
                break;
            case KCpu:
                Proto.OnCpuDone(e.A, e.Obj);
                break;
            default:
                throw new InvalidOperationException($"Unknown NodeHost event {e.Kind}");
        }
    }
}
