using Netsim.Core;
using Netsim.Net;

namespace Netsim.Proto;

/// <summary>
/// Node-level just-in-time sender. Control messages go first and at once; data messages wait in per-peer queues and are
/// handed to the transport only while the node's uplink queue holds less than <see cref="TargetDelayNs"/> of traffic and
/// the flow has less than one message unsent, so the uplink never holds a standing queue and the decision of what to
/// send is taken as late as possible. Data is served round-robin across peers; a supplied filter can drop a queued item
/// that became useless (e.g. the receiver announced it holds it) at the moment it would be sent.
/// </summary>
public sealed class UplinkScheduler
{
    private readonly NodeHost _host;
    private readonly Dictionary<Peer, Queue<Item>> _data = new();
    private readonly LinkedList<Peer> _ring = new();
    private readonly HashSet<Peer> _waiting = new();
    private bool _timerArmed;

    public UplinkScheduler(NodeHost host, long targetDelayNs, Func<Peer, Message, bool>? stillUseful = null)
    {
        _host = host;
        TargetDelayNs = targetDelayNs;
        StillUseful = stillUseful;
    }

    public long TargetDelayNs { get; }

    public Func<Peer, Message, bool>? StillUseful { get; }

    public Func<Message, StreamMode> DataMode { get; set; } = _ => StreamMode.OwnStream;

    public long Dropped { get; private set; }

    public int Queued { get; private set; }

    private readonly record struct Item(Message Msg, int Priority);

    /// <summary>Sends a control message now, ahead of all queued data (priority 0 stream).</summary>
    public void SendControl(Peer p, Message m) => p.Out.Write(m, StreamMode.OwnStream, 0);

    public void EnqueueData(Peer p, Message m, int priority = 1)
    {
        if (!_data.TryGetValue(p, out Queue<Item>? q))
        {
            _data[p] = q = new Queue<Item>();
        }

        if (q.Count == 0)
            _ring.AddLast(p);
        q.Enqueue(new Item(m, priority));
        Queued++;
        Pump();
    }

    public int QueuedFor(Peer p) => _data.TryGetValue(p, out Queue<Item>? q) ? q.Count : 0;

    /// <summary>Hands data to the transport while the uplink has room; call from timers and writable callbacks.</summary>
    public void Pump()
    {
        long now = _host.Sim.Now;
        int guard = _ring.Count;
        while (_ring.Count > 0)
        {
            long backlog = _host.Net.UpBacklogNs(now);
            if (backlog >= TargetDelayNs)
            {
                ArmTimer(backlog - TargetDelayNs + 1);
                return;
            }

            LinkedListNode<Peer> node = _ring.First!;
            Peer p = node.Value;
            _ring.RemoveFirst();
            Queue<Item> q = _data[p];
            if (p.Out.UnsentBytes > 0 && q.Count > 0)
            {
                // The flow is still busy (cwnd or pacing): skip it this round, it will call back when writable.
                _ring.AddLast(p);
                if (_waiting.Add(p))
                    p.Out.NotifyWhenWritable(1);
                if (--guard <= 0)
                    return;
                continue;
            }

            guard = _ring.Count + 1;
            while (q.Count > 0)
            {
                Item it = q.Dequeue();
                Queued--;
                if (StillUseful != null && !StillUseful(p, it.Msg))
                {
                    Dropped++;
                    continue;
                }

                p.Out.Write(it.Msg, DataMode(it.Msg), it.Priority);
                break;
            }

            if (q.Count > 0)
                _ring.AddLast(p);
        }
    }

    public void OnWritable(Peer p)
    {
        _waiting.Remove(p);
        Pump();
    }

    public void OnTimer()
    {
        _timerArmed = false;
        Pump();
    }

    /// <summary>The owning protocol forwards its timer of this kind to <see cref="OnTimer"/>.</summary>
    public int TimerKind { get; set; } = 900;

    private void ArmTimer(long delay)
    {
        if (_timerArmed)
            return;
        _timerArmed = true;
        _host.SetTimer(delay, TimerKind, 0, null);
    }
}
