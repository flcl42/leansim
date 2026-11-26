using Netsim.Net;

namespace Netsim.Proto;

/// <summary>
/// Application-level send queue of one peer connection, as in rust-libp2p's gossipsub handler: a priority lane and a
/// normal lane, each entry with an expiry. Entries move into the transport only while its send buffer has room, so
/// queued entries can still be cancelled (e.g. by IDONTWANT) or expire.
/// </summary>
public sealed class PeerQueue
{
    private readonly LinkedList<Entry> _priority = new();
    private readonly LinkedList<Entry> _normal = new();
    private readonly Peer _peer;
    private bool _waiting;

    public PeerQueue(Peer peer, int maxEntries = 5000, Metrics.AppStats? stats = null)
    {
        _peer = peer;
        MaxEntries = maxEntries;
        _stats = stats;
    }

    private readonly Metrics.AppStats? _stats;

    public int MaxEntries { get; }

    /// <summary>Entries whose key this returns true for are dropped when they reach the head (lazy cancellation).</summary>
    public Func<int, bool>? IsCancelled { get; set; }

    public int Count => _priority.Count + _normal.Count;

    public long QueuedBytes { get; private set; }

    public long Expired { get; private set; }

    public long DroppedFull { get; private set; }

    public long Cancelled { get; private set; }

    public readonly struct Entry
    {
        public Entry(Message msg, long expiresAt, int key, StreamMode mode, int streamPriority)
        {
            Msg = msg;
            ExpiresAt = expiresAt;
            Key = key;
            Mode = mode;
            StreamPriority = streamPriority;
        }

        public Message Msg { get; }

        public long ExpiresAt { get; }

        /// <summary>Identifier used by <see cref="CancelKey"/>; -1 for none.</summary>
        public int Key { get; }

        public StreamMode Mode { get; }

        public int StreamPriority { get; }
    }

    /// <summary>Enqueues a message; returns false if the lane is full and it was dropped.</summary>
    public bool Enqueue(Message msg, bool priority, long expiresAt, int key = -1, StreamMode mode = StreamMode.Ordered, int streamPriority = 1)
    {
        if (Count >= MaxEntries)
        {
            DroppedFull++;
            if (_stats != null)
                _stats.QueueDrops++;
            return false;
        }

        (priority ? _priority : _normal).AddLast(new Entry(msg, expiresAt, key, mode, streamPriority));
        QueuedBytes += msg.Size;
        Pump();
        return true;
    }

    /// <summary>Removes queued normal-lane entries with <paramref name="key"/>; returns how many were removed.</summary>
    public int CancelKey(int key)
    {
        int removed = 0;
        LinkedListNode<Entry>? node = _normal.First;
        while (node != null)
        {
            LinkedListNode<Entry>? next = node.Next;
            if (node.Value.Key == key)
            {
                QueuedBytes -= node.Value.Msg.Size;
                _normal.Remove(node);
                removed++;
            }

            node = next;
        }

        Cancelled += removed;
        return removed;
    }

    public bool ContainsKey(int key)
    {
        foreach (Entry e in _normal)
        {
            if (e.Key == key)
                return true;
        }

        return false;
    }

    /// <summary>Moves entries into the transport while it accepts them.</summary>
    public void Pump()
    {
        Flow flow = _peer.Out;
        if (flow.Conn.Closed)
            return;
        long now = _peer.Local.Sim.Now;
        while (Count > 0)
        {
            if (!flow.CanWrite)
            {
                if (!_waiting)
                {
                    _waiting = true;
                    flow.NotifyWhenWritable();
                }

                return;
            }

            LinkedList<Entry> lane = _priority.Count > 0 ? _priority : _normal;
            Entry e = lane.First!.Value;
            lane.RemoveFirst();
            QueuedBytes -= e.Msg.Size;
            if (e.ExpiresAt < now)
            {
                Expired++;
                if (_stats != null)
                    _stats.QueueDrops++;
                continue;
            }

            if (e.Key >= 0 && IsCancelled != null && IsCancelled(e.Key))
            {
                Cancelled++;
                continue;
            }

            flow.Write(e.Msg, e.Mode, e.StreamPriority);
        }
    }

    /// <summary>Called by the protocol from <see cref="Protocol.OnWritable"/>.</summary>
    public void OnWritable()
    {
        _waiting = false;
        Pump();
    }
}
