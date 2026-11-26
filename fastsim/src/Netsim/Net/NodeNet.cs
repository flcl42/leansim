using Netsim.Core;

namespace Netsim.Net;

public enum AccessKind : byte
{
    Datacenter,
    Fiber,
    Cable,
    Dsl,
}

/// <summary>Byte and packet counters of one node's access link.</summary>
public sealed class LinkStats
{
    public long BytesUp;
    public long BytesDown;
    public long PacketsUp;
    public long PacketsDown;
    public long AckBytesUp;
    public long AckBytesDown;
    public long RetransmitBytesUp;
    public long DropsUpQueue;
    public long DropsDownQueue;
    public long LostOnPath;

    /// <summary>Time-weighted sum of uplink queueing delay seen by packets, for mean queueing delay.</summary>
    public long UpQueueDelaySum;

    public long DownQueueDelaySum;

    public void Reset()
    {
        BytesUp = BytesDown = PacketsUp = PacketsDown = AckBytesUp = AckBytesDown = RetransmitBytesUp = 0;
        DropsUpQueue = DropsDownQueue = LostOnPath = 0;
        UpQueueDelaySum = DownQueueDelaySum = 0;
    }
}

/// <summary>
/// The access link of one node: a FIFO uplink and a FIFO downlink, each a single server at the link rate.
/// The downlink can run CoDel (RFC 8289) on the sojourn time a packet will see; the uplink is a plain FIFO with an
/// optional tail-drop bound on queueing delay. Loss on the access line is applied per packet and direction.
/// </summary>
public sealed class NodeNet : IEventTarget
{
    public const int KArrive = 1;

    private readonly Network _net;

    public NodeNet(Network net, int id)
    {
        _net = net;
        Id = id;
    }

    public int Id { get; }

    public int City;
    public AccessKind Access;
    public bool Nat;

    /// <summary>Uplink rate in bit/s.</summary>
    public double UpBps;

    /// <summary>Downlink rate in bit/s.</summary>
    public double DownBps;

    /// <summary>One-way delay added by the access line.</summary>
    public long AccessDelayNs;

    /// <summary>Per-packet loss probability on the access line, per direction.</summary>
    public double AccessLoss;

    /// <summary>Mean of the exponential per-packet jitter added on this node's access line.</summary>
    public long JitterMeanNs;

    public long UpBusyUntil;
    public long DownBusyUntil;

    /// <summary>Tail drop when a packet would wait longer than this in the uplink queue.</summary>
    public long UpQueueLimitNs = long.MaxValue;

    /// <summary>Tail drop when a packet would wait longer than this in the downlink queue.</summary>
    public long DownQueueLimitNs = long.MaxValue;

    public CoDel? DownCodel;

    public readonly LinkStats Stats = new();

    /// <summary>Queueing delay a packet handed to the uplink now would see before its first bit is sent.</summary>
    public long UpBacklogNs(long now) => Math.Max(0, UpBusyUntil - now);

    public long UpBacklogBytes(long now) => (long)(UpBacklogNs(now) * UpBps / 8e9);

    public long TxTimeUp(int bytes) => (long)(bytes * 8e9 / UpBps);

    public long TxTimeDown(int bytes) => (long)(bytes * 8e9 / DownBps);

    public void OnEvent(ref Event e)
    {
        if (e.Kind != KArrive)
            throw new InvalidOperationException($"Unknown NodeNet event {e.Kind}");

        _net.OnArrive(this, ref e);
    }
}

/// <summary>CoDel queue management (RFC 8289), evaluated on the sojourn time a packet will see in a FIFO.</summary>
public sealed class CoDel
{
    private readonly long _target;
    private readonly long _interval;
    private long _firstAboveTime;
    private long _dropNext;
    private int _count;
    private int _lastCount;
    private bool _dropping;

    public CoDel(long targetNs, long intervalNs)
    {
        _target = targetNs;
        _interval = intervalNs;
    }

    private long ControlLaw(long t, int count) => t + (long)(_interval / Math.Sqrt(count));

    private bool OkToDrop(long now, long sojourn, long backlogBytes)
    {
        if (sojourn < _target || backlogBytes <= 1500)
        {
            _firstAboveTime = 0;
            return false;
        }

        if (_firstAboveTime == 0)
        {
            _firstAboveTime = now + _interval;
            return false;
        }

        return now >= _firstAboveTime;
    }

    /// <summary>Returns true when the packet that would wait <paramref name="sojourn"/> should be dropped.</summary>
    public bool ShouldDrop(long now, long sojourn, long backlogBytes)
    {
        bool okToDrop = OkToDrop(now, sojourn, backlogBytes);
        if (_dropping)
        {
            if (!okToDrop)
            {
                _dropping = false;
                return false;
            }

            if (now >= _dropNext)
            {
                _count++;
                _dropNext = ControlLaw(_dropNext, _count);
                return true;
            }

            return false;
        }

        if (!okToDrop)
            return false;

        _dropping = true;
        int delta = _count - _lastCount;
        _count = delta > 1 && now - _dropNext < 16 * _interval ? delta : 1;
        _lastCount = _count;
        _dropNext = ControlLaw(now, _count);
        return true;
    }
}
