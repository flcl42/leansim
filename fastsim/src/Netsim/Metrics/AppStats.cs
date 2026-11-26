namespace Netsim.Metrics;

/// <summary>Application-level byte counters of one node, maintained by the protocol.</summary>
public sealed class AppStats
{
    /// <summary>Content bytes received for the first time.</summary>
    public long UsefulRx;

    /// <summary>Content bytes received that the node already held (or could not use).</summary>
    public long DuplicateRx;

    /// <summary>Control/metadata bytes received.</summary>
    public long ControlRx;

    public long DataTx;
    public long ControlTx;

    /// <summary>Messages dropped from send queues because they expired or the queue was full.</summary>
    public long QueueDrops;

    public AppStats Clone() => (AppStats)MemberwiseClone();
}
