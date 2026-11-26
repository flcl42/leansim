namespace Netsim.Workloads;

/// <summary>
/// One publishable unit: a bundle of vote signatures or a large object such as an execution payload.
/// Protocols disseminate it; the <see cref="Tracker"/> records who holds it when.
/// </summary>
public sealed class Content
{
    public int Id;

    /// <summary>Publishing node.</summary>
    public int Origin;

    /// <summary>Application bytes of the object (compressed size for payloads; signatures plus data for bundles).</summary>
    public int Bytes;

    public int Slot;

    /// <summary>The completion set it belongs to (e.g. one subnet-slot of votes, or one payload).</summary>
    public int Set;

    /// <summary>Number of signatures it carries (votes); 1 for payloads.</summary>
    public int Pieces = 1;

    public long PublishTime;

    /// <summary>Gossip topic or object type index, used to keep traffic classes apart.</summary>
    public int Topic;

    /// <summary>For a chunk created by a protocol, the object it belongs to.</summary>
    public Content? Parent;

    /// <summary>For a chunk, its index within the parent.</summary>
    public int Index;
}

/// <summary>A set of contents that together make one completion target, e.g. all votes of a subnet in one slot.</summary>
public sealed class ContentSet
{
    public int Id;
    public string Name = "";
    public int Slot;
    public int TotalPieces;
    public int ContentCount;
    public long Start;
    public long Deadline;

    /// <summary>Nodes that must complete the set (null: every node).</summary>
    public HashSet<int>? Members;

    /// <summary>Per node: pieces held.</summary>
    public int[] Held = Array.Empty<int>();

    /// <summary>Per node: time the set completed, or -1.</summary>
    public long[] CompletedAt = Array.Empty<long>();

    /// <summary>Per node: time of the first content arrival, or -1.</summary>
    public long[] FirstAt = Array.Empty<long>();
}

/// <summary>Records content arrivals per node and derives set completion times.</summary>
public sealed class Tracker
{
    private readonly int _nodes;
    private readonly Dictionary<int, ContentSet> _sets = new();
    private readonly Core.DenseBitSet[] _held;

    public Tracker(int nodes)
    {
        _nodes = nodes;
        _held = new Core.DenseBitSet[nodes];
        for (int i = 0; i < nodes; i++)
            _held[i] = new Core.DenseBitSet();
    }

    public IReadOnlyDictionary<int, ContentSet> Sets => _sets;

    private int _nextId = 1;

    /// <summary>Allocates a dense, run-unique content id.</summary>
    public int NextId() => _nextId++;

    public long Deliveries { get; private set; }

    public long DuplicateDeliveries { get; private set; }

    public ContentSet AddSet(int id, string name, int slot, long start, long deadline)
    {
        var s = new ContentSet
        {
            Id = id,
            Name = name,
            Slot = slot,
            Start = start,
            Deadline = deadline,
            Held = new int[_nodes],
            CompletedAt = Enumerable.Repeat(-1L, _nodes).ToArray(),
            FirstAt = Enumerable.Repeat(-1L, _nodes).ToArray(),
        };
        _sets[id] = s;
        return s;
    }

    public void Register(Content c)
    {
        ContentSet s = _sets[c.Set];
        s.TotalPieces += c.Pieces;
        s.ContentCount++;
    }

    public bool Holds(int node, Content c) => _held[node].Contains(c.Id);

    /// <summary>Records that <paramref name="node"/> now holds <paramref name="c"/>; returns false if it already did.</summary>
    public bool Deliver(int node, Content c, long time)
    {
        if (!_held[node].Add(c.Id))
        {
            DuplicateDeliveries++;
            return false;
        }

        Deliveries++;
        ContentSet s = _sets[c.Set];
        if (s.FirstAt[node] < 0)
            s.FirstAt[node] = time;
        s.Held[node] += c.Pieces;
        if (s.Held[node] >= s.TotalPieces && s.CompletedAt[node] < 0)
            s.CompletedAt[node] = time;
        return true;
    }
}
