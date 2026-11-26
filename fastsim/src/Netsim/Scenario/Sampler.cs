using Netsim.Metrics;
using Netsim.Workloads;

namespace Netsim.Scenario;

/// <summary>Per-node counters captured at one instant.</summary>
public struct NodeSnap
{
    public long Up;
    public long Down;
    public long UsefulRx;
    public long DuplicateRx;
    public long ControlRx;
    public long DataTx;
    public long ControlTx;
    public long QueueDrops;
}

/// <summary>Captures every node's counters at named instants, and each set's per-node holdings at its deadline.</summary>
public sealed class Sampler
{
    private readonly World _world;
    private readonly Dictionary<(int Slot, string Label), NodeSnap[]> _snaps = new();
    private readonly Dictionary<int, int[]> _heldAtDeadline = new();

    public Sampler(World world)
    {
        _world = world;
    }

    public void SnapAt(Driver driver, long time, int slot, string label)
        => driver.At(time, () => _snaps[(slot, label)] = Capture());

    public void HoldingsAtDeadline(Driver driver, ContentSet set)
        => driver.At(set.Deadline, () => _heldAtDeadline[set.Id] = (int[])set.Held.Clone());

    public NodeSnap[]? Get(int slot, string label) => _snaps.TryGetValue((slot, label), out NodeSnap[]? s) ? s : null;

    public int[]? HeldAtDeadline(int set) => _heldAtDeadline.TryGetValue(set, out int[]? h) ? h : null;

    private NodeSnap[] Capture()
    {
        var snaps = new NodeSnap[_world.Hosts.Count];
        for (int i = 0; i < snaps.Length; i++)
        {
            var link = _world.Hosts[i].Net.Stats;
            AppStats app = _world.Stats[i];
            snaps[i] = new NodeSnap
            {
                Up = link.BytesUp,
                Down = link.BytesDown,
                UsefulRx = app.UsefulRx,
                DuplicateRx = app.DuplicateRx,
                ControlRx = app.ControlRx,
                DataTx = app.DataTx,
                ControlTx = app.ControlTx,
                QueueDrops = app.QueueDrops,
            };
        }

        return snaps;
    }
}
