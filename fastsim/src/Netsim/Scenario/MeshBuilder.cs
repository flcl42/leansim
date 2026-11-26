using Netsim.Core;
using Netsim.Proto;

namespace Netsim.Scenario;

/// <summary>
/// Builds a static symmetric mesh over the connection graph, standing in for a converged gossipsub mesh: every node
/// grafts random peers until it has <c>d</c> mesh peers, never pushing a peer past <c>dHigh</c>.
/// </summary>
public static class MeshBuilder
{
    public static void Build(World world, Func<NodeHost, List<Peer>> meshOf, int d, int dHigh, Rng rng)
    {
        var order = world.Hosts.ToArray();
        rng.Shuffle(order.AsSpan());
        foreach (NodeHost h in order)
        {
            List<Peer> mine = meshOf(h);
            var cands = h.Peers.Where(p => !mine.Contains(p)).ToList();
            rng.Shuffle(cands);
            foreach (Peer p in cands)
            {
                if (mine.Count >= d)
                    break;
                List<Peer> theirs = meshOf(p.Remote);
                if (theirs.Count >= dHigh)
                    continue;
                Peer back = p.Remote.Peers.First(x => x.Conn == p.Conn);
                mine.Add(p);
                theirs.Add(back);
            }
        }
    }
}
