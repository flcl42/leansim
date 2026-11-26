using Netsim.Core;
using Netsim.Metrics;
using Netsim.Net;
using Netsim.Proto;
using Netsim.Workloads;

namespace Netsim.Protocols;

public sealed class ApMsg : Message
{
    public const byte Announce = 0;
    public const byte Request = 1;
    public const byte Object = 2;

    public ApMsg(int size, byte kind, Content obj) : base(size)
    {
        Kind = kind;
        Obj = obj;
    }

    public byte Kind { get; }

    public Content Obj { get; }
}

/// <summary>
/// Announce and pull, as leansim's proof exchange (`/leansim/proof/1`): a host holding a complete object announces it to
/// every connected peer; a peer requests it from the first announcer, keeps one request open per object, and asks another
/// announcer if the request fails; it announces only once the whole object has arrived.
/// </summary>
public sealed class AnnouncePull : Protocol, IPublisher
{
    private const int KTimeout = 1;
    private const int AnnounceBytes = 60;
    private const int RequestBytes = 60;
    private const int ResponseOverhead = 64;
    private static readonly long Timeout = 5 * Sim.Sec;

    private readonly Tracker _tracker;
    private readonly AppStats _stats;
    private readonly Dictionary<int, State> _objs = new();

    public AnnouncePull(Tracker tracker, AppStats stats)
    {
        _tracker = tracker;
        _stats = stats;
    }

    private sealed class State
    {
        public bool Have;
        public Peer? Asked;
        public long AskedAt;
        public readonly List<Peer> Announcers = new();
        public readonly HashSet<Peer> Failed = new();
    }

    private State Get(Content c) => _objs.TryGetValue(c.Id, out State? s) ? s : _objs[c.Id] = new State();

    public void Publish(Content c)
    {
        State s = Get(c);
        s.Have = true;
        _tracker.Deliver(Host.Id, c, Now);
        AnnounceToAll(c);
    }

    private void AnnounceToAll(Content c)
    {
        foreach (Peer q in Host.Peers)
        {
            var m = new ApMsg(AnnounceBytes, ApMsg.Announce, c);
            q.Send(m, StreamMode.OwnStream, 0);
            _stats.ControlTx += m.Size;
        }
    }

    public override void OnMessage(Peer from, Message msg)
    {
        var m = (ApMsg)msg;
        State s = Get(m.Obj);
        switch (m.Kind)
        {
            case ApMsg.Announce:
                _stats.ControlRx += m.Size;
                if (s.Have)
                    return;
                s.Announcers.Add(from);
                if (s.Asked == null)
                    Ask(m.Obj, s);
                break;
            case ApMsg.Request:
                _stats.ControlRx += m.Size;
                if (s.Have)
                {
                    var o = new ApMsg(m.Obj.Bytes + ResponseOverhead, ApMsg.Object, m.Obj);
                    from.Send(o, StreamMode.OwnStream, 1);
                    _stats.DataTx += o.Size;
                }

                break;
            case ApMsg.Object:
                if (s.Have)
                {
                    _stats.DuplicateRx += m.Size;
                    return;
                }

                _stats.UsefulRx += m.Size;
                s.Have = true;
                s.Asked = null;
                _tracker.Deliver(Host.Id, m.Obj, Now);
                AnnounceToAll(m.Obj);
                break;
        }
    }

    private void Ask(Content c, State s)
    {
        Peer? next = s.Announcers.FirstOrDefault(p => !s.Failed.Contains(p));
        if (next == null)
            return;
        s.Asked = next;
        s.AskedAt = Now;
        var r = new ApMsg(RequestBytes, ApMsg.Request, c);
        next.Send(r, StreamMode.OwnStream, 0);
        _stats.ControlTx += r.Size;
        SetTimer(Timeout, KTimeout, 0, (c, s, Now));
    }

    public override void OnTimer(int kind, int arg, object? obj)
    {
        (Content c, State s, long at) = ((Content, State, long))obj!;
        if (s.Have || s.Asked == null || s.AskedAt != at)
            return;
        s.Failed.Add(s.Asked);
        s.Asked = null;
        Ask(c, s);
    }
}
