namespace Netsim.Core;

/// <summary>Receives events scheduled on the simulator.</summary>
public interface IEventTarget
{
    void OnEvent(ref Event e);
}

/// <summary>
/// One scheduled event. The integer and long fields are interpreted by the target according to <see cref="Kind"/>;
/// keeping them inline avoids an allocation per packet.
/// </summary>
public struct Event
{
    public long Time;
    public long Seq;
    public IEventTarget Target;
    public object? Obj;
    public int Kind;
    public int A;
    public int B;
    public int C;
    public int D;
    public long L;
    public long L2;
}

/// <summary>4-ary min-heap ordered by (time, insertion sequence), so equal-time events run in FIFO order.</summary>
public sealed class EventQueue
{
    private Event[] _heap = new Event[1 << 16];
    private int _count;

    public int Count => _count;

    public ref readonly Event Peek() => ref _heap[0];

    public void Push(in Event e)
    {
        if (_count == _heap.Length)
            Array.Resize(ref _heap, _heap.Length * 2);

        int i = _count++;
        Event[] heap = _heap;
        while (i > 0)
        {
            int parent = (i - 1) >> 2;
            if (!Less(in e, in heap[parent]))
                break;
            heap[i] = heap[parent];
            i = parent;
        }

        heap[i] = e;
    }

    public Event Pop()
    {
        Event[] heap = _heap;
        Event top = heap[0];
        int count = --_count;
        if (count > 0)
        {
            Event last = heap[count];
            int i = 0;
            while (true)
            {
                int child = (i << 2) + 1;
                if (child >= count)
                    break;
                int best = child;
                int end = Math.Min(child + 4, count);
                for (int j = child + 1; j < end; j++)
                {
                    if (Less(in heap[j], in heap[best]))
                        best = j;
                }

                if (!Less(in heap[best], in last))
                    break;
                heap[i] = heap[best];
                i = best;
            }

            heap[i] = last;
        }

        heap[count] = default;
        return top;
    }

    private static bool Less(in Event a, in Event b) => a.Time < b.Time || (a.Time == b.Time && a.Seq < b.Seq);
}
