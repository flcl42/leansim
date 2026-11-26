namespace Netsim.Net;

/// <summary>A set of disjoint half-open byte ranges [start, end), kept sorted. Small by construction.</summary>
public sealed class RangeSet
{
    private readonly List<long> _starts = new(4);
    private readonly List<long> _ends = new(4);

    public int Count => _starts.Count;

    public long TotalBytes
    {
        get
        {
            long sum = 0;
            for (int i = 0; i < _starts.Count; i++)
                sum += _ends[i] - _starts[i];
            return sum;
        }
    }

    /// <summary>Adds [start, end); returns the number of bytes that were not already present.</summary>
    public long Add(long start, long end)
    {
        if (end <= start)
            return 0;

        int i = 0;
        while (i < _starts.Count && _ends[i] < start)
            i++;

        long added = end - start;
        long newStart = start;
        long newEnd = end;
        int j = i;
        while (j < _starts.Count && _starts[j] <= end)
        {
            long overlap = Math.Min(end, _ends[j]) - Math.Max(start, _starts[j]);
            if (overlap > 0)
                added -= overlap;
            newStart = Math.Min(newStart, _starts[j]);
            newEnd = Math.Max(newEnd, _ends[j]);
            j++;
        }

        if (j > i)
        {
            _starts.RemoveRange(i, j - i);
            _ends.RemoveRange(i, j - i);
        }

        _starts.Insert(i, newStart);
        _ends.Insert(i, newEnd);
        return added;
    }

    /// <summary>True if [from, to) is fully covered.</summary>
    public bool Covers(long from, long to)
    {
        for (int i = 0; i < _starts.Count; i++)
        {
            if (_starts[i] <= from)
            {
                if (_ends[i] >= to)
                    return true;
            }
            else
            {
                return false;
            }
        }

        return false;
    }

    /// <summary>Given a contiguous prefix ending at <paramref name="delivered"/>, absorbs ranges that now touch it.</summary>
    public long AdvanceContiguous(long delivered)
    {
        while (_starts.Count > 0 && _starts[0] <= delivered)
        {
            delivered = Math.Max(delivered, _ends[0]);
            _starts.RemoveAt(0);
            _ends.RemoveAt(0);
        }

        return delivered;
    }
}
