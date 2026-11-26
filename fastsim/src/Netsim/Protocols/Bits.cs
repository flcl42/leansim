using System.Numerics;

namespace Netsim.Protocols;

/// <summary>A fixed-size bitmap over at most 8,192 indices (chunk indices, committee positions).</summary>
public sealed class Bits
{
    private readonly ulong[] _w;

    public Bits(int size)
    {
        Size = size;
        _w = new ulong[(size + 63) >> 6];
    }

    public int Size { get; }

    public int Count { get; private set; }

    public bool this[int i] => (_w[i >> 6] & (1UL << (i & 63))) != 0;

    public bool Set(int i)
    {
        ulong m = 1UL << (i & 63);
        ref ulong w = ref _w[i >> 6];
        if ((w & m) != 0)
            return false;
        w |= m;
        Count++;
        return true;
    }

    public void Clear(int i)
    {
        ulong m = 1UL << (i & 63);
        ref ulong w = ref _w[i >> 6];
        if ((w & m) == 0)
            return;
        w &= ~m;
        Count--;
    }

    public void SetAll()
    {
        for (int i = 0; i < Size; i++)
            Set(i);
    }

    /// <summary>ORs <paramref name="other"/> in; returns the number of newly set bits.</summary>
    public int Or(Bits other)
    {
        int added = 0;
        for (int k = 0; k < _w.Length; k++)
        {
            ulong fresh = other._w[k] & ~_w[k];
            if (fresh != 0)
            {
                added += BitOperations.PopCount(fresh);
                _w[k] |= fresh;
            }
        }

        Count += added;
        return added;
    }

    public Bits Clone()
    {
        var b = new Bits(Size);
        Array.Copy(_w, b._w, _w.Length);
        b.Count = Count;
        return b;
    }

    /// <summary>Indices set here and not in <paramref name="other"/>.</summary>
    public IEnumerable<int> Minus(Bits? other)
    {
        for (int k = 0; k < _w.Length; k++)
        {
            ulong x = _w[k] & ~(other == null ? 0UL : other._w[k]);
            while (x != 0)
            {
                int b = BitOperations.TrailingZeroCount(x);
                yield return (k << 6) + b;
                x &= x - 1;
            }
        }
    }

    public int CountMinus(Bits other)
    {
        int c = 0;
        for (int k = 0; k < _w.Length; k++)
            c += BitOperations.PopCount(_w[k] & ~other._w[k]);
        return c;
    }

    public int CountUnion(Bits other)
    {
        int c = 0;
        for (int k = 0; k < _w.Length; k++)
            c += BitOperations.PopCount(_w[k] | other._w[k]);
        return c;
    }

    public IEnumerable<int> Ones()
    {
        for (int k = 0; k < _w.Length; k++)
        {
            ulong x = _w[k];
            while (x != 0)
            {
                int b = BitOperations.TrailingZeroCount(x);
                yield return (k << 6) + b;
                x &= x - 1;
            }
        }
    }

    /// <summary>Bytes of a bitmap of this size on the wire.</summary>
    public static int WireBytes(int size) => (size + 7) / 8;
}
