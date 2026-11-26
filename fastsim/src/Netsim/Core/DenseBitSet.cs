namespace Netsim.Core;

/// <summary>A growable bit set over small non-negative integers (content ids are dense per run).</summary>
public sealed class DenseBitSet
{
    private ulong[] _words;

    public DenseBitSet(int capacityBits = 256)
    {
        _words = new ulong[Math.Max(1, (capacityBits + 63) >> 6)];
    }

    public bool Contains(int i)
    {
        int w = i >> 6;
        return w < _words.Length && (_words[w] & (1UL << (i & 63))) != 0;
    }

    /// <summary>Sets bit <paramref name="i"/>; returns false if it was already set.</summary>
    public bool Add(int i)
    {
        int w = i >> 6;
        if (w >= _words.Length)
            Array.Resize(ref _words, Math.Max(w + 1, _words.Length * 2));
        ulong mask = 1UL << (i & 63);
        if ((_words[w] & mask) != 0)
            return false;
        _words[w] |= mask;
        return true;
    }

    public void Remove(int i)
    {
        int w = i >> 6;
        if (w < _words.Length)
            _words[w] &= ~(1UL << (i & 63));
    }

    public void Clear() => Array.Clear(_words);
}
