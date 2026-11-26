namespace Netsim.Core;

/// <summary>Single-threaded discrete-event kernel. Time is in nanoseconds.</summary>
public sealed class Sim
{
    public const long Us = 1_000;
    public const long Ms = 1_000_000;
    public const long Sec = 1_000_000_000;

    private readonly EventQueue _queue = new();
    private long _seq;

    public Sim(ulong seed)
    {
        Rng = new Rng(seed);
    }

    public long Now { get; private set; }

    public Rng Rng { get; }

    public long EventsProcessed { get; private set; }

    public int Pending => _queue.Count;

    /// <summary>When set, counts events per (target type, kind) and stops after <see cref="MaxEvents"/>.</summary>
    public Dictionary<(string, int), long>? Histogram { get; set; }

    public long MaxEvents { get; set; } = long.MaxValue;

    public void At(long time, IEventTarget target, int kind, int a = 0, int b = 0, int c = 0, int d = 0, long l = 0, long l2 = 0, object? obj = null)
    {
        if (time < Now)
            throw new InvalidOperationException($"Event scheduled in the past: {time} < {Now}");

        _queue.Push(new Event
        {
            Time = time,
            Seq = _seq++,
            Target = target,
            Kind = kind,
            A = a,
            B = b,
            C = c,
            D = d,
            L = l,
            L2 = l2,
            Obj = obj,
        });
    }

    public void After(long delay, IEventTarget target, int kind, int a = 0, int b = 0, int c = 0, int d = 0, long l = 0, long l2 = 0, object? obj = null)
        => At(Now + delay, target, kind, a, b, c, d, l, l2, obj);

    /// <summary>Runs every event with time &lt;= <paramref name="until"/> and leaves the clock at <paramref name="until"/>.</summary>
    public void Run(long until)
    {
        while (_queue.Count > 0 && _queue.Peek().Time <= until)
        {
            Event e = _queue.Pop();
            Now = e.Time;
            if (Histogram != null)
            {
                var key = (e.Target.GetType().Name, e.Kind);
                Histogram[key] = Histogram.GetValueOrDefault(key) + 1;
            }

            e.Target.OnEvent(ref e);
            if (++EventsProcessed >= MaxEvents)
                throw new InvalidOperationException($"Event limit reached at t={ToSec(Now):F3}s");
        }

        if (until > Now)
            Now = until;
    }

    public static double ToSec(long ns) => ns / (double)Sec;

    public static long FromSec(double s) => (long)Math.Round(s * Sec);

    public static long FromMs(double ms) => (long)Math.Round(ms * Ms);
}

/// <summary>xoshiro256** seeded with SplitMix64: fast, deterministic and good enough for simulation.</summary>
public sealed class Rng
{
    private ulong _s0, _s1, _s2, _s3;

    public Rng(ulong seed)
    {
        ulong x = seed;
        _s0 = SplitMix(ref x);
        _s1 = SplitMix(ref x);
        _s2 = SplitMix(ref x);
        _s3 = SplitMix(ref x);
    }

    private static ulong SplitMix(ref ulong x)
    {
        ulong z = x += 0x9E3779B97F4A7C15UL;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
        return z ^ (z >> 31);
    }

    public ulong NextULong()
    {
        ulong result = ulong.RotateLeft(_s1 * 5, 7) * 9;
        ulong t = _s1 << 17;
        _s2 ^= _s0;
        _s3 ^= _s1;
        _s1 ^= _s2;
        _s0 ^= _s3;
        _s2 ^= t;
        _s3 = ulong.RotateLeft(_s3, 45);
        return result;
    }

    /// <summary>Uniform in [0, 1).</summary>
    public double NextDouble() => (NextULong() >> 11) * (1.0 / (1UL << 53));

    /// <summary>Uniform integer in [0, n).</summary>
    public int Next(int n)
    {
        if (n <= 0)
            throw new ArgumentOutOfRangeException(nameof(n));
        return (int)((NextULong() >> 33) * (ulong)n >> 31);
    }

    public bool Chance(double p) => p > 0 && NextDouble() < p;

    public double Exp(double mean) => -mean * Math.Log(1.0 - NextDouble());

    public double Uniform(double lo, double hi) => lo + (hi - lo) * NextDouble();

    public Rng Fork() => new(NextULong());

    public void Shuffle<T>(IList<T> list)
    {
        for (int i = list.Count - 1; i > 0; i--)
        {
            int j = Next(i + 1);
            (list[i], list[j]) = (list[j], list[i]);
        }
    }

    public void Shuffle<T>(Span<T> span)
    {
        for (int i = span.Length - 1; i > 0; i--)
        {
            int j = Next(i + 1);
            (span[i], span[j]) = (span[j], span[i]);
        }
    }
}
