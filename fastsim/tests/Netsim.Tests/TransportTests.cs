using Netsim.Core;
using Netsim.Net;

namespace Netsim.Tests;

public class TransportTests
{
    [Theory]
    [InlineData(TransportKind.Tcp, 0.0)]
    [InlineData(TransportKind.Tcp, 0.01)]
    [InlineData(TransportKind.Quic, 0.0)]
    [InlineData(TransportKind.Quic, 0.01)]
    public void OrderedStreamDeliversEveryMessageInOrder(TransportKind kind, double loss)
    {
        TransportConfig cfg = kind == TransportKind.Tcp ? TransportConfig.TcpShadow(int.MaxValue) : TransportConfig.Quic(int.MaxValue);
        var w = new Pair(cfg, upMbps: 20, downMbps: 100, rttMs: 60, loss: loss, seed: 7);
        const int count = 300;
        for (int i = 0; i < count; i++)
            w.PeerAtA.Send(new Blob(10_000 + (i % 7) * 1000, i));

        w.Sim.Run(60 * Sim.Sec);

        Assert.Equal(count, w.ReceiverB.Received.Count);
        for (int i = 0; i < count; i++)
            Assert.Equal(i, w.ReceiverB.Received[i].Seq);
        if (loss > 0)
            Assert.True(w.Conn.AtoB.PacketsLost > 0);
    }

    [Theory]
    [InlineData(TransportKind.Tcp)]
    [InlineData(TransportKind.Quic)]
    public void BulkTransferApproachesUplinkRate(TransportKind kind)
    {
        TransportConfig cfg = kind == TransportKind.Tcp ? TransportConfig.TcpShadow(int.MaxValue) : TransportConfig.Quic(int.MaxValue);
        var w = new Pair(cfg, upMbps: 20, downMbps: 100, rttMs: 40, loss: 0);
        const int count = 500;
        const int size = 20_000;
        for (int i = 0; i < count; i++)
            w.PeerAtA.Send(new Blob(size, i));

        w.Sim.Run(30 * Sim.Sec);

        Assert.Equal(count, w.ReceiverB.Received.Count);
        double seconds = Sim.ToSec(w.ReceiverB.Received[^1].Time);
        double goodputMbps = count * (double)size * 8 / seconds / 1e6;
        // Headers cost ~4-6 %, slow start a few RTTs.
        Assert.InRange(goodputMbps, 16.5, 20.0);
    }

    [Fact]
    public void QuicOwnStreamsAvoidHeadOfLineBlocking()
    {
        // Offered load (0.8 Mbit/s) stays below what CUBIC sustains at 1 % loss and 100 ms RTT, so latency is
        // propagation plus recovery: an ordered stream holds every later message behind a lost packet, own streams do not.
        double P90Latency(StreamMode mode)
        {
            var w = new Pair(TransportConfig.Quic(int.MaxValue), upMbps: 50, downMbps: 100, rttMs: 100, loss: 0.01, seed: 3);
            var sent = new Dictionary<int, long>();
            for (int i = 0; i < 400; i++)
            {
                long at = i * 20 * Sim.Ms;
                sent[i] = at;
                w.Sim.Run(at);
                w.PeerAtA.Send(new Blob(2_000, i), mode);
            }

            w.Sim.Run(40 * Sim.Sec);
            Assert.Equal(400, w.ReceiverB.Received.Count);
            double[] lat = w.ReceiverB.Received.Select(r => Sim.ToSec(r.Time - sent[r.Seq])).OrderBy(x => x).ToArray();
            Assert.InRange(lat[lat.Length / 2], 0.050, 0.060);
            return lat[(int)(lat.Length * 0.9)];
        }

        double ordered = P90Latency(StreamMode.Ordered);
        double own = P90Latency(StreamMode.OwnStream);
        Assert.True(own < ordered, $"own p90 {own:F3}s should beat ordered p90 {ordered:F3}s");
    }

    [Fact]
    public void UnreliableStreamLosesWholeMessageWhenAPacketIsLost()
    {
        var w = new Pair(TransportConfig.Quic(int.MaxValue), upMbps: 50, downMbps: 100, rttMs: 50, loss: 0.02, seed: 11);
        for (int i = 0; i < 400; i++)
            w.PeerAtA.Send(new Blob(14_000, i), StreamMode.Unreliable);

        w.Sim.Run(120 * Sim.Sec);

        Assert.Equal(0, w.Conn.AtoB.UnsentBytes);
        double survived = w.ReceiverB.Received.Count / 400.0;
        // 10 packets per message at 2 % loss: 0.98^10 = 0.82 survive.
        Assert.InRange(survived, 0.72, 0.91);
    }
}
