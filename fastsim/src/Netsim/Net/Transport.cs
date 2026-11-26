using Netsim.Core;

namespace Netsim.Net;

/// <summary>An application message as the transport sees it: an opaque object with a size in bytes.</summary>
public abstract class Message
{
    protected Message(int size)
    {
        if (size <= 0)
            throw new ArgumentOutOfRangeException(nameof(size));
        Size = size;
    }

    /// <summary>Bytes the message occupies in the transport's stream, including application framing.</summary>
    public int Size { get; }
}

/// <summary>Receives what a transport delivers to an application endpoint.</summary>
public interface IEndpoint
{
    /// <summary>A complete message arrived on <paramref name="via"/> (whose <see cref="Flow.Dst"/> is this endpoint).</summary>
    void OnMessage(Flow via, Message msg);

    /// <summary>The send buffer of <paramref name="h"/> (whose <see cref="Flow.Src"/> is this endpoint) has room again.</summary>
    void OnWritable(Flow h);
}

public enum TransportKind
{
    Tcp,
    Quic,
}

/// <summary>How a written message is carried.</summary>
public enum StreamMode
{
    /// <summary>Appended to the connection's single ordered byte stream (TCP, or one long-lived QUIC stream).</summary>
    Ordered,

    /// <summary>Its own reliable stream: no head-of-line blocking with other messages (QUIC only).</summary>
    OwnStream,

    /// <summary>Its own stream without retransmission: lost if any of its packets is lost (QUIC only).</summary>
    Unreliable,
}

public sealed class TransportConfig
{
    public TransportKind Kind;
    public int Mss;
    public int HeaderBytes;
    public int AckBytes;
    public int InitialCwndPackets;
    public double Beta = 0.7;
    public double CubicC = 0.4;
    public bool HyStart = true;
    public long MinRtoNs;
    public long InitialRttNs;
    public long MaxAckDelayNs;
    public int AckEveryN = 2;
    public bool SlowStartAfterIdle;
    public bool Pacing;
    public int PacingBurstPackets = 10;

    /// <summary>Declare a packet lost after 9/8 of an RTT without its ACK when later packets were acked (QUIC, Linux RACK).</summary>
    public bool TimeThresholdLoss;

    /// <summary>
    /// BBR-like loss response: a congestion event cuts the window only when more than 2 % of the packets sent over the
    /// last round trips were lost, so isolated random loss on an access line does not halve the rate.
    /// </summary>
    public bool LossTolerant;

    /// <summary>Linux tail loss probe at 2 SRTT before the RTO (TCP only).</summary>
    public bool TailLossProbe;

    /// <summary>The application may hand the transport more data only while fewer than this many bytes are unsent.</summary>
    public int SendBufferBytes;

    /// <summary>
    /// Stream-multiplexer flow-control window (e.g. yamux): the application may write only while fewer than this many
    /// bytes are written but not yet acknowledged. 0 disables it.
    /// </summary>
    public int WindowBytes;

    public int Priorities = 4;

    /// <summary>Shadow-like Linux TCP: CUBIC with HyStart, slow start after idle, 200 ms minimum RTO, no RACK/TLP.</summary>
    public static TransportConfig TcpShadow(int sendBuffer = 256 * 1024) => new()
    {
        Kind = TransportKind.Tcp,
        Mss = 1448,
        HeaderBytes = 52,
        AckBytes = 66,
        InitialCwndPackets = 10,
        MinRtoNs = 200 * Sim.Ms,
        InitialRttNs = 1000 * Sim.Ms,
        MaxAckDelayNs = 40 * Sim.Ms,
        SlowStartAfterIdle = true,
        Pacing = false,
        TimeThresholdLoss = false,
        TailLossProbe = false,
        SendBufferBytes = sendBuffer,
    };

    /// <summary>Modern Linux TCP: as <see cref="TcpShadow"/> plus RACK time-threshold loss detection and TLP.</summary>
    public static TransportConfig TcpLinux(int sendBuffer = 256 * 1024)
    {
        TransportConfig c = TcpShadow(sendBuffer);
        c.TimeThresholdLoss = true;
        c.TailLossProbe = true;
        return c;
    }

    /// <summary>quic-go-like QUIC: CUBIC, pacing, 32-packet initial window, RFC 9002 loss detection and PTO.</summary>
    public static TransportConfig Quic(int sendBuffer = 256 * 1024) => new()
    {
        Kind = TransportKind.Quic,
        Mss = 1400,
        HeaderBytes = 80,
        AckBytes = 70,
        InitialCwndPackets = 32,
        MinRtoNs = 0,
        InitialRttNs = 100 * Sim.Ms,
        MaxAckDelayNs = 25 * Sim.Ms,
        SlowStartAfterIdle = false,
        Pacing = true,
        TimeThresholdLoss = true,
        TailLossProbe = false,
        SendBufferBytes = sendBuffer,
    };
}

/// <summary>A bidirectional connection: two independent halves sharing a path.</summary>
public sealed class Conn
{
    public Conn(int id, Network net, NodeNet a, NodeNet b, IEndpoint epA, IEndpoint epB, TransportConfig cfg)
    {
        Id = id;
        A = a;
        B = b;
        Config = cfg;
        BaseOneWayNs = net.BaseOneWayNs(a, b);
        LossProb = net.PathLoss(a, b);
        AtoB = new Flow(this, net, a, b, epA, epB, cfg);
        BtoA = new Flow(this, net, b, a, epB, epA, cfg);
    }

    public int Id { get; }

    public NodeNet A { get; }

    public NodeNet B { get; }

    public TransportConfig Config { get; }

    public long BaseOneWayNs { get; }

    public double LossProb { get; set; }

    public Flow AtoB { get; }

    public Flow BtoA { get; }

    public bool Closed { get; private set; }

    public Flow From(NodeNet n) => n == A ? AtoB : BtoA;

    public void Close() => Closed = true;
}

public sealed class SendStream
{
    public SendStream(Flow half, int id, bool reliable, bool ordered, int priority)
    {
        Flow = half;
        Id = id;
        Reliable = reliable;
        Ordered = ordered;
        Priority = priority;
        if (ordered)
            Messages = new Queue<(long End, Message Msg)>();
    }

    public Flow Flow { get; }

    public int Id { get; }

    public bool Reliable { get; }

    public bool Ordered { get; }

    public int Priority { get; }

    public long WriteOffset;
    public long SentOffset;
    public long AckedBytes;
    public bool Cancelled;
    internal bool InPending;

    public Queue<(long End, Message Msg)>? Messages;
    public Message? Single;

    // Receiver side, kept on the same object since the stream is 1:1 with its receiver.
    internal long Delivered;
    internal RangeSet? Ooo;
    public bool DeliveredToApp;

    /// <summary>Optional application tag, e.g. the piece the stream carries.</summary>
    public object? Tag;
}

internal struct SentPacket
{
    public long SendTime;
    public SendStream? Stream;
    public long Off;
    public int Len;
    public int Size;
    public byte State; // 0 unused, 1 outstanding, 2 acked, 3 lost
    public bool Received;
}

/// <summary>
/// One direction of a connection: the sender at <see cref="Src"/> and the receiver at <see cref="Dst"/>.
/// Packet-number based, so retransmissions carry new numbers (as QUIC, and as TCP with SACK in effect).
/// </summary>
public sealed class Flow : IEventTarget
{
    private const int KTimer = 20;
    private const int KDelAck = 21;
    private const int KPacing = 22;
    private const int KWritable = 23;

    private const byte Outstanding = 1;
    private const byte Acked = 2;
    private const byte Lost = 3;

    private readonly Network _net;
    private readonly Sim _sim;
    private readonly TransportConfig _cfg;

    // ---- sender ----
    private readonly SendStream _ordered;
    private readonly Queue<SendStream>?[] _pending;
    private readonly Queue<(SendStream S, long Off, int Len)> _retx = new(0);
    private SentPacket[] _ring = new SentPacket[16];
    private int _mask = 15;
    private int _ringBase;
    private int _nextPn;
    private int _largestAcked = -1;
    private int _largestProcessed = -1;
    private int _lowestOutstanding;
    private long _bytesInFlight;
    private double _cwnd;
    private double _ssthresh = double.MaxValue;
    private double _wMax;
    private double _k;
    private double _origin;
    private double _wEst;
    private long _epochStart = -1;
    private int _recoveryPn = -1;
    private long _srtt;
    private long _rttvar;
    private long _minRtt = long.MaxValue;
    private long _latestRtt;
    private bool _hasRtt;
    private long _timerDesired = -1;
    private long _timerEventAt = long.MaxValue;
    private long _lossTime;
    private int _ptoCount;
    private int _rtoBackoff;
    private long _rtoStart;
    private bool _tlpPending;
    private long _lastAckElicitingSend;
    private long _lastSendTime;
    private bool _cwndLimited;
    private int _probeCredits;
    private double _pacingTokens;
    private long _pacingLast;
    private bool _pacingArmed;
    private bool _notifyWritable;
    private bool _writableScheduled;
    private bool _inTrySend;
    private int _nextStreamId = 1;
    private long _ackedPayload;
    private long _notifyBelow = long.MaxValue;

    // HyStart++ round tracking
    private int _roundEnd = -1;
    private long _roundMinRtt = long.MaxValue;
    private long _lastRoundMinRtt = long.MaxValue;
    private int _roundSamples;

    // ---- receiver ----
    private int _largestRecv = -1;
    private int _pendingAcks;
    private bool _delAckArmed;
    private long _delAckDeadline;
    private bool _delAckEventPending;

    internal Flow(Conn conn, Network net, NodeNet src, NodeNet dst, IEndpoint srcEp, IEndpoint dstEp, TransportConfig cfg)
    {
        Conn = conn;
        _net = net;
        _sim = net.Sim;
        Src = src;
        Dst = dst;
        SrcEp = srcEp;
        DstEp = dstEp;
        _cfg = cfg;
        _cwnd = cfg.InitialCwndPackets * cfg.Mss;
        _pending = new Queue<SendStream>?[cfg.Priorities];
        _ordered = new SendStream(this, 0, reliable: true, ordered: true, priority: 1);
    }

    public Conn Conn { get; }

    public NodeNet Src { get; }

    public NodeNet Dst { get; }

    public IEndpoint SrcEp { get; }

    public IEndpoint DstEp { get; }

    public long LastDataArrival;
    public long LastAckArrival;

    /// <summary>Application object of the sending side (e.g. its peer record for the remote node).</summary>
    public object? SenderTag;

    /// <summary>Application object of the receiving side.</summary>
    public object? ReceiverTag;

    /// <summary>Application bytes written but not yet put into a packet (retransmissions excluded).</summary>
    public long UnsentBytes { get; private set; }

    public long BytesInFlight => _bytesInFlight;

    public double Cwnd => _cwnd;

    public long SmoothedRtt => _hasRtt ? _srtt : _cfg.InitialRttNs;

    public long MinRtt => _minRtt == long.MaxValue ? SmoothedRtt : _minRtt;

    public bool HasRttSample => _hasRtt;

    public long PacketsSent => _nextPn;

    public long PacketsLost { get; private set; }

    public long AppBytesWritten { get; private set; }

    public long AppBytesDelivered { get; private set; }

    public long DuplicateBytesReceived { get; private set; }

    public bool CanWrite => UnsentBytes < _cfg.SendBufferBytes &&
                            (_cfg.WindowBytes == 0 || AppBytesWritten - _ackedPayload < _cfg.WindowBytes);

    public TransportConfig Config => _cfg;

    /// <summary>
    /// Asks for one <see cref="IEndpoint.OnWritable"/> callback once fewer than <paramref name="unsentBelow"/> bytes are
    /// unsent (default: the send buffer size) and the multiplexer window has room.
    /// </summary>
    public void NotifyWhenWritable(long unsentBelow = -1)
    {
        _notifyWritable = true;
        _notifyBelow = unsentBelow < 0 ? _cfg.SendBufferBytes : unsentBelow;
        if (WritableForNotify())
            ScheduleWritable();
    }

    private bool WritableForNotify() => UnsentBytes < _notifyBelow &&
                                        (_cfg.WindowBytes == 0 || AppBytesWritten - _ackedPayload < _cfg.WindowBytes);

    public SendStream Write(Message msg, StreamMode mode = StreamMode.Ordered, int priority = 1)
    {
        if (Conn.Closed)
            return _ordered;

        SendStream s;
        if (mode == StreamMode.Ordered || _cfg.Kind == TransportKind.Tcp)
        {
            s = _ordered;
            s.WriteOffset += msg.Size;
            s.Messages!.Enqueue((s.WriteOffset, msg));
        }
        else
        {
            if (priority < 0 || priority >= _pending.Length)
                throw new ArgumentOutOfRangeException(nameof(priority));
            s = new SendStream(this, _nextStreamId++, reliable: mode == StreamMode.OwnStream, ordered: false, priority)
            {
                Single = msg,
                WriteOffset = msg.Size,
            };
        }

        UnsentBytes += msg.Size;
        AppBytesWritten += msg.Size;
        if (!s.InPending)
        {
            s.InPending = true;
            (_pending[s.Priority] ??= new Queue<SendStream>()).Enqueue(s);
        }

        TrySend();
        return s;
    }

    /// <summary>Stops sending the rest of a per-message stream. Bytes already in packets still arrive.</summary>
    public void Cancel(SendStream s)
    {
        if (s.Ordered || s.Cancelled)
            return;
        s.Cancelled = true;
        UnsentBytes -= s.WriteOffset - s.SentOffset;
        s.SentOffset = s.WriteOffset;
    }

    /// <summary>True when the receiver already holds every byte of the stream's message.</summary>
    public static bool IsDelivered(SendStream s) => s.DeliveredToApp;

    public void OnEvent(ref Event e)
    {
        if (Conn.Closed)
            return;

        switch (e.Kind)
        {
            case Network.KDeliverData:
                OnData(e.A, e.C, e.D, e.L, (SendStream)e.Obj!);
                break;
            case Network.KDeliverAck:
                OnAck(e.A);
                break;
            case KTimer:
                if (e.Time == _timerEventAt)
                    _timerEventAt = long.MaxValue;
                if (_timerDesired < 0)
                    break;
                if (_sim.Now < _timerDesired)
                {
                    ScheduleTimerEvent(_timerDesired);
                    break;
                }

                _timerDesired = -1;
                OnTimer();
                break;
            case KDelAck:
                _delAckEventPending = false;
                if (!_delAckArmed)
                    break;
                if (_sim.Now >= _delAckDeadline)
                {
                    SendAck();
                }
                else
                {
                    _delAckEventPending = true;
                    _sim.At(_delAckDeadline, this, KDelAck);
                }

                break;
            case KPacing:
                _pacingArmed = false;
                TrySend();
                break;
            case KWritable:
                _writableScheduled = false;
                if (_notifyWritable && WritableForNotify())
                {
                    _notifyWritable = false;
                    SrcEp.OnWritable(this);
                }

                break;
            default:
                throw new InvalidOperationException($"Unknown Flow event {e.Kind}");
        }
    }

    // ================= sender =================

    private long Rto()
    {
        if (!_hasRtt)
            return Math.Max(_cfg.InitialRttNs, _cfg.MinRtoNs);
        return _srtt + Math.Max(4 * _rttvar, _cfg.MinRtoNs);
    }

    private long Pto()
    {
        if (!_hasRtt)
            return 2 * _cfg.InitialRttNs;
        return _srtt + Math.Max(4 * _rttvar, Sim.Ms) + _cfg.MaxAckDelayNs;
    }

    private void EnsureRing()
    {
        if (_nextPn - _ringBase < _ring.Length)
            return;
        var bigger = new SentPacket[_ring.Length * 2];
        int newMask = bigger.Length - 1;
        for (int pn = _ringBase; pn < _nextPn; pn++)
            bigger[pn & newMask] = _ring[pn & _mask];
        _ring = bigger;
        _mask = newMask;
    }

    private void AdvanceRing()
    {
        while (_ringBase < _nextPn)
        {
            ref SentPacket p = ref _ring[_ringBase & _mask];
            if (p.State == Outstanding)
                break;
            p = default;
            _ringBase++;
        }

        if (_lowestOutstanding < _ringBase)
            _lowestOutstanding = _ringBase;
        while (_lowestOutstanding < _nextPn && _ring[_lowestOutstanding & _mask].State != Outstanding)
            _lowestOutstanding++;
    }

    private bool HasNewData()
    {
        for (int i = 0; i < _pending.Length; i++)
        {
            if (_pending[i] == null)
                continue;
            foreach (SendStream s in _pending[i]!)
            {
                if (!s.Cancelled && s.SentOffset < s.WriteOffset)
                    return true;
            }
        }

        return false;
    }

    private bool NextSegment(out SendStream s, out long off, out int len, out bool retx)
    {
        while (_retx.Count > 0)
        {
            (SendStream rs, long ro, int rl) = _retx.Dequeue();
            if (rs.Cancelled || rs.DeliveredToApp)
                continue;
            s = rs;
            off = ro;
            len = rl;
            retx = true;
            return true;
        }

        for (int prio = 0; prio < _pending.Length; prio++)
        {
            Queue<SendStream>? q = _pending[prio];
            if (q == null)
                continue;
            while (q.Count > 0)
            {
                SendStream head = q.Peek();
                if (head.Cancelled || head.SentOffset >= head.WriteOffset)
                {
                    q.Dequeue();
                    head.InPending = false;
                    continue;
                }

                off = head.SentOffset;
                len = (int)Math.Min(_cfg.Mss, head.WriteOffset - off);
                head.SentOffset += len;
                UnsentBytes -= len;
                if (head.SentOffset >= head.WriteOffset)
                {
                    q.Dequeue();
                    head.InPending = false;
                }

                s = head;
                retx = false;
                return true;
            }
        }

        s = null!;
        off = 0;
        len = 0;
        retx = false;
        return false;
    }

    private void RestartAfterIdle(long now)
    {
        if (!_cfg.SlowStartAfterIdle || _bytesInFlight > 0 || _lastSendTime == 0)
            return;
        long rto = Rto();
        long idle = now - _lastSendTime;
        if (idle <= rto)
            return;

        double restart = Math.Min(_cfg.InitialCwndPackets * (double)_cfg.Mss, _cwnd);
        _ssthresh = Math.Max(_ssthresh == double.MaxValue ? 0 : _ssthresh, 0.75 * _cwnd);
        double cwnd = _cwnd;
        long delta = idle - rto;
        while (delta > 0 && cwnd > restart)
        {
            cwnd /= 2;
            delta -= rto;
        }

        _cwnd = Math.Max(cwnd, restart);
        _epochStart = -1;
    }

    private void TrySend()
    {
        if (_inTrySend || Conn.Closed)
            return;
        _inTrySend = true;
        try
        {
            long now = _sim.Now;
            RestartAfterIdle(now);
            while (true)
            {
                bool probe = _probeCredits > 0;
                if (!probe && _bytesInFlight + _cfg.Mss > _cwnd)
                {
                    if (_retx.Count > 0 || UnsentBytes > 0)
                        _cwndLimited = true;
                    break;
                }

                if (_cfg.Pacing && !probe && !PacingAllows(now))
                {
                    if (!_pacingArmed && (_retx.Count > 0 || UnsentBytes > 0))
                    {
                        _pacingArmed = true;
                        _sim.At(Math.Max(now + 1, PacingReadyAt(now)), this, KPacing);
                    }

                    break;
                }

                if (!NextSegment(out SendStream s, out long off, out int len, out bool retx))
                {
                    _probeCredits = 0;
                    break;
                }

                if (probe)
                    _probeCredits--;
                SendPacket(s, off, len, retx, probe);
            }
        }
        finally
        {
            _inTrySend = false;
        }

        if (_notifyWritable && WritableForNotify())
            ScheduleWritable();
    }

    private void ScheduleWritable()
    {
        if (_writableScheduled)
            return;
        _writableScheduled = true;
        _sim.At(_sim.Now, this, KWritable);
    }

    private double PacingRateBytesPerNs()
    {
        double rtt = Math.Max(SmoothedRtt, Sim.Ms);
        return 1.25 * _cwnd / rtt;
    }

    private bool PacingAllows(long now)
    {
        double rate = PacingRateBytesPerNs();
        double cap = _cfg.PacingBurstPackets * (double)(_cfg.Mss + _cfg.HeaderBytes);
        _pacingTokens = Math.Min(cap, _pacingTokens + (now - _pacingLast) * rate);
        _pacingLast = now;
        return _pacingTokens >= _cfg.Mss + _cfg.HeaderBytes || _bytesInFlight == 0;
    }

    private long PacingReadyAt(long now)
    {
        double need = _cfg.Mss + _cfg.HeaderBytes - _pacingTokens;
        return now + (long)Math.Ceiling(need / PacingRateBytesPerNs());
    }

    private void SendPacket(SendStream s, long off, int len, bool retx, bool probe)
    {
        long now = _sim.Now;
        EnsureRing();
        int pn = _nextPn++;
        int size = len + _cfg.HeaderBytes;
        _ring[pn & _mask] = new SentPacket
        {
            SendTime = now,
            Stream = s,
            Off = off,
            Len = len,
            Size = size,
            State = Outstanding,
        };

        bool wasIdle = _bytesInFlight == 0;
        _bytesInFlight += size;
        if (_cfg.LossTolerant)
            CountForLossRate(false);
        _lastSendTime = now;
        _lastAckElicitingSend = now;
        if (_cfg.Pacing)
            _pacingTokens -= size;

        if (_cfg.Kind == TransportKind.Tcp && wasIdle)
        {
            _rtoStart = now;
            _tlpPending = true;
        }

        int flags = (s.Reliable ? 0 : Network.FlagUnreliable) | (retx ? Network.FlagRetransmit : 0) | (probe ? Network.FlagProbe : 0);
        _net.Transmit(this, size, flags, pn, len, off, s);
        ArmTimer();
    }

    private void ScheduleTimerEvent(long at)
    {
        at = Math.Max(at, _sim.Now);
        if (at >= _timerEventAt)
            return;
        _timerEventAt = at;
        _sim.At(at, this, KTimer);
    }

    /// <summary>Sets the loss-recovery deadline; an event is scheduled only when the deadline moves earlier.</summary>
    private void ArmTimer()
    {
        _timerDesired = -1;
        if (_bytesInFlight <= 0 && _nextPn == _ringBase)
            return;

        long at;
        if (_cfg.Kind == TransportKind.Quic)
        {
            if (_lossTime > 0)
                at = _lossTime;
            else if (_bytesInFlight > 0)
                at = _lastAckElicitingSend + (Pto() << Math.Min(_ptoCount, 10));
            else
                return;
        }
        else
        {
            if (_bytesInFlight <= 0)
                return;
            if (_lossTime > 0)
            {
                at = _lossTime;
            }
            else if (_cfg.TailLossProbe && _tlpPending)
            {
                long tlp = _hasRtt ? 2 * _srtt : 2 * _cfg.InitialRttNs;
                if (_bytesInFlight <= _cfg.Mss + _cfg.HeaderBytes)
                    tlp += _cfg.MaxAckDelayNs;
                at = Math.Min(_lastAckElicitingSend + Math.Max(tlp, 10 * Sim.Ms), _rtoStart + Rto());
            }
            else
            {
                at = _rtoStart + (Rto() << Math.Min(_rtoBackoff, 10));
            }
        }

        _timerDesired = Math.Max(at, _sim.Now);
        ScheduleTimerEvent(_timerDesired);
    }

    private void OnTimer()
    {
        long now = _sim.Now;
        if (_lossTime > 0 && now >= _lossTime)
        {
            DetectLosses(now);
            ArmTimer();
            TrySend();
            return;
        }

        if (_cfg.Kind == TransportKind.Quic)
        {
            _ptoCount++;
            QueueProbes(2);
            TrySend();
            ArmTimer();
            return;
        }

        if (_cfg.TailLossProbe && _tlpPending && now < _rtoStart + Rto())
        {
            _tlpPending = false;
            QueueProbes(1);
            TrySend();
            ArmTimer();
            return;
        }

        // TCP retransmission timeout: everything outstanding is lost, restart from a one-packet window.
        _rtoBackoff++;
        for (int pn = _lowestOutstanding; pn < _nextPn; pn++)
        {
            ref SentPacket p = ref _ring[pn & _mask];
            if (p.State == Outstanding)
                MarkLost(ref p);
        }

        _wMax = _cwnd;
        _ssthresh = Math.Max(_cwnd * _cfg.Beta, 2.0 * _cfg.Mss);
        _cwnd = _cfg.Mss;
        _epochStart = -1;
        _recoveryPn = _nextPn - 1;
        _rtoStart = now;
        AdvanceRing();
        TrySend();
        ArmTimer();
    }

    /// <summary>Lets the next packets go out regardless of cwnd; prefers new data, else repeats the oldest outstanding data.</summary>
    private void QueueProbes(int count)
    {
        _probeCredits = count;
        if (_retx.Count > 0 || HasNewData())
            return;

        for (int pn = _lowestOutstanding; pn < _nextPn && count > 0; pn++)
        {
            ref SentPacket p = ref _ring[pn & _mask];
            if (p.State == Outstanding && p.Stream != null && p.Stream.Reliable && !p.Stream.Cancelled)
            {
                _retx.Enqueue((p.Stream, p.Off, p.Len));
                count--;
            }
        }
    }

    private void MarkLost(ref SentPacket p)
    {
        p.State = Lost;
        _bytesInFlight -= p.Size;
        PacketsLost++;
        if (_cfg.LossTolerant)
            CountForLossRate(true);
        SendStream? s = p.Stream;
        if (s != null && s.Reliable && !s.Cancelled && !s.DeliveredToApp)
            _retx.Enqueue((s, p.Off, p.Len));
    }

    private void OnCongestionEvent(long now)
    {
        _epochStart = -1;
        _wMax = _cwnd < _wMax ? _cwnd * (1 + _cfg.Beta) / 2 : _cwnd;
        _cwnd = Math.Max(_cwnd * _cfg.Beta, 2.0 * _cfg.Mss);
        _ssthresh = _cwnd;
        _recoveryPn = _nextPn - 1;
    }

    private void DetectLosses(long now)
    {
        _lossTime = 0;
        long lossDelay = (long)(1.125 * Math.Max(SmoothedRtt, _latestRtt));
        if (_cfg.Kind == TransportKind.Tcp)
            lossDelay = SmoothedRtt + Math.Max(MinRtt / 4, Sim.Ms);
        lossDelay = Math.Max(lossDelay, Sim.Ms);
        bool congestion = false;

        for (int pn = _lowestOutstanding; pn <= _largestAcked; pn++)
        {
            ref SentPacket p = ref _ring[pn & _mask];
            if (p.State != Outstanding)
                continue;

            bool lost = _largestAcked - pn >= 3 || (_cfg.TimeThresholdLoss && now - p.SendTime >= lossDelay);
            if (!lost)
            {
                if (_cfg.TimeThresholdLoss)
                    _lossTime = p.SendTime + lossDelay;
                break;
            }

            if (pn > _recoveryPn)
                congestion = true;
            MarkLost(ref p);
        }

        if (congestion && (!_cfg.LossTolerant || _lossWindowLost > 0.02 * Math.Max(50, _lossWindowSent)))
            OnCongestionEvent(now);
        AdvanceRing();
    }

    private double _lossWindowLost;
    private double _lossWindowSent;
    private long _lossWindowStart;

    private void CountForLossRate(bool lost)
    {
        long now = _sim.Now;
        if (now - _lossWindowStart > 2 * SmoothedRtt)
        {
            _lossWindowLost /= 2;
            _lossWindowSent /= 2;
            _lossWindowStart = now;
        }

        if (lost)
            _lossWindowLost++;
        else
            _lossWindowSent++;
    }

    private void OnAck(int largest)
    {
        long now = _sim.Now;
        if (largest < _ringBase || largest <= _largestProcessed)
            return;

        long ackedBytes = 0;
        bool newlyAckedLargest = false;
        int from = Math.Max(_largestProcessed + 1, _ringBase);
        for (int pn = from; pn <= largest; pn++)
        {
            ref SentPacket p = ref _ring[pn & _mask];
            if (p.State == Outstanding && p.Received)
            {
                p.State = Acked;
                _bytesInFlight -= p.Size;
                ackedBytes += p.Size;
                _ackedPayload += p.Len;
                if (p.Stream != null)
                    p.Stream.AckedBytes += p.Len;
                if (pn == largest)
                    newlyAckedLargest = true;
            }
        }

        _largestProcessed = largest;
        if (largest > _largestAcked)
            _largestAcked = largest;

        if (newlyAckedLargest)
        {
            long sample = now - _ring[largest & _mask].SendTime;
            UpdateRtt(sample);
        }

        if (ackedBytes > 0)
        {
            _ptoCount = 0;
            _rtoBackoff = 0;
            _rtoStart = now;
            _tlpPending = true;
            OnAckedBytes(now, ackedBytes, largest);
        }

        DetectLosses(now);
        AdvanceRing();
        ArmTimer();
        TrySend();
        if (_notifyWritable && WritableForNotify())
            ScheduleWritable();
    }

    private void UpdateRtt(long sample)
    {
        sample = Math.Max(sample, 1);
        _latestRtt = sample;
        if (sample < _minRtt)
            _minRtt = sample;
        if (!_hasRtt)
        {
            _srtt = sample;
            _rttvar = sample / 2;
            _hasRtt = true;
        }
        else
        {
            _rttvar = (3 * _rttvar + Math.Abs(_srtt - sample)) / 4;
            _srtt = (7 * _srtt + sample) / 8;
        }

        if (_cfg.HyStart && _cwnd < _ssthresh)
        {
            if (_roundSamples < 8 && sample < _roundMinRtt)
                _roundMinRtt = sample;
            _roundSamples++;
        }
    }

    private void OnAckedBytes(long now, long ackedBytes, int largest)
    {
        if (largest <= _recoveryPn)
            return;

        // HyStart++ (RFC 9406), delay increase check once per round.
        if (_cfg.HyStart && _cwnd < _ssthresh && largest >= _roundEnd)
        {
            if (_roundEnd >= 0 && _lastRoundMinRtt != long.MaxValue && _roundSamples >= 8)
            {
                long thresh = Math.Clamp(_lastRoundMinRtt / 8, 4 * Sim.Ms, 16 * Sim.Ms);
                if (_roundMinRtt >= _lastRoundMinRtt + thresh)
                    _ssthresh = _cwnd;
            }

            _lastRoundMinRtt = _roundMinRtt;
            _roundMinRtt = long.MaxValue;
            _roundSamples = 0;
            _roundEnd = _nextPn;
        }

        if (!_cwndLimited)
            return;
        _cwndLimited = false;

        double mss = _cfg.Mss;
        if (_cwnd < _ssthresh)
        {
            _cwnd += ackedBytes;
            return;
        }

        double cwndSeg = _cwnd / mss;
        if (_epochStart < 0)
        {
            _epochStart = now;
            if (_cwnd < _wMax)
            {
                _k = Math.Cbrt((_wMax - _cwnd) / mss / _cfg.CubicC);
                _origin = _wMax / mss;
            }
            else
            {
                _k = 0;
                _origin = cwndSeg;
            }

            _wEst = cwndSeg;
        }

        double t = (now - _epochStart + MinRtt) / (double)Sim.Sec;
        double target = _cfg.CubicC * Math.Pow(t - _k, 3) + _origin;
        target = Math.Clamp(target, cwndSeg, 1.5 * cwndSeg);
        double ackedSeg = ackedBytes / mss;
        double alpha = 3 * (1 - _cfg.Beta) / (1 + _cfg.Beta);
        _wEst += alpha * ackedSeg / cwndSeg;
        double next = cwndSeg + (target - cwndSeg) * ackedSeg / cwndSeg;
        if (_wEst > next)
            next = _wEst;
        _cwnd = next * mss;
    }

    // ================= receiver =================

    private void OnData(int pn, int flags, int len, long off, SendStream s)
    {
        if (pn >= _ringBase && pn < _nextPn)
            _ring[pn & _mask].Received = true;

        bool gap = pn > _largestRecv + 1;
        if (pn > _largestRecv)
            _largestRecv = pn;

        DeliverData(s, off, len);

        _pendingAcks++;
        bool hole = _cfg.Kind == TransportKind.Tcp && _ordered.Ooo != null && _ordered.Ooo.Count > 0;
        if (gap || hole || _pendingAcks >= _cfg.AckEveryN)
        {
            SendAck();
        }
        else if (!_delAckArmed)
        {
            _delAckArmed = true;
            _delAckDeadline = _sim.Now + _cfg.MaxAckDelayNs;
            if (!_delAckEventPending)
            {
                _delAckEventPending = true;
                _sim.At(_delAckDeadline, this, KDelAck);
            }
        }
    }

    private void SendAck()
    {
        _pendingAcks = 0;
        _delAckArmed = false;
        _net.Transmit(this, _cfg.AckBytes, Network.FlagAck, _largestRecv, 0, 0, this);
    }

    private void DeliverData(SendStream s, long off, int len)
    {
        if (s.Ordered)
        {
            long end = off + len;
            if (end <= s.Delivered)
            {
                DuplicateBytesReceived += len;
                return;
            }

            if (off <= s.Delivered)
            {
                s.Delivered = end;
                if (s.Ooo != null)
                    s.Delivered = s.Ooo.AdvanceContiguous(s.Delivered);
            }
            else
            {
                s.Ooo ??= new RangeSet();
                long added = s.Ooo.Add(off, end);
                DuplicateBytesReceived += len - added;
                return;
            }

            Queue<(long End, Message Msg)> q = s.Messages!;
            while (q.Count > 0 && q.Peek().End <= s.Delivered)
            {
                Message m = q.Dequeue().Msg;
                AppBytesDelivered += m.Size;
                DstEp.OnMessage(this, m);
                if (Conn.Closed)
                    return;
            }

            return;
        }

        if (s.DeliveredToApp)
        {
            DuplicateBytesReceived += len;
            return;
        }

        s.Ooo ??= new RangeSet();
        long fresh = s.Ooo.Add(off, off + len);
        DuplicateBytesReceived += len - fresh;
        if (s.Ooo.Covers(0, s.WriteOffset))
        {
            s.DeliveredToApp = true;
            s.Ooo = null;
            AppBytesDelivered += s.Single!.Size;
            DstEp.OnMessage(this, s.Single);
        }
    }
}
