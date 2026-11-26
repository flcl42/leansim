using System.Security.Cryptography;

namespace PqHandshake;

/// <summary>
/// A post-quantum peer identity: an ML-DSA-65 key whose node id is SHA-256(0x01 ‖ public key), the 32-byte value a
/// TARTAN ENR carries in its <c>pq</c> entry (design-r1.md §4.2, §4.4).
/// </summary>
public sealed class Identity : IDisposable
{
    public const byte KeyTypeMlDsa65 = 0x01;

    private Identity(MLDsa key)
    {
        Key = key;
        PublicKey = key.ExportMLDsaPublicKey();
        NodeId = NodeIdOf(PublicKey);
    }

    public MLDsa Key { get; }

    public byte[] PublicKey { get; }

    public byte[] NodeId { get; }

    public static Identity Generate() => new(MLDsa.GenerateKey(MLDsaAlgorithm.MLDsa65));

    public static byte[] NodeIdOf(byte[] publicKey)
    {
        var buf = new byte[1 + publicKey.Length];
        buf[0] = KeyTypeMlDsa65;
        publicKey.CopyTo(buf, 1);
        return SHA256.HashData(buf);
    }

    public void Dispose() => Key.Dispose();
}

/// <summary>Bytes on the wire of one handshake, per flight.</summary>
public sealed record HandshakeSizes(int ClientHello, int ServerFlight, int ClientFinish)
{
    public int Total => ClientHello + ServerFlight + ClientFinish;
}

public sealed class HandshakeException(string message) : Exception(message);

/// <summary>
/// A three-flight, one-round-trip mutually authenticated key exchange with the structure of TLS 1.3 + QUIC as specified in
/// design-r1.md §4.3: hybrid X25519MLKEM768 key shares, ML-DSA-65 CertificateVerify over the transcript hash, Finished
/// MACs, HKDF key schedule and AES-256-GCM protection of everything after the hellos. The client pads its hello to 3,600 B
/// so the server's flight stays within QUIC's 3× anti-amplification limit. Message framing is minimal (length-prefixed
/// fields), so sizes are what the cryptography costs, not a TLS encoding.
/// </summary>
public static class Handshake
{
    public const int ClientHelloPaddedSize = 3_600;
    private const int Random = 32;
    private const int X25519Pub = 32;
    private static readonly MLKemAlgorithm Kem = MLKemAlgorithm.MLKem768;

    public sealed class ClientState : IDisposable
    {
        public required ECDiffieHellman Ecdh;
        public required MLKem Kem;
        public required byte[] Hello;
        public required Identity Me;
        public required byte[] ExpectedServerId;

        public void Dispose()
        {
            Ecdh.Dispose();
            Kem.Dispose();
        }
    }

    public sealed record Session(byte[] ClientKey, byte[] ServerKey, byte[] PeerNodeId);

    /// <summary>Flight 1 (client → server).</summary>
    public static (ClientState State, byte[] Hello) ClientStart(Identity me, byte[] expectedServerNodeId)
    {
        var ecdh = ECDiffieHellman.Create(ECCurve.CreateFromFriendlyName("curve25519"));
        MLKem kem = MLKem.GenerateKey(Kem);
        byte[] ek = kem.ExportEncapsulationKey();
        byte[] xpub = X25519Public(ecdh);
        var hello = new byte[ClientHelloPaddedSize];
        RandomNumberGenerator.Fill(hello.AsSpan(0, Random));
        xpub.CopyTo(hello, Random);
        ek.CopyTo(hello, Random + X25519Pub);
        return (new ClientState { Ecdh = ecdh, Kem = kem, Hello = hello, Me = me, ExpectedServerId = expectedServerNodeId }, hello);
    }

    /// <summary>Flight 2 (server → client): server hello in clear, then its identity, CertificateVerify and Finished encrypted.</summary>
    public static (byte[] Flight, Func<byte[], Session> Finish) ServerRespond(Identity me, byte[] clientHello)
    {
        if (clientHello.Length < ClientHelloPaddedSize)
            throw new HandshakeException("client hello not padded: the server flight would exceed the amplification limit");
        byte[] clientX = clientHello.AsSpan(Random, X25519Pub).ToArray();
        byte[] ek = clientHello.AsSpan(Random + X25519Pub, Kem.EncapsulationKeySizeInBytes).ToArray();

        using var ecdh = ECDiffieHellman.Create(ECCurve.CreateFromFriendlyName("curve25519"));
        byte[] xss = ecdh.DeriveRawSecretAgreement(ImportX25519(clientX).PublicKey);
        using MLKem peerKem = MLKem.ImportEncapsulationKey(Kem, ek);
        peerKem.Encapsulate(out byte[] ct, out byte[] kss);

        var serverHello = new byte[Random + X25519Pub + ct.Length];
        RandomNumberGenerator.Fill(serverHello.AsSpan(0, Random));
        X25519Public(ecdh).CopyTo(serverHello, Random);
        ct.CopyTo(serverHello, Random + X25519Pub);

        byte[] th = Transcript(clientHello, serverHello);
        Keys keys = Schedule(xss, kss, th);
        byte[] certVerify = me.Key.SignData(Concat(Context("server"), th));
        byte[] th2 = Transcript(clientHello, serverHello, me.PublicKey, certVerify);
        byte[] finished = HMACSHA256.HashData(keys.ServerFinished, th2);
        byte[] encrypted = Seal(keys.ServerHandshake, Frame(me.PublicKey, certVerify, finished));
        byte[] flight = Concat(serverHello, encrypted);

        Session Finish(byte[] clientFlight)
        {
            byte[][] f = Unframe(Open(keys.ClientHandshake, clientFlight), 3);
            byte[] th3 = Transcript(clientHello, serverHello, me.PublicKey, certVerify, finished, f[0]);
            using MLDsa clientKey = MLDsa.ImportMLDsaPublicKey(MLDsaAlgorithm.MLDsa65, f[0]);
            if (!clientKey.VerifyData(Concat(Context("client"), th3), f[1]))
                throw new HandshakeException("client CertificateVerify invalid");
            byte[] th4 = Transcript(clientHello, serverHello, me.PublicKey, certVerify, finished, f[0], f[1]);
            if (!CryptographicOperations.FixedTimeEquals(HMACSHA256.HashData(keys.ClientFinished, th4), f[2]))
                throw new HandshakeException("client Finished invalid");
            return new Session(keys.ClientApp, keys.ServerApp, Identity.NodeIdOf(f[0]));
        }

        return (flight, Finish);
    }

    /// <summary>Flight 3 (client → server). Verifies the server and checks its key hashes to the node id that was dialled.</summary>
    public static (byte[] Flight, Session Session) ClientFinish(ClientState st, byte[] serverFlight)
    {
        int shLen = Random + X25519Pub + Kem.CiphertextSizeInBytes;
        byte[] serverHello = serverFlight.AsSpan(0, shLen).ToArray();
        byte[] serverX = serverHello.AsSpan(Random, X25519Pub).ToArray();
        byte[] ct = serverHello.AsSpan(Random + X25519Pub).ToArray();
        byte[] xss = st.Ecdh.DeriveRawSecretAgreement(ImportX25519(serverX).PublicKey);
        byte[] kss = st.Kem.Decapsulate(ct);

        byte[] th = Transcript(st.Hello, serverHello);
        Keys keys = Schedule(xss, kss, th);
        byte[][] f = Unframe(Open(keys.ServerHandshake, serverFlight.AsSpan(shLen).ToArray()), 3);
        byte[] serverPk = f[0];
        if (!CryptographicOperations.FixedTimeEquals(Identity.NodeIdOf(serverPk), st.ExpectedServerId))
            throw new HandshakeException("server key does not match the dialled node id");
        using (MLDsa serverKey = MLDsa.ImportMLDsaPublicKey(MLDsaAlgorithm.MLDsa65, serverPk))
        {
            if (!serverKey.VerifyData(Concat(Context("server"), th), f[1]))
                throw new HandshakeException("server CertificateVerify invalid");
        }

        byte[] th2 = Transcript(st.Hello, serverHello, serverPk, f[1]);
        if (!CryptographicOperations.FixedTimeEquals(HMACSHA256.HashData(keys.ServerFinished, th2), f[2]))
            throw new HandshakeException("server Finished invalid");

        byte[] th3 = Transcript(st.Hello, serverHello, serverPk, f[1], f[2], st.Me.PublicKey);
        byte[] certVerify = st.Me.Key.SignData(Concat(Context("client"), th3));
        byte[] th4 = Transcript(st.Hello, serverHello, serverPk, f[1], f[2], st.Me.PublicKey, certVerify);
        byte[] finished = HMACSHA256.HashData(keys.ClientFinished, th4);
        byte[] flight = Seal(keys.ClientHandshake, Frame(st.Me.PublicKey, certVerify, finished));
        return (flight, new Session(keys.ClientApp, keys.ServerApp, Identity.NodeIdOf(serverPk)));
    }

    private sealed record Keys(byte[] ClientHandshake, byte[] ServerHandshake, byte[] ClientFinished, byte[] ServerFinished, byte[] ClientApp, byte[] ServerApp);

    /// <summary>Both shared secrets feed the extract (X25519 first, ML-KEM second, as the hybrid group concatenates them).</summary>
    private static Keys Schedule(byte[] x25519Secret, byte[] kemSecret, byte[] transcript)
    {
        byte[] prk = HKDF.Extract(HashAlgorithmName.SHA256, Concat(x25519Secret, kemSecret), new byte[32]);
        byte[] Label(string l) => HKDF.Expand(HashAlgorithmName.SHA256, prk, 32, Concat(System.Text.Encoding.ASCII.GetBytes("tartan/1 " + l), transcript));
        return new Keys(Label("c hs"), Label("s hs"), Label("c fin"), Label("s fin"), Label("c ap"), Label("s ap"));
    }

    private static byte[] Context(string who) => System.Text.Encoding.ASCII.GetBytes("tartan/1 " + who + " CertificateVerify");

    private static byte[] Transcript(params byte[][] parts)
    {
        using var h = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        foreach (byte[] p in parts)
            h.AppendData(p);
        return h.GetHashAndReset();
    }

    private static byte[] Seal(byte[] key, byte[] plain)
    {
        var nonce = new byte[12];
        var tag = new byte[16];
        var ct = new byte[plain.Length];
        using var gcm = new AesGcm(key, 16);
        gcm.Encrypt(nonce, plain, ct, tag);
        return Concat(ct, tag);
    }

    private static byte[] Open(byte[] key, byte[] sealedData)
    {
        if (sealedData.Length < 16)
            throw new HandshakeException("truncated flight");
        var plain = new byte[sealedData.Length - 16];
        using var gcm = new AesGcm(key, 16);
        try
        {
            gcm.Decrypt(new byte[12], sealedData.AsSpan(0, plain.Length), sealedData.AsSpan(plain.Length), plain);
        }
        catch (AuthenticationTagMismatchException)
        {
            throw new HandshakeException("flight failed authentication");
        }

        return plain;
    }

    private static byte[] Frame(params byte[][] parts)
    {
        var ms = new MemoryStream();
        foreach (byte[] p in parts)
        {
            ms.WriteByte((byte)(p.Length >> 8));
            ms.WriteByte((byte)p.Length);
            ms.Write(p);
        }

        return ms.ToArray();
    }

    private static byte[][] Unframe(byte[] data, int count)
    {
        var parts = new byte[count][];
        int pos = 0;
        for (int i = 0; i < count; i++)
        {
            if (pos + 2 > data.Length)
                throw new HandshakeException("malformed flight");
            int len = (data[pos] << 8) | data[pos + 1];
            pos += 2;
            if (pos + len > data.Length)
                throw new HandshakeException("malformed flight");
            parts[i] = data.AsSpan(pos, len).ToArray();
            pos += len;
        }

        return parts;
    }

    private static byte[] Concat(params byte[][] parts)
    {
        var r = new byte[parts.Sum(p => p.Length)];
        int o = 0;
        foreach (byte[] p in parts)
        {
            p.CopyTo(r, o);
            o += p.Length;
        }

        return r;
    }

    private static byte[] X25519Public(ECDiffieHellman e) => e.ExportParameters(false).Q.X!;

    private static ECDiffieHellman ImportX25519(byte[] pub)
    {
        var p = new ECParameters
        {
            Curve = ECCurve.CreateFromFriendlyName("curve25519"),
            Q = new ECPoint { X = pub, Y = new byte[32] },
        };
        return ECDiffieHellman.Create(p);
    }
}
