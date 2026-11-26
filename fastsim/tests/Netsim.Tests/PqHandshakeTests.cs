using PqHandshake;

namespace Netsim.Tests;

public class PqHandshakeTests
{
    [Fact]
    public void MutualHandshakeAgreesOnKeysAndIdentities()
    {
        using Identity server = Identity.Generate();
        using Identity client = Identity.Generate();
        (Handshake.ClientState st, byte[] hello) = Handshake.ClientStart(client, server.NodeId);
        (byte[] flight2, Func<byte[], Handshake.Session> finish) = Handshake.ServerRespond(server, hello);
        (byte[] flight3, Handshake.Session cs) = Handshake.ClientFinish(st, flight2);
        Handshake.Session ss = finish(flight3);

        Assert.Equal(cs.ClientKey, ss.ClientKey);
        Assert.Equal(cs.ServerKey, ss.ServerKey);
        Assert.Equal(server.NodeId, cs.PeerNodeId);
        Assert.Equal(client.NodeId, ss.PeerNodeId);
        Assert.Equal(Handshake.ClientHelloPaddedSize, hello.Length);
        Assert.True(flight2.Length <= 3 * hello.Length, "server flight must respect QUIC's 3x amplification limit");
        st.Dispose();
    }

    [Fact]
    public void ClientRejectsServerWhoseKeyDoesNotMatchTheDialledNodeId()
    {
        using Identity server = Identity.Generate();
        using Identity impostor = Identity.Generate();
        using Identity client = Identity.Generate();
        (Handshake.ClientState st, byte[] hello) = Handshake.ClientStart(client, server.NodeId);
        (byte[] flight2, _) = Handshake.ServerRespond(impostor, hello);
        Assert.Throws<HandshakeException>(() => Handshake.ClientFinish(st, flight2));
        st.Dispose();
    }

    [Fact]
    public void TamperedFlightsAreRejected()
    {
        using Identity server = Identity.Generate();
        using Identity client = Identity.Generate();
        (Handshake.ClientState st, byte[] hello) = Handshake.ClientStart(client, server.NodeId);
        (byte[] flight2, Func<byte[], Handshake.Session> finish) = Handshake.ServerRespond(server, hello);
        byte[] bad2 = (byte[])flight2.Clone();
        bad2[^5] ^= 1;
        Assert.Throws<HandshakeException>(() => Handshake.ClientFinish(st, bad2));

        (Handshake.ClientState st2, byte[] hello2) = Handshake.ClientStart(client, server.NodeId);
        (byte[] f2, Func<byte[], Handshake.Session> fin2) = Handshake.ServerRespond(server, hello2);
        (byte[] f3, _) = Handshake.ClientFinish(st2, f2);
        f3[10] ^= 1;
        Assert.Throws<HandshakeException>(() => fin2(f3));
        st.Dispose();
        st2.Dispose();
    }

    [Fact]
    public void UnpaddedClientHelloIsRefused()
    {
        using Identity server = Identity.Generate();
        Assert.Throws<HandshakeException>(() => Handshake.ServerRespond(server, new byte[1_300]));
    }
}
