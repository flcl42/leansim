using System.Diagnostics;
using PqHandshake;

// Microbenchmark: CPU and bytes of the TARTAN post-quantum handshake (design-r1.md §4.3).
int n = args.Length > 0 ? int.Parse(args[0]) : 200;
using Identity server = Identity.Generate();
using Identity client = Identity.Generate();

var client1 = new Stopwatch();
var server1 = new Stopwatch();
var client2 = new Stopwatch();
var server2 = new Stopwatch();
HandshakeSizes? sizes = null;
for (int i = 0; i < n + 20; i++)
{
    bool measure = i >= 20;
    if (measure) client1.Start();
    (Handshake.ClientState st, byte[] hello) = Handshake.ClientStart(client, server.NodeId);
    if (measure) client1.Stop();

    if (measure) server1.Start();
    (byte[] flight2, Func<byte[], Handshake.Session> finish) = Handshake.ServerRespond(server, hello);
    if (measure) server1.Stop();

    if (measure) client2.Start();
    (byte[] flight3, Handshake.Session cs) = Handshake.ClientFinish(st, flight2);
    if (measure) client2.Stop();

    if (measure) server2.Start();
    Handshake.Session ss = finish(flight3);
    if (measure) server2.Stop();

    if (!cs.ClientKey.AsSpan().SequenceEqual(ss.ClientKey) || !ss.PeerNodeId.AsSpan().SequenceEqual(client.NodeId))
        throw new InvalidOperationException("handshake mismatch");
    st.Dispose();
    sizes = new HandshakeSizes(hello.Length, flight2.Length, flight3.Length);
}

double Ms(Stopwatch s) => s.Elapsed.TotalMilliseconds / n;
Console.WriteLine($"handshakes: {n}");
Console.WriteLine($"bytes: client hello {sizes!.ClientHello}, server flight {sizes.ServerFlight}, client finish {sizes.ClientFinish}, total {sizes.Total}");
Console.WriteLine($"cpu ms per handshake: client {Ms(client1) + Ms(client2):F3} (start {Ms(client1):F3}, finish {Ms(client2):F3}), server {Ms(server1) + Ms(server2):F3} (respond {Ms(server1):F3}, finish {Ms(server2):F3})");
Console.WriteLine($"node id = SHA-256(0x01 || ML-DSA-65 pk): {Convert.ToHexString(server.NodeId)[..16]}..., pk {server.PublicKey.Length} B");
