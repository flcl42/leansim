# fastsim

A packet-level discrete-event network simulator (C#, .NET 11) used to add two contestants, **SEACAST** and
**TARTAN**, to leansim's committee-proof comparison
([report](../leansim-html/reports/proof-propagation-seacast-tartan.html)).

leansim runs real rust-libp2p nodes under Shadow. That needs Linux and, at 3,713 hosts, far more memory than a
workstation has, so these runs re-create the report's scenario in fastsim instead and re-run leansim's four
strategies next to the two new ones on identical networks. The original strategies calibrate fastsim against
Shadow; the report shows both sets of numbers.

## The scenario (`proofs` command)

- leansim's own inputs: hosts per country and class and the validators-per-host histogram from
  `leansim-html/reports/proof-propagation-data.json`, latencies from `data/country_latencies.json` (one-way per
  edge, as Shadow's GML; paths of up to three edges stand in for Shadow's shortest path over its random host graph).
- 3,713 hosts: 671 supernodes at 1,000/1,000 Mbit/s, 3,042 regular hosts at 50 up / 100 down; lossless, no jitter.
- Random peer graph with about 33 connections per host (leansim's gossip-m8 network has 62,156 for 3,713 hosts).
- 16 committees with 1, 2 or 4 producers each, validator-weighted, nested rosters; 200,000-byte proofs, all released
  at 5 s; 25 s runs; QUIC with quinn's 10-packet initial window for every strategy.
- Ready: a host holds a complete proof of every committee. MB: bytes written to transport streams per host.

## Strategies

| `--strategy` | What it is |
|---|---|
| `announce_pull` | announce whole proofs to all peers, pull from the first announcer, one open request per proof |
| `gossipsub` | the whole proof as one GossipSub message, mesh `--mesh 4,8,12` (or `3,4,6`), IDONTWANT at 1,000 B |
| `pieces` | 64 pieces of 3,125 B on GossipSub, each with its 192 B Merkle path and the 2,400 B root signature |
| `waggle` | 64 pieces on Waggle, signature only while the peer may lack it, push to 2 for 250 ms, inventories every 50 ms, rarest-first requests, one per peer, 550 ms timeout after which the peer is asked last |
| `seacast` | SEACAST v0.10.2 (informed diffusion): Reed–Solomon 13 + 13 chunks with Merkle proofs, push budget 2 (6 on fast uplinks), HAVE acks, offers and one-at-a-time asks, window of 132 ms of uplink |
| `tartan` | TARTAN: Reed–Solomon chunks in 8 stripes; each host relays one hashed duty stripe and has one partner per other stripe (parent and child on one connection, matched by RTT); paced uplinks, receiver grants, evidence-based pulls |

Both new strategies use the root-signature rule of leansim's Waggle (signature only on the first piece to a peer
that may lack it). SEACAST and TARTAN were developed and validated in the `invent-better-networking` study; SEACAST's
re-implementation matches its published results (0.645 s vs 0.638 s all-home; 0.443 s vs 0.449 s with a 1 Gbit
builder).

## Run

```sh
cd fastsim && dotnet build Netsim.slnx -c Release && dotnet test Netsim.slnx -c Release
fastsim/src/Netsim/bin/Release/net11.0/Netsim.exe proofs --leansim . --strategy tartan --copies 4 --seed 42 --init-cwnd 10 --out runs.jsonl
python -I scripts/report_fastsim_proofs.py runs.jsonl leansim-html/reports
```
