# 🎵 RTP — Real-time Transport Protocol

Where the actual **voice** lives. Once SIP has finished negotiating (see
`sip-call-flow.md`), both sides open UDP sockets and fire **RTP packets** at
each other ~50 times per second (one packet per 20 ms of audio is typical).

## 📦 Packet layout

```
  ┌──────────────────────────────────────────────────────────────┐
  │  RTP packet (UDP payload, ~160 bytes for 20 ms of Opus)      │
  ├────────────┬─────────────┬────────────┬─────────────────────┤
  │ header     │ sequence #  │ timestamp  │ encoded audio bytes │
  │ (12 bytes) │ (so receiver│ (so audio  │ (Opus / G.711 / …)  │
  │            │  can detect │  can be    │                     │
  │            │  loss +     │  resync'd) │                     │
  │            │  reorder)   │            │                     │
  └────────────┴─────────────┴────────────┴─────────────────────┘
```

## 🔑 Key properties

- **UDP, not TCP.** A 20 ms voice packet is useless if it arrives 500 ms
  late, so we *prefer to drop it* over waiting for a retransmit. 🚀
- **Sequence numbers + timestamps** let the receiver reassemble in order,
  fill small gaps with silence/PLC (packet-loss concealment), and run a
  **jitter buffer** so playback stays smooth even when packets arrive
  unevenly.
- **Codec is negotiated via SDP** (in the SIP handshake), not baked into RTP
  itself. The same RTP framing carries Opus, G.711 µ-law, G.722, etc.
- **RTCP** is RTP's tiny sibling — periodic reports of "I lost X% of your
  packets, average jitter was Y ms" so endpoints can adapt.

## 🔐 SRTP

In production you almost always use **SRTP** (Secure RTP) — same protocol,
but each packet's payload is encrypted (AES-GCM). WebRTC mandates SRTP;
modern SIP deployments do too.
