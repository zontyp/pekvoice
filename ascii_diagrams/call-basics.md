# 📞 Call Basics — VAD, Pipecat, LiveKit, STT/TTS, Phone numbers, SIP & RTP

A reference doc for the foundational concepts behind an AI voice-calling
system. Read this before diving into a prototype folder so the vocabulary
isn't a blocker. 📚

---

## 🗣️ VAD — Voice Activity Detection

A small, fast classifier that listens to the audio stream and answers one
question every ~10–30 ms: **"is someone speaking right now?"** It's the thing
that decides *when a turn starts and ends* — without it, your STT runs
forever and your bot has no idea when to reply or when the user is
interrupting.

- The current default is **Silero VAD** (tiny PyTorch model, runs on CPU,
  ~1 ms per frame). Open source, basically free. 🆓
- WebRTC ships its own VAD too, but Silero is significantly more accurate.
- VAD is **not** the same as STT. VAD says "voice yes/no"; STT says "the
  words are 'hello there'."

---

## 🧠 Pipecat — what it actually does

Pipecat is a **Python framework for realtime voice/multimodal pipelines**.
Think of it as the conductor: you declare a pipeline like

```
Transport → VAD → STT → LLM → TTS → Transport
```

…and Pipecat handles the *hard* parts you'd otherwise write by hand:

- **Streaming everything in parallel** — STT emits partials, LLM starts
  generating before STT is "done," TTS starts synthesizing before LLM is
  "done." This is where the 500 ms turn time comes from. ⚡
- **Interrupt / barge-in** — if the user starts talking while the bot is
  mid-sentence, Pipecat cancels the in-flight LLM + TTS calls cleanly and
  routes the new audio to STT. ✋
- **Vendor adapters** — Deepgram, OpenAI, Anthropic, Cartesia, ElevenLabs,
  Whisper, Piper, etc. are all drop-in. Swap one line. 🔌
- **Transports** — WebSocket, WebRTC (via Daily or LiveKit), Twilio SIP, all
  behind the same interface.

It does **not** run media servers, host UIs, or sell you minutes. It's a
library.

---

## 📡 LiveKit — what it actually does

Two related things sharing a brand:

1. **LiveKit Server** — an open-source **WebRTC SFU** (Selective Forwarding
   Unit). It accepts WebRTC connections from browsers/phones, manages rooms,
   forwards audio/video between participants, handles NAT/TURN, jitter,
   packet loss. This is the "phone switchboard" layer. 🛰️
2. **LiveKit Agents** — a framework (Python + Node) similar in spirit to
   Pipecat. An "agent" joins a LiveKit room as just another participant and
   can speak/listen. Comes with VAD, STT, LLM, TTS plugins.

So LiveKit overlaps with Pipecat at the orchestration layer, but **uniquely
owns the media transport**. You can run **Pipecat on top of LiveKit**
(Pipecat ships a `LiveKitTransport`) — best of both, which is what most
serious deployments do.

---

## 📝 Recommended STT

| Tier              | Pick                          | Why                                                  |
| ----------------- | ----------------------------- | ---------------------------------------------------- |
| Best managed      | **Deepgram Nova-3**           | ~150 ms finals, streaming, cheap (~$0.0043/min)      |
| Best OSS (GPU)    | **faster-whisper** (large-v3) | Whisper accuracy, 4–5× speedup, single GPU           |
| Best OSS (CPU)    | **whisper.cpp** (small/medium)| No GPU needed, fine for prototyping                  |
| Edge / always-on  | **Moonshine**                 | Newer, designed for streaming on small devices       |

For this prototype: start with **Deepgram** (fast to a demo), and bake-off
**faster-whisper** in a second experiment to see what you give up going OSS.

---

## 🔊 Recommended TTS

TTS is the biggest perceived-quality lever — robotic TTS makes a 500 ms turn
time feel worse than a 1 s turn with a great voice.

| Tier              | Pick                                       | Why                                               |
| ----------------- | ------------------------------------------ | ------------------------------------------------- |
| Best latency      | **Cartesia Sonic**                         | ~75 ms first byte, very natural                   |
| Best voice quality| **ElevenLabs Turbo v2.5**                  | Nearly indistinguishable from human, ~250 ms TTFB |
| Best managed combo| **Deepgram Aura-2**                        | Pairs naturally with Deepgram STT, sub-200 ms     |
| Best OSS (fast)   | **Piper**                                  | Runs on CPU, ~real-time, "good enough" voices     |
| Best OSS (quality)| **Kokoro-82M** or **Coqui XTTS v2**        | Near-commercial quality, GPU-friendly             |

For this prototype: **Cartesia** if you want the "wow that feels real"
reaction; **Piper** for the fully-local spike.

---

## ☎️ How a phone number actually works

A real PSTN phone number isn't magic — you **rent** one from a telecom
provider (called a "carrier" or "CPaaS" — Twilio, Telnyx, Plivo, Vonage).
Roughly:

```
caller dials +1-555-…  ─►  PSTN  ─►  carrier (Twilio)
                                      │
                                      ▼
                                 SIP trunk (audio over IP)
                                      │
                                      ▼
                              your server (LiveKit / Pipecat)
                                      │
                                      ▼
                                  AI agent answers 🤖
```

- The **carrier owns the number**, handles the legacy phone network on your
  behalf, and hands you a **SIP** stream of the call audio.
- Pricing is typically ~$1/month for the number + ~$0.01/min for inbound
  minutes. Outbound calls reverse the flow.
- A **SIP trunk** is just a long-lived business agreement + auth credentials
  that say "this server is allowed to send/receive calls for these numbers."

---

## 📞 SIP — Session Initiation Protocol

The internet's standard for **"set up, change, and tear down a phone
call."** It's basically **HTTP-shaped, but for calls**: text-based
requests/responses with headers and a body. SIP itself only does
**signaling** — the actual voice rides on a separate protocol called RTP
(see below).

### 🔄 The classic call flow — INVITE → RINGING → 200 OK → ACK → BYE

```
   📱 Alice (caller)                         📱 Bob (callee / your AI agent)
        │                                              │
        │  ──── INVITE  (sip:bob@…) ──────────────►   │   "I want to start a call.
        │       SDP offer: I can speak Opus on        │    Here's how to reach me
        │       udp 50000, here's my IP, etc.         │    for audio."
        │                                              │
        │  ◄──── 100 Trying ───────────────────────   │   "Got it, working on it."
        │  ◄──── 180 Ringing ──────────────────────   │   "Phone is ringing 🔔"
        │                                              │
        │  ◄──── 200 OK ──────────────────────────    │   "Picked up! Here's MY
        │       SDP answer: I'll receive Opus on      │    audio endpoint."
        │       udp 60000, here's my IP, etc.         │
        │                                              │
        │  ──── ACK ────────────────────────────►     │   "Confirmed, opening media."
        │                                              │
        │  ═══════════ RTP audio (Opus) ═══════════   │   🔊 talking happens here
        │  ═══════════ RTP audio (Opus) ═══════════   │      — NOT over SIP!
        │                                              │
        │  ──── BYE ────────────────────────────►     │   "Hanging up." 👋
        │  ◄──── 200 OK ──────────────────────────    │   "Goodbye."
        │                                              │
```

### What each message means

| Method / Code   | Meaning                                                              |
| --------------- | -------------------------------------------------------------------- |
| **INVITE**      | "Please start a session with me." Includes an **SDP offer** describing what codecs/IPs/ports the caller can handle. |
| **100 Trying**  | "Server got the INVITE, working on routing it." (informational)      |
| **180 Ringing** | "The remote phone is alerting." This is what generates the ringback tone. 🔔 |
| **200 OK**      | "Call accepted." Carries the **SDP answer** — the callee's chosen codec + media address. |
| **ACK**         | Three-way handshake closer. "I saw your 200 OK, we're live." Media starts flowing immediately after. |
| **BYE**         | "Tear this session down." Either side can send it. 👋                |
| **CANCEL**      | "Never mind, cancel my INVITE before it's answered." (used for caller hang-up while ringing) |

### 🧩 SDP — the body inside SIP

Inside `INVITE` and `200 OK` is a small text blob called **SDP** (Session
Description Protocol). It's the negotiation: "I support Opus and G.711, send
audio to me at 203.0.113.7:50000." Without SDP, SIP would know the *call*
exists but not where to send the *voice*.

### Why so many message types?

SIP is intentionally over-engineered to handle every weird telco scenario —
call transfers, conference bridges, voicemail, presence ("user is busy"),
parallel forking to ring 5 desk phones at once, etc. For an AI voice agent
you'll touch maybe 5 of the ~15 methods.

---

## 🎵 RTP — Real-time Transport Protocol

Where the actual **voice** lives. Once SIP has finished negotiating, both
sides open UDP sockets and start firing **RTP packets** at each other ~50
times per second (one packet per 20 ms of audio is typical).

```
  ┌──────────────────────────────────────────────────────────────┐
  │  RTP packet (UDP payload, ~160 bytes for 20 ms of Opus)      │
  ├────────────┬─────────────┬────────────┬────────────────────┤
  │ header     │ sequence #  │ timestamp  │ encoded audio bytes │
  │ (12 bytes) │ (so receiver│ (so audio  │ (Opus / G.711 / …)  │
  │            │  can detect │  can be    │                     │
  │            │  loss +     │  resync'd) │                     │
  │            │  reorder)   │            │                     │
  └────────────┴─────────────┴────────────┴────────────────────┘
```

Key properties:

- **UDP, not TCP.** A 20 ms voice packet is useless if it arrives 500 ms
  late, so we *prefer to drop it* over waiting for a retransmit. 🚀
- **Sequence numbers + timestamps** let the receiver reassemble in order,
  fill small gaps with silence/PLC (packet-loss concealment), and run a
  **jitter buffer** so playback stays smooth even when packets arrive
  unevenly.
- **Codec is negotiated via SDP**, not baked into RTP itself. Same RTP
  framing carries Opus, G.711 µ-law, G.722, etc.
- **RTCP** is RTP's tiny sibling — periodic reports of "I lost X% of your
  packets, average jitter was Y ms" so endpoints can adapt.

### 🔐 SRTP

In production you almost always use **SRTP** (Secure RTP) — same protocol,
but each packet's payload is encrypted (AES-GCM). WebRTC mandates SRTP;
modern SIP deployments do too.

---

## 🧠 Mental model to keep handy

> **SIP is the dial tone. RTP is the voice. SDP is the contract between them.**

If you stay on **WebRTC + a CPaaS bridge** (Twilio Media Streams, LiveKit
SIP, Telnyx Voice API), you can build the entire prototype without writing a
single byte of raw SIP or RTP — the bridge translates SIP/RTP ↔
WebSocket/WebRTC for you, and your code just sees a clean audio stream. 🎁

When you'll actually touch SIP/RTP directly:

- Self-hosting the carrier-side bridge (e.g. running **FreeSWITCH** or
  **Asterisk** instead of paying Twilio).
- Debugging weird call-quality issues — Wireshark on RTP packets is
  occasionally the only way to find a jitter/packet-loss problem.
- Building a SIP-native agent (rare; most teams use a higher-level transport).

For pekvoice's prototypes, we'll lean on managed bridges first and only
drop down to SIP/RTP if we have a reason to.
