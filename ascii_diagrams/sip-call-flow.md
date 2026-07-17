# 📞 SIP Call Flow — INVITE → RINGING → 200 OK → ACK → BYE

SIP is the signaling protocol that **sets up, modifies, and tears down** a
call. It's text-based, HTTP-shaped, and only handles control messages — the
actual voice rides on RTP (see `rtp-packet.md`).

## 🔄 Full handshake

```
   📱 Alice (caller)                         📱 Bob (callee / AI agent)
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

## 📋 Message reference

| Method / Code   | Meaning                                                              |
| --------------- | -------------------------------------------------------------------- |
| **INVITE**      | "Please start a session with me." Includes an **SDP offer** describing what codecs/IPs/ports the caller can handle. |
| **100 Trying**  | "Server got the INVITE, working on routing it." (informational)      |
| **180 Ringing** | "The remote phone is alerting." Generates the ringback tone. 🔔     |
| **200 OK**      | "Call accepted." Carries the **SDP answer** — the callee's chosen codec + media address. |
| **ACK**         | Three-way handshake closer. "I saw your 200 OK, we're live." Media starts immediately after. |
| **BYE**         | "Tear this session down." Either side can send it. 👋                |
| **CANCEL**      | "Never mind, cancel my INVITE before it's answered." (caller hang-up while ringing) |

## 🧩 SDP — the body inside SIP

Inside `INVITE` and `200 OK` lives a small text blob called **SDP** (Session
Description Protocol). It's the negotiation: "I support Opus and G.711, send
audio to me at 203.0.113.7:50000." Without SDP, SIP would know the *call*
exists but not where to send the *voice*.

> **SIP is the dial tone. RTP is the voice. SDP is the contract between them.**
