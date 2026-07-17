# ☎️ How a Phone Number Reaches Your AI Agent

A real PSTN number is rented from a **carrier / CPaaS** (Twilio, Telnyx,
Plivo, Vonage). They own the number, talk to the legacy phone network, and
hand you a **SIP trunk** of the call audio.

```
   📱 caller dials +1-555-…
              │
              ▼
   ┌─────────────────────┐
   │   PSTN              │   ← legacy phone network
   │   (telcos, SS7)     │
   └─────────┬───────────┘
             │
             ▼
   ┌─────────────────────┐
   │   carrier (Twilio)  │   ← you rent the number here
   │   🏢                 │     (~$1/month + ~$0.01/min)
   └─────────┬───────────┘
             │  SIP trunk (audio over IP)
             ▼
   ┌─────────────────────┐
   │  your server        │   ← LiveKit SIP / Pipecat / FreeSWITCH
   │  🖥️                  │
   └─────────┬───────────┘
             │
             ▼
   ┌─────────────────────┐
   │   AI agent 🤖        │   ← STT → LLM → TTS pipeline
   │   answers the call  │
   └─────────────────────┘
```

A **SIP trunk** is just the long-lived business agreement + auth credentials
that say "this server is allowed to send/receive calls for these numbers."
Outbound calls reverse the arrows.
