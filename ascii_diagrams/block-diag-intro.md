# 🎙️ AI Voice Calling — System Block Diagram (intro)

A bird's-eye view of the moving parts in a Deepgram-style AI voice call. Each
box is a swappable component; the whole point of the prototypes in this repo
is to bake-off different choices for each slot.

```
                    ┌─────────────────────────────┐
                    │   📱 USER (browser / phone) │
                    │      mic 🎤   speaker 🔊    │
                    └──────────────┬──────────────┘
                                   │  audio in/out
                                   │  (Opus / PCM)
                                   ▼
                  ╔════════════════════════════════╗
                  ║   🛰️  TRANSPORT LAYER          ║
                  ║   WebRTC (LiveKit / Daily)     ║
                  ║   – or –  WebSocket            ║
                  ║   – or –  SIP/PSTN (Twilio)    ║
                  ╚════════════════╤═══════════════╝
                                   │ raw audio frames
                                   ▼
       ┌───────────────────────────────────────────────────┐
       │   🧠  ORCHESTRATOR  (Pipecat / LiveKit Agents)    │
       │   • VAD  ── "is the user talking?"  🗣️            │
       │   • turn-taking + barge-in interrupt logic ✋     │
       │   • streams audio→STT, text→LLM, text→TTS         │
       └───┬───────────────┬──────────────────┬────────────┘
           │ audio          │ transcript       │ text
           ▼                ▼                  ▼
    ┌────────────┐   ┌──────────────┐   ┌────────────────┐
    │ 📝  STT     │   │ 🤖  LLM       │   │ 🔊  TTS         │
    │ Deepgram    │   │ GPT-4o /      │   │ Deepgram Aura  │
    │ Whisper     │   │ Claude /      │   │ ElevenLabs /   │
    │ faster-     │   │ Llama (local) │   │ Piper / Kokoro │
    │ whisper     │   │               │   │ / Coqui XTTS   │
    └────────────┘   └──────┬───────┘   └────────────────┘
                            │
                            ▼
                   ┌──────────────────┐
                   │ 🛠️  TOOLS / RAG   │
                   │ • function calls │
                   │ • vector store   │
                   │ • CRM / DB hits  │
                   └──────────────────┘

      ─────────────── cross-cutting concerns ───────────────
      📊 metrics (latency per hop)   📞 call recording
      🔐 auth / session tokens        🪵 transcript logging
      💾 conversation state           💸 per-minute billing
```

## 🔁 How a single turn flows

1. **mic audio** → transport → orchestrator
2. **VAD** says "user spoke" → orchestrator streams to **STT** as bytes arrive
3. partial **transcript** → **LLM** (streaming completion)
4. LLM **tokens** → **TTS** (streaming synthesis)
5. synthesized **audio** → transport → speaker
6. if user **interrupts** mid-playback → VAD trips → orchestrator cancels TTS + LLM, loops back to step 2

## ⏱️ Latency budget (rough, "feels real-time" target)

| Hop                     | Typical |
| ----------------------- | ------- |
| VAD endpoint detection  | ~200 ms |
| STT final transcript    | ~100 ms |
| LLM time-to-first-token | ~400 ms |
| TTS first audio byte    | ~200 ms |
| **Total to first audio**| **~900 ms** |

Pipecat's job is mostly to **overlap** these stages (start LLM on partial
transcript, start TTS on partial LLM output) so the wall-clock perception
lands closer to **~500 ms** — which is the threshold where the conversation
stops feeling robotic. ✨

## 🧩 Why each box is swappable

- **Transport** — WebSocket is fine for a laptop demo; WebRTC (LiveKit) wins on
  mobile/lossy networks; SIP is required the moment we want to dial real phone
  numbers.
- **STT** — Deepgram = fastest + cheapest managed; Whisper variants = free +
  private but need a GPU for sub-second finals.
- **LLM** — pick by latency × cost × quality; the orchestrator shouldn't care.
- **TTS** — biggest perceived-quality lever. Deepgram Aura / ElevenLabs sound
  great out of the box; Piper / Kokoro are fully local and surprisingly good
  if you can tolerate a slightly robotic timbre.

Each prototype folder in this repo should pin a specific combination and
write up its measured numbers against the budget above.
