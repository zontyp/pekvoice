# 🧠 Pipecat Pipeline — declared component chain

The mental model for a Pipecat app: you declare a chain of components and
Pipecat streams audio/text through them, parallelizing where it can.

```
   ┌──────────────┐    ┌──────┐    ┌──────┐    ┌──────┐    ┌──────┐    ┌──────────────┐
   │  Transport   │───►│ VAD  │───►│ STT  │───►│ LLM  │───►│ TTS  │───►│  Transport   │
   │  (in: mic)   │    │ 🗣️    │    │ 📝   │    │ 🤖   │    │ 🔊   │    │  (out: spkr) │
   └──────────────┘    └──────┘    └──────┘    └──────┘    └──────┘    └──────────────┘
        ▲                                                                       │
        │                  ◄── barge-in cancels in-flight LLM+TTS ──            │
        └───────────────────────────────────────────────────────────────────────┘
```

- Audio flows **left → right** for an inbound turn.
- Synthesized audio flows **back to the user** via the same Transport.
- A barge-in (user starts speaking again) is detected by VAD and cancels
  whatever LLM/TTS work is in flight, looping the new audio back to STT.

See `call-basics.md` for the role of each box.
