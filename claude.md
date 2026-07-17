# pekvoice

<!-- 🎙️ project notes for Claude Code go here -->

## What this repo is 🚧

**Prototype project for AI voice calling.** 📞 The goal is to land on the ideal tech stack for **speedy, lightweight voice calls driven by AI** — low latency, low overhead, easy to operate. Nothing here is production yet; expect throwaway spikes, side-by-side bake-offs, and quick swap-outs as we learn.

## Candidate tech stack 🧪

Initial research surfaced four contenders worth prototyping against each other:

- **[LiveKit](https://livekit.io/)** 🛰️ — open-source WebRTC infra (SFU + agents framework). Self-hostable, strong realtime audio primitives, has a Python "Agents" SDK that wires STT → LLM → TTS into a call. Good fit if we want to own the media path.
- **[Pipecat](https://www.pipecat.ai/)** 🐟 — open-source Python framework (by Daily) for building realtime voice/multimodal pipelines. Pluggable transports (Daily, LiveKit, WebSocket), pluggable STT/LLM/TTS vendors. Lower-level than Vapi/Retell, higher-level than rolling our own.
- **[Vapi](https://vapi.ai/)** 🎤 — managed voice-agent platform. Bring-your-own LLM/voice, they handle telephony + orchestration. Fastest to a working demo; less control over the stack.
- **[Retell](https://www.retellai.com/)** 🔁 — similar managed positioning to Vapi (turn-taking, telephony, low-latency voice). Worth comparing head-to-head with Vapi on latency, voice quality, and pricing.

## What we want to learn 🔍

Each prototype/experiment should help answer at least one of:

- **End-to-end latency** ⏱️ — barge-in responsiveness, time-to-first-audio, turn-taking feel.
- **Cost per minute** 💸 — managed (Vapi/Retell) vs. self-hosted (LiveKit/Pipecat + à la carte STT/LLM/TTS).
- **Voice quality + naturalness** 🗣️ — TTS choice, interruption handling, filler/disfluency support.
- **Operational weight** 🏋️ — how much infra do we run ourselves; how fast can we ship a change.
- **Lock-in / portability** 🔒 — can we swap LLMs, voices, or transports without a rewrite.

## How to work in this repo 🛠️

- Treat directories as **experiment folders** — one per stack combination (e.g. `livekit-pipecat/`, `vapi-bake/`). Keep each self-contained with its own README so we can delete or graduate them independently.
- Document findings (latency numbers, cost estimates, gotchas) in the experiment's README, not just in chat — future-us will forget.
- No build/test infra is set up yet; add per-experiment scripts as needed and don't try to unify them prematurely.
- When an experiment "wins" enough to become the basis of the real product, promote it out of the experiments tree and write up the decision here.
