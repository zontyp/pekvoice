# 🎙️ pekvoice v0 — Hello World

The simplest possible end-to-end voice loop: open a browser tab, click **Talk**,
speak, and an AI receptionist named **Ava** speaks back. Sub-second turn time
is the goal. No phone numbers, no WebRTC infra, no GPU.

## 🧱 Stack

| Slot         | Choice                                          |
| ------------ | ----------------------------------------------- |
| Orchestrator | [Pipecat](https://github.com/pipecat-ai/pipecat) (Python) |
| Transport    | WebSocket (browser ↔ FastAPI)                   |
| VAD          | Silero (CPU, bundled)                           |
| STT          | Deepgram Nova-3                                 |
| LLM          | OpenAI `gpt-4o-mini`                            |
| TTS          | Deepgram Aura-2 (`aura-2-asteria-en`)           |

Two API keys total: **Deepgram** (covers STT + TTS) and **OpenAI** (LLM).

## 🧠 Big implementation idea

The project shape is: **one reusable Pipecat voice-agent core, multiple thin
transports at the edge**. Browser and phone should feel like the same Ava because
they run through the same STT → context → LLM → TTS pipeline. The transports only
translate wire formats; they do not own conversation logic.

```text
                         ┌──────────────────────────────┐
                         │      Shared Ava Core          │
                         │        Pipecat pipeline       │
                         │                              │
                         │  VAD / interruptions          │
                         │      ↓                       │
                         │  Deepgram STT                 │
                         │      ↓                       │
                         │  Context aggregator           │
                         │      ↓                       │
                         │  OpenAI/Groq LLM              │
                         │      ↓                       │
                         │  Deepgram TTS                 │
                         └──────────────┬───────────────┘
                                        │
              ┌─────────────────────────┴─────────────────────────┐
              │                                                   │
              ▼                                                   ▼
┌──────────────────────────────┐                 ┌──────────────────────────────┐
│ Browser transport             │                 │ Vobiz phone transport         │
│ /ws                           │                 │ /vobiz/ws                     │
│                               │                 │                               │
│ Browser protobuf frames        │                 │ Vobiz JSON events             │
│ PCM16 @ 16 kHz                 │                 │ start / media / playAudio      │
│                               │                 │                               │
│ browser mic ⇄ speakers         │                 │ PSTN caller ⇄ μ-law @ 8 kHz    │
└──────────────────────────────┘                 └──────────────────────────────┘
```

Code map:

```text
server.py
  │
  ├─ build_voice_pipeline_task(transport, params, label)
  │    └─ shared Pipecat STT → LLM → TTS chain
  │
  ├─ build_browser_pipeline_task(websocket)
  │    └─ FastAPIWebsocketTransport + shared core
  │
  └─ build_vobiz_pipeline_task(websocket)
       └─ VobizTransport + shared core

vobiz_transport.py
  │
  ├─ VobizInputTransport
  │    └─ Vobiz media payload → InputAudioRawFrame
  │
  └─ VobizOutputTransport
       └─ OutputAudioRawFrame → μ-law playAudio
```

Rule of thumb:

```text
Transport = bytes/audio/protocol glue
Pipecat   = orchestration
LLM/tools = reasoning and future booking state
```

## 🚀 Run it

```bash
# 1. seed the env file (one-time)
cp v0-hello-world/.env.example ~/.pekvoice.env
$EDITOR ~/.pekvoice.env   # paste DEEPGRAM_API_KEY + OPENAI_API_KEY

# 2. build + run the container (from /home/appuser/pekvoice)
./run-pekvoice.sh

# 3. open the client in a browser
xdg-open v0-hello-world/client.html   # or just open the file:// URL manually
```

The browser will connect to `ws://localhost:8765/ws` by default in local file
mode. In hosted mode at `https://pekzho.com/pekvoice`, it connects to
`wss://pekzho.com/pekvoice/ws` through Caddy. Override with
`?ws=wss://other-host/ws` in the URL if needed.

## 🗺️ Working architecture

```text
Browser
https://pekzho.com/pekvoice
        │
        │ loads HTML page
        ▼
Caddy
pekzho.com /pekvoice
        │
        │ strips /pekvoice
        │ proxies to pekvoice:8765
        ▼
pekvoice Docker container
FastAPI server.py
```

Voice/audio path:

```text
┌──────────────────────────────┐
│ Browser                      │
│ client.html                  │
│                              │
│  getUserMedia()              │
│      │                       │
│      ▼                       │
│  Microphone audio            │
│      │                       │
│      ▼                       │
│  AudioContext                │
│      │                       │
│      ▼                       │
│  PCM16 @ 16 kHz              │
│      │                       │
│      ▼                       │
│  Tiny protobuf encoder       │
│      │                       │
│      ▼                       │
│  WebSocket binary frame      │
└──────────────┬───────────────┘
               │
               │ wss://pekzho.com/pekvoice/ws
               ▼
┌──────────────────────────────┐
│ Caddy                        │
│                              │
│ /pekvoice/ws                 │
│ strips /pekvoice             │
│ proxies to pekvoice:8765/ws  │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│ pekvoice container           │
│ FastAPI WebSocket /ws        │
│ Pipecat pipeline             │
│                              │
│ audio in                     │
│   ▼                          │
│ Silero VAD                   │
│   ▼                          │
│ Deepgram STT                 │
│   ▼                          │
│ OpenAI LLM                   │
│   ▼                          │
│ Deepgram TTS                 │
│   ▼                          │
│ protobuf audio frame out     │
└──────────────┬───────────────┘
               │
               │ back over same WebSocket
               ▼
┌──────────────────────────────┐
│ Browser                      │
│                              │
│ Tiny protobuf decoder        │
│      │                       │
│      ▼                       │
│ PCM16 audio                  │
│      │                       │
│      ▼                       │
│ AudioBuffer                  │
│      │                       │
│      ▼                       │
│ Speakers                     │
└──────────────────────────────┘
```

Why the current browser client is hand-rolled:

```text
Before
──────
Browser imports Pipecat JS SDK from CDN
        │
        └─ ❌ crashed in-browser:
              "Class constructor E cannot be invoked without 'new'"

After
─────
Browser uses native primitives only
        │
        ├─ getUserMedia()
        ├─ AudioContext
        ├─ native WebSocket
        └─ tiny local protobuf encoder/decoder
              │
              └─ ✅ sends the exact binary audio frames server.py expects
```

## 🛡️ Rate limiting + quota UX

The v0 demo now has small app-side guardrails so a refresh loop or a few curious
browser tabs do not create a pile of outbound Deepgram realtime websocket
sessions. This is intentionally simple — not a full abuse-control system — but
it protects the prototype and gives users a friendly wait screen.

```text
Browser page
https://pekzho.com/pekvoice
        │
        │ 1. GET /quota
        ▼
pekvoice server
        │
        ├─ activeCalls < max?
        │       │
        │       ├─ yes → UI enables "Start talking"
        │       │
        │       └─ no  → UI shows wait countdown
        │
        │ 2. User clicks Start
        ▼
WebSocket /ws
        │
        ├─ too many active calls? ── yes ──► close 1013 "busy"
        │
        ├─ too many connects/min? ─ yes ──► close 1013 "rate limited"
        │
        └─ allowed
             │
             ▼
        reserve one active call slot
             │
             ▼
        start voice pipeline
        browser mic → Deepgram STT → LLM → Deepgram TTS
             │
             ├─ browser refresh/disconnect ─► release slot
             │
             └─ 3 min reached ──────────────► close 4008 + release slot
```

Defaults:

| Setting | Default | What it does |
| --- | ---: | --- |
| `PEKVOICE_MAX_ACTIVE_CALLS` | `2` | Maximum simultaneous voice WebSocket sessions |
| `PEKVOICE_MAX_CONNECTS_PER_MINUTE` | `6` | Per-client-IP WebSocket connection attempts per rolling minute |
| `PEKVOICE_MAX_CALL_SECONDS` | `180` | Hard cap for one call; browser shows a rate-limit message after this |
| `PEKVOICE_QUOTA_RETRY_AFTER_SECONDS` | `60` | Friendly wait countdown when quota is full |
| `PEKVOICE_CONNECTIVITY_PREFLIGHT_MIN_INTERVAL_SECONDS` | `30` | Cache window for `/debug/connectivity` so debug refreshes do not spam providers |

Browser behavior:

```text
Page load
   │
   ├─ slot available
   │     └─ "Start talking" enabled
   │
   └─ quota full
         └─ "Ava is busy — try again in 1:00"
```

If a user refreshes the page, the old browser tab is destroyed, the microphone
stream stops, the WebSocket closes, and the server releases the active call slot.
A small disconnect watcher in `server.py` helps clear stale slots quickly instead
of waiting for the 3-minute safety timeout.

## ☎️ Vobiz phone-call bridge

The hosted browser demo (`/pekvoice`) still uses Pipecat's FastAPI WebSocket
transport with our tiny browser protobuf client. The phone experiment is a
separate lightweight bridge at:

```text
Answer URL:    https://pekzho.com/vobiz/outbound-answer
WebSocket URL: wss://pekzho.com/vobiz/ws
```

`/vobiz/outbound-answer` returns Vobiz XML that starts a bidirectional stream and
keeps the call alive:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Stream bidirectional="true" audioTrack="inbound" streamTimeout="7200" keepCallAlive="true" contentType="audio/x-l16;rate=16000">
    wss://pekzho.com/vobiz/ws
  </Stream>
</Response>
```

The bridge follows Vobiz's documented WebSocket event protocol (`start`, then
~50 `media` JSON frames/sec). Vobiz is now implemented as a Pipecat transport
adapter, so phone calls and the browser demo share the same orchestrated voice
core. The transport handles only wire-format conversion; Pipecat owns VAD, STT,
context aggregation, LLM, and TTS. 🎛️

```text
Browser /ws                         Vobiz /vobiz/ws
   │                                      │
   │ protobuf PCM16                       │ JSON start/media/playAudio
   ▼                                      ▼
FastAPIWebsocketTransport          VobizTransport
   │                                      │
   └──────────────┬───────────────────────┘
                  ▼
          Shared Pipecat pipeline
          VAD → Deepgram STT → LLM → Deepgram TTS
                  │
   ┌──────────────┴───────────────────────┐
   ▼                                      ▼
Browser audio out                  Vobiz μ-law playAudio
```

Detailed Vobiz edge path:

```text
Vobiz phone call
   │
   │ JSON websocket events
   ▼
/vobiz/ws
   │
   ├─ event=start
   │     └─ save call_id, stream_id, media format
   │
   ├─ event=media
   │     └─ base64 payload audio
   │
   ▼
Decode audio
   │
   ├─ base64 decode
   ├─ Vobiz L16 big-endian
   └─ convert to little-endian PCM16
   │
   ▼
Pipecat InputAudioRawFrame
   │
   ▼
Shared Pipecat pipeline
   │
   ├─ transport VAD / interruption frames
   ├─ Deepgram STT
   ├─ context aggregator
   ├─ OpenAI-compatible LLM
   └─ Deepgram TTS
   │
   ▼
Pipecat OutputAudioRawFrame
   │
   ├─ downsample 16 kHz → 8 kHz
   ├─ encode as G.711 μ-law
   ├─ split into 20ms / 160-byte chunks
   └─ base64 encode
   │
   ▼
Send to Vobiz websocket
   │
   └─ event=playAudio audio/x-mulaw @ 8 kHz
   ▼
Caller hears Ava
```

Key implementation details:

- `server.py`:
  - `build_voice_pipeline_task(...)` — shared Pipecat voice core used by both
    browser and phone.
  - `build_browser_pipeline_task(...)` — browser edge + shared core.
  - `build_vobiz_pipeline_task(...)` — Vobiz edge + shared core.
  - `vobiz_ws(...)` — route-level wrapper; it starts a `PipelineRunner`, but no
    longer owns STT/LLM/TTS directly.
- `vobiz_transport.py`:
  - `VobizInputTransport` — accepts Vobiz WebSocket events, logs `start`
    metadata and sampled `media` frame counters, decodes base64 audio, and emits
    `InputAudioRawFrame` into Pipecat.
  - `VobizOutputTransport` — receives Pipecat output audio and re-paces it into
    the steady 20ms/160-byte cadence PSTN demands, using an **utterance-aware
    state machine** (`IDLE → BUFFERING → PLAYING → DRAINING → IDLE`) gated by
    `TTSStartedFrame` / `TTSStoppedFrame`. See *“Feeding Vobiz one 20ms frame at
    a time”* below for the why. 🧈
  - μ-law helpers — Vobiz rejected our first `audio/x-l16` playback attempt with
    `incorrectPayload`, so playback follows the telephony-native path:
    G.711 μ-law at 8 kHz, 160 bytes per 20ms frame. ☎️
  - `PEKVOICE_VOBIZ_JITTER_BUFFER_MS` / `PEKVOICE_VOBIZ_UNDERRUN_SILENCE_MS` —
    smooth Deepgram/Pipecat TTS bursts into phone-friendly 20ms pacing. Defaults
    are **350ms** initial buffer and 300ms max conceal bridge. (The buffer was
    bumped 250→350ms so underruns are rare again — see PLC-lite below.)
  - **PLC-lite underrun concealment** — when the queue starves mid-word the sender
    no longer snaps to `0xFF` silence (the step-to-zero *is* the click). It fades
    the last real frame toward silence and fades resumed speech back up, for a
    click-free continuous envelope at **zero added latency**. See *“PLC-lite”* below. 🎚️

```json
{
  "event": "playAudio",
  "media": {
    "contentType": "audio/x-mulaw",
    "sampleRate": 8000,
    "payload": "base64..."
  }
}
```

### 🧈 Feeding Vobiz one 20ms frame at a time — the `min(cushion, TTSStopped)` fix

**The problem.** PSTN is an *isochronous sink*: it wants exactly one 20ms μ-law
frame every 20ms, forever. Deepgram TTS is a *bursty source* — and on this VPS it
can deliver audio **slower than realtime** (a 3.88s clip arriving over ~7.8s of
wall-clock). When the output queue ran dry mid-sentence, the old sender bridged
the gap with μ-law silence (`0xFF`). Splicing an idle code between two non-zero
speech samples is a step discontinuity → an audible **click/crackle** inside the
word. Symptom logs showed `queue_frames=0` on *every* line — the jitter buffer
never filled, so bumping it from 250→400ms could not help.

**The root cause** wasn't the silence — it was an *ambiguity*. "Queue is empty"
has two meanings the old code couldn't tell apart:

```text
                      queue went empty
                            │
            ┌───────────────┴───────────────┐
            ▼                               ▼
   utterance is OVER                utterance still going,
   (real pause)                     producer just behind
   silence = correct ✅             silence = 0xFF spliced mid-word = CLICK 🔊💥
```

**The fix.** Pipecat already emits the missing signal — `TTSStoppedFrame` — and
(reading `base_output.py`) it is correctly ordered *after* the audio it closes.
So `VobizOutputTransport` now tracks a `_producer_done` flag (set on
`TTSStopped`, cleared on `TTSStarted`) and uses it at the two spots that were
guessing:

1. **Boundary-only silence.** On an empty queue, *read the flag*: if
   `producer_done` is set the utterance is over → send **nothing** (a pause is
   silence). If not, it's a true underrun → conceal a *few* capped frames
   (PLC-lite, below), log `⚠️`, and stop the segment cleanly — never splice
   seconds of `0xFF` into a word.
2. **The start gate `min(cushion, TTSStopped)`.** Leave `BUFFERING` on whichever
   fires first: a full 350ms cushion (long replies bank margin against jitter)
   **or** `TTSStopped` (short replies are already fully in hand — don't wait for a
   cushion that will never form). Side effect: short utterances get
   *whole-utterance buffered*, which is structurally immune to mid-word underrun.

```text
        TTSStarted        audio → μ-law queue          TTSStopped
            │                     │                    (set producer_done)
            ▼                     ▼                          ▼
   ┌──────┐  first   ┌───────────┐  cushion OR done  ┌─────────┐ empty & done ┌──────────┐
   │ IDLE │ ───────► │ BUFFERING │ ────────────────► │ PLAYING │ ───────────► │ DRAINING │
   └──────┘          └───────────┘  = min(cushion,   └─────────┘              └────┬─────┘
       ▲                              TTSStopped)          │ empty & NOT done →     │
       │                                                   │ ⚠️ capped silence,     │
       └───────────────────────────────────────────────────  then clean stop  ◄────┘
                       send NOTHING between utterances (a real pause)
```

A `StartInterruptionFrame` (barge-in) drains the queue and flushes back to `IDLE`.

**New observability.** Producer-side timing now rides on the `dg-ws tts audio`
summary (`ttfb_ms`, `max_inter_chunk_gap_ms` — *is audio bad, or just arriving in
bursts?*), and the sender logs `▶️ play start … producer_done=…` plus `⚠️ underrun`
alarms so a slow provider path surfaces as a **metric** instead of a crackle. The
buffer and the network path are still levers — but for the *trigger*; this fix
addressed the *defect*. Full reasoning + diagrams live in
[`../cushion-explainer.md`](../cushion-explainer.md).

### 🎚️ PLC-lite — making the *unavoidable* gap soft instead of clicky

The `min(cushion, TTSStopped)` fix removed the *ambiguity*, but the **trigger**
remains: on this VPS the Aura-2 feed is bursty with **350–512ms inter-chunk gaps**
(measured `max_inter_chunk_gap_ms`), driven by a ~130ms RTT to Deepgram's
single-region US endpoint — a path-level tax we can't cheaply erase. So some
mid-word underruns are inevitable. The question becomes: *when the queue does
starve, what do we feed the carrier?*

The key insight: **the crackle is the click, not the gap.** Sending `0xFF` (μ-law
zero) *snaps* the waveform from a speech sample straight to zero and back — that
step discontinuity at a non-zero crossing is what the ear hears. The few ms of
"wrong" audio is nearly inaudible; the *snap* is the crackle.

So PLC-lite (packet-loss concealment, the telephony-standard move) keeps the
waveform **continuous** instead of snapping:

```text
underrun tick:
  before:  …speech │ 0xFF 0xFF 0xFF │ speech…     → SNAP to 0, SNAP back = CLICK 🔊💥
  after:   …speech │ decay→→→ fade  │ ramp speech… → smooth = soft stretch, no click ✅

amplitude envelope (1.0 = full speech):
  1.0 ──┐                         ┌── 1.0
        └─ gain×0.5 each 20ms ─┐  │  ← resumes from EXACTLY where decay left off
           decays to silence   └──┘     (self-scaling: short gap barely ramps,
                                          long gap fades in fully) → continuous
```

How it works (all in `vobiz_transport.py`, **0ms added latency** — it only changes
the bytes we were already going to send at that tick):

- On underrun: fade the **last real frame** toward silence (`conceal_gain *= 0.5`
  per 20ms frame → ~silent in ~6 frames). Below a `0.03` floor it sends true
  `0xFF` silence (inaudible, skips the per-sample re-encode).
- On resume: fade the resumed speech **up from where the decay tail left off**
  (`conceal_gain → 1.0` across the frame), so there's no step at *either* boundary.
- μ-law is logarithmic, so gain is applied in the **linear** domain:
  `_mulaw_to_pcm16_sample` (G.711 decode) → scale → `_pcm16_sample_to_mulaw`
  (re-encode). Verified: gain `1.0` is byte-exact identity (normal playback
  untouched), gain `0.0` lands exactly on the `0xFF` silence code.

Paired with the cushion bump (250→**350ms**) so underruns are *rare* again —
PLC-lite is meant to run as an exception, not continuously. Honest limits:

- A *single* 500ms mid-word gap becomes a **soft stretch, not seamless** — fully
  seamless needs more buffer (latency) or fewer gaps (infra). PLC raises the
  floor; it isn't a cure.
- The **~130ms RTT + Aura burst cadence** is the real ceiling; only colocation or
  a different TTS provider moves it. Don't pay latency to paper over it — that's
  why we did *not* reach for a 1s whole-utterance buffer.

> 🧩 **MTU footnote.** The cracking was *not* caused by the per-route Deepgram MTU
> workaround. A live test showed TLS (large cert flight) completes cleanly at the
> default MTU, and `tracepath` finds no path-MTU restriction — the `ping -s 1400`
> ceiling is an ICMP-echo artifact, not a TCP-data limit. The gaps are
> provider/RTT-shaped, so the fix lives in the output stage (above), not in the
> MSS clamp.

Useful logs:

```text
[vobiz] outbound answer endpoint hit method=POST
[vobiz] websocket connected
[vobiz] event=start call_id=... stream_id=... encoding=audio/x-l16 sample_rate=16000
[vobiz] event=media ... frames=50 total_bytes=32000
[vobiz] stt final: '...'
[vobiz] assistant text: '...'
[vobiz] assistant audio sent bytes=...
[dg-ws tts audio ... ttfb_ms=180 max_inter_chunk_gap_ms=42      ← producer pacing
[vobiz] ▶️ play start buffered_frames=18 producer_done=True     ← min(cushion,Stopped) gate (350ms)
[vobiz] playAudio sender frames=611 underrun_frames=0 queue_frames=37   ← healthy: queue non-zero
[vobiz] ⚠️ mid-utterance underrun: concealing (gain=0.50) ...   ← PLC-lite soft fade, not a click
[vobiz] ⚠️ underrun exhausted budget ...                        ← slow provider path (the alarm)
[vobiz] websocket disconnected code=... media_frames=... duration=...s
```

### 🧭 Current phone-call architecture — REST/cache/filler playout

As of the latest phone experiments, the Vobiz path no longer relies on live
Deepgram websocket chunks for every reply. The websocket path had great first-byte
latency, but on this host it sometimes delivered the *rest* of the clip slower
than realtime, which starved the PSTN 20ms sender. The current phone strategy is:

```text
                         ┌──────────────────────────────────────┐
                         │            Shared Pipecat             │
                         │                                      │
caller audio ───────────►│ VAD → Deepgram STT → context → LLM    │
                         │                         │            │
                         └─────────────────────────┼────────────┘
                                                   │ LLMTextFrame
                                                   ▼
                    ┌──────────────────────────────────────────────┐
                    │ TTS/cache layer                               │
                    │                                              │
                    │  normalize phrase key                         │
                    │      │                                       │
                    │      ├─ cache HIT ───────► cached PCM         │
                    │      │                                       │
                    │      └─ cache MISS                            │
                    │            │                                  │
                    │            ├─ start Deepgram REST synth        │
                    │            ├─ poll every 200ms                │
                    │            ├─ before first real assistant      │
                    │            │  audio only: optional filler PCM  │
                    │            └─ REST returns whole PCM           │
                    └──────────────────────┬───────────────────────┘
                                           │ complete PCM clips
                                           ▼
                    ┌──────────────────────────────────────────────┐
                    │ VobizOutputTransport                          │
                    │                                              │
                    │ PCM16 16k → resample → μ-law 8k               │
                    │ split into 160-byte / 20ms frames             │
                    │ min(cushion, TTSStopped) start gate           │
                    │ one playAudio every 20ms                      │
                    │ flush sub-frame tail on TTSStopped            │
                    └──────────────────────┬───────────────────────┘
                                           │ JSON playAudio
                                           ▼
                                      Vobiz / PSTN
```

Filler policy after review:

```text
Current TTS layer sees text only AFTER the LLM has produced an assistant message.
Therefore it does NOT play fillers on REST cache misses anymore.

cache hit  → play cached answer immediately
cache miss → wait silently for Deepgram REST → play the real answer
```

This is important: fillers are only useful for **dead air before Ava has an
answer**. A filler after an assistant message exists sounds like Ava is thinking
after she already answered. If we reintroduce fillers, they should live in a
pre-LLM "thinking" processor that starts after user turn-end and cancels as soon
as the first LLM text arrives — not inside TTS after the answer text exists.

### 🔎 Review notes from recent calls

Recent logs explain two user-visible behaviors:

1. **"Please repeat the time" repeats too often.** The LLM is being nudged toward
   cached phrases, and it often treats combined inputs like `Friday, 07:30.` or
   `Tuesday, eight thirty.` as needing a separate time confirmation. This is not
   primarily a TTS problem; it is a conversation-state problem. The next robust
   fix should be a small booking-state processor/tool that extracts `name`,
   `service`, `date`, and `time` from each transcript and asks only for the truly
   missing field. Prompt-only control is too brittle here.
2. **Final `Bye for now` can sound clipped/muffled.** One issue found in review:
   the Vobiz output path carried partial μ-law frames between writes but did not
   flush the final partial frame on `TTSStoppedFrame`, so the very tail of an
   utterance could be dropped. The output transport now pads and enqueues that
   final sub-frame before marking the producer done.

### 🧪 Code-review issue list / next fixes

- **Structured booking memory is missing.** The LLM is still the source of truth
  for appointment state, so corrections and combined date/time utterances are
  fragile. Add a deterministic parser/state object before the LLM.
- **The TTS class name is stale.** `DeepgramWebSocketTTSService` now mostly does
  REST/cache/filler work. Rename it to something like `CachedDeepgramTTSService`
  to avoid future debugging confusion.
- **Phone and browser still share the same TTS behavior.** Fillers were designed
  for PSTN. Browser should probably use a separate no-filler TTS path.
- **Filler audio is not conversation memory.** Fillers are spoken but not appended
  to LLM context, which is good for reasoning but means conversation logs must
  merge TTS filler logs with LLM text logs.
- **Deepgram REST latency is sometimes multi-second.** REST avoids mid-word
  starvation but adds delay; phrase caching and deterministic responses help, but
  a TTS provider benchmark is still warranted.
- **Barge-in does not clear carrier-side buffered audio.** We clear local queues,
  but a future improvement should send Vobiz `clearAudio` so downstream buffered
  speech stops immediately too.
- **FastAPI startup uses deprecated `on_event`.** Harmless for now, but lifespan
  handlers would remove warnings.
- **Prompt-cache coupling is delicate.** Adding cached phrases to the system
  prompt improves cache hits, but it can bias the LLM into semantically wrong
  canned replies. Cache phrases should be suggestions only, and state logic should
  decide what is actually missing.

### 🧠 Current Vobiz behavior / known rough edge

Before the Pipecat transport refactor, the latest observed direct-loop phone run
(`2026-06-07 15:55:51 → 15:58:20`,
`call_id=9c1a9189-7b9b-4f9d-9e18-ec8aafd9b937`) showed that the audio path was
mostly working: Deepgram heard useful final transcripts like
`"Let's book an appointment."`, `"Friday."`, `"04:30."`, `"Evening."`,
`"No. Monday, 04:30."`, and `"Monday, 04:30PM."`.

The confusing part was the direct-loop LLM state, not primarily STT. That old
phone bridge appended transcripts to `conversation_messages` and asked the LLM
for the next short reply without Pipecat's orchestration/context flow. There is
still no structured appointment state yet, so Ava may eventually need a booking
state processor/tool, but the first architectural fix was to put Vobiz back under
Pipecat. Example symptoms from the old direct-loop run:

```text
caller:    Evening.
assistant: Sure. That's not a valid time, what's another time?

caller:    Monday, 04:30PM.
assistant: Sure. Is that AM or PM?

caller:    Okay. Thanks.
assistant: Got it. At what time?
```

Next fix should be a tiny booking state machine / parser as a shared Pipecat
processor/tool: extract `date`, `time`, and `am_pm` from each transcript, merge
corrections, and only ask the missing next field. Keep the LLM for phrasing, not
as the source of truth for booking memory. 🧩

You may also see noisy container lines like `tasks cancelled error:` near STT
finals/playback checkpoints. They are worth cleaning up, but they were not the
main cause of the “Ava doesn’t understand me” behavior in the run above.
```

## 🧩 Deepgram MTU workaround

This VPS had a path-MTU/PMTUD blackhole to Deepgram: TCP connected, but TLS hung
after ClientHello because larger TLS response packets were dropped. The clue was:

```bash
ping -M do -s 1472 api.deepgram.com   # ❌ packet loss
ping -M do -s 1452 api.deepgram.com   # ❌ packet loss
ping -M do -s 1400 api.deepgram.com   # ✅ works
```

The host workaround is intentionally narrow: only Deepgram edge IPv4s get a
smaller route MTU, and Docker-forwarded traffic to those IPs gets TCP MSS
clamped so the `pekvoice` container benefits too.

```text
route-deepgram-mtu.timer
        │ refreshes every 5 min
        ▼
/usr/local/sbin/route-deepgram-mtu
        │
        ├─ ip route replace <deepgram-ip>/32 ... mtu 1400
        └─ iptables -t mangle FORWARD ... TCPMSS --set-mss 1360
```

Repo copy of the helper lives at:

```text
scripts/route-deepgram-mtu.sh
```

## 🛠️ Iterating

| You changed              | What to run                       |
| ------------------------ | --------------------------------- |
| `server.py` / `Dockerfile` / `requirements.txt` | `./run-pekvoice.sh` (full rebuild) |
| `~/.pekvoice.env`        | `./run-pekvoice.sh --no-build`    |
| `client.html` for hosted `/pekvoice` | `./run-pekvoice.sh` (it is copied into the image) |
| `client.html` opened as local `file://` | just refresh the browser tab |

Tail logs:

```bash
docker logs -f pekvoice
```

You should see `🔬 stream ...` markers plus one `📊 turn ...` summary per turn.
Those logs show whether LLM text and TTS audio are truly streaming or buffering.

## ⏱️ Latency targets

The number that matters is **end of user speech → first audio byte back**.
Anything under **1 second** feels like a real conversation.

| Hop                    | Target  | Measured |
| ---------------------- | ------- | -------- |
| VAD endpoint detection | <250 ms | _TBD_    |
| STT final transcript   | <200 ms | _TBD_    |
| LLM time-to-first-token| <500 ms | _TBD_    |
| TTS first audio byte   | <250 ms | _TBD_    |
| **End-to-end**         | **<1s** | _TBD_    |

Fill these in after your first run. If end-to-end is >1.5 s, troubleshoot
before moving on to v1 — usually one of: parallel streaming not enabled,
Deepgram region mismatch (set the region close to you), or LLM model too
slow (try `gpt-4o-mini` over `gpt-4o`).

### 🐢 Why latency is noticeable right now

The prototype is clear and usable, but it is not yet optimized. The likely
latency sources are:

```text
You stop speaking
      │
      ├─ VAD waits to be confident the turn ended
      │    └─ avoids cutting you off, but adds endpoint delay
      │
      ├─ Deepgram STT finalizes transcript
      │    └─ network round-trip + final transcript timing
      │
      ├─ OpenAI LLM starts generating
      │    └─ time-to-first-token + prompt/context overhead
      │
      ├─ Deepgram TTS starts audio
      │    └─ text-to-first-audio delay
      │
      └─ Browser queues playback
           └─ our v0 AudioBuffer scheduling is simple, not ultra-low-latency
```

Extra v0-specific contributors:

- **WebSocket + hand-rolled browser audio** is simple, but not as tuned as
  WebRTC/LiveKit/Daily-style realtime media transport.
- **`ScriptProcessorNode`** is deprecated and callback-based; it is fine for a
  prototype but can jitter. An `AudioWorklet` is better for v1.
- **No aggressive streaming turn-taking yet.** The stack can stream, but the
  current v0 path may still wait on transcript/LLM/TTS boundaries more than an
  optimized realtime agent would.
- **Cloud hops:** browser → Caddy/VPS → Deepgram → OpenAI → Deepgram → VPS →
  browser. Even fast APIs accumulate round trips.

Best next optimizations: inspect the `🔬 stream ...` + `📊 turn ...` Docker
logs, tune Silero endpointing, move browser capture to an AudioWorklet, and
consider a realtime/WebRTC transport for the next prototype.

## 🧩 Pekvoice-specific custom code

This prototype uses Pipecat for the core realtime pipeline, but a lot of the
surrounding code is custom Pekvoice glue built to make the v0 demo work in a
plain browser and to measure latency clearly.

The standard Pipecat-shaped part is roughly:

```text
transport.input → Silero VAD → Deepgram STT → OpenAI-compatible LLM → Deepgram TTS → transport.output
```

Everything below is Pekvoice-specific customization:

- **Hand-rolled browser voice client** (`client.html`) — uses native
  `getUserMedia`, `AudioContext`, `WebSocket`, and tiny local protobuf
  encode/decode helpers instead of the Pipecat JS SDK. We did this because the
  matching CDN bundle hit a browser class-constructor crash.
- **Browser PCM audio bridge** (`client.html`) — captures mic audio, downsamples
  to PCM16 at 16 kHz, sends Pipecat-compatible binary frames, decodes returned
  PCM16 frames, and schedules speaker playback with `AudioBuffer`.
- **AudioWorklet mic capture** (`worklet-processor.js`) — batches mic samples on
  the browser audio rendering thread to reduce jitter, with a `ScriptProcessor`
  fallback for older browsers.
- **Hosted/local URL handling** (`client.html`) — local file mode connects to
  `ws://localhost:8765/ws`; hosted mode under `/pekvoice` connects through Caddy
  at `wss://pekzho.com/pekvoice/ws`.
- **Custom Deepgram realtime websocket TTS adapter** (`server.py`,
  `DeepgramWebSocketTTSService`) — keeps a warm Deepgram Speak websocket open,
  uses `send_text()` + `flush()`, and yields `TTSAudioRawFrame`s as audio bytes
  arrive. This avoids paying websocket setup latency on every bot response.
- **TTS mode switch** (`PEKVOICE_TTS_MODE`) — default is the custom websocket TTS
  path, but `PEKVOICE_TTS_MODE=pipecat` rolls back to Pipecat's bundled
  `DeepgramTTSService` for debugging or demos.
- **Custom VAD logging wrapper** (`LoggingSileroVADAnalyzer`) — preserves Silero
  behavior while logging state transitions, confidence, volume, and stop-frame
  countdowns so endpointing delays are visible.
- **Turn latency probes** (`TurnTimingState`, `StageLatencyProbe`,
  `RootCauseProbe`) — custom Pipecat frame processors that log each important
  marker: user stopped, STT final, LLM request handoff, first LLM text, first TTS
  text, first TTS audio, and barge-in.
- **Manual/browser-side timing markers** (`POST /mark-stop`,
  `POST /mark-client-silence`) — the UI can send a human stop marker and an RMS
  silence marker so logs can compare mouth-stopped → browser silence → Silero
  endpoint timing.
- **OpenAI-compatible LLM knobs** — env vars like `PEKVOICE_LLM_BASE_URL`,
  `PEKVOICE_LLM_API_KEY`, `GROQ_API_KEY`, and `PEKVOICE_LLM_MODEL` let the same
  Pipecat `OpenAILLMService` point at OpenAI or compatible providers such as
  Groq.
- **Tiny FastAPI app shell** (`server.py`) — serves `/`,
  `/worklet-processor.js`, `/healthz`, `/mark-stop`, `/mark-client-silence`, and
  the `/ws` voice socket so the browser client works both locally and behind
  Caddy.
- **Docker run wrapper** (`../run-pekvoice.sh`) — single command to build/restart
  the `pekvoice` container on `openclaw-net`, using `~/.pekvoice.env` and
  publishing port `8765`.

## 🧩 What's NOT in v0 (intentionally)

- No WebRTC / LiveKit / SIP / phone numbers — those land in v3 / v4.
- No self-hosted Whisper / Piper — that's the v2 OSS spike.
- No tools, RAG, or function calls — v5+.
- No auth on the WebSocket. It's `localhost`-only. Don't expose this on the
  open internet.

## 🐛 Known gotchas

- **Pipecat moves fast.** If `pip install` fails or imports drift, check the
  version pinned in `requirements.txt` against the [Pipecat changelog](https://github.com/pipecat-ai/pipecat/releases).
  Note: the browser client is intentionally hand-rolled now, not the Pipecat JS
  SDK, because the matching CDN bundles hit a class-constructor browser bug.
- **Browser mic permissions** are flaky on `file://`. If `getUserMedia`
  refuses, serve `client.html` over `http://localhost:<anything>` (e.g.
  `python -m http.server 8000` from this folder) instead of opening the
  file directly.
- **First container start is slow** (~2 min) because Silero VAD downloads
  the model weights on import. Subsequent starts are instant since the
  weights are baked into the image cache.

## 📚 See also

- `pekvoice/ascii_diagrams/block-diag-intro.md` — the system block diagram
- `pekvoice/ascii_diagrams/pipecat-pipeline.md` — the conceptual model this
  code mirrors
- `pekvoice/ascii_diagrams/call-basics.md` — vocabulary primer (VAD, SIP,
  RTP, etc.)
