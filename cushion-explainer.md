# 🧈 The cushion fix — root cause + how we reasoned to it

> How the Vobiz PSTN crackle was diagnosed, and why the fix is the
> `min(cushion, TTSStopped)` start gate + boundary-only silence (not a bigger
> buffer). Companion to `v0-hello-world/vobiz_transport.py` (`VobizOutputTransport`).

The *fix* is small; the reasoning that gets you there is the valuable part.
This walks the whole chain: symptom → mechanism → the one insight that makes the
fix obvious.

---

## Step 1: Name the two things that have to agree

The whole problem lives in the gap between two clocks that don't negotiate:

```text
   THE SINK (Vobiz / PSTN)              THE SOURCE (Deepgram TTS)
   ────────────────────────            ──────────────────────────
   Isochronous. Merciless.             Bursty. Lumpy. Sometimes slow.
   Wants EXACTLY one 20ms frame
   every 20ms. Forever.                ███████░░░██░░░░████░░█
   │  │  │  │  │  │  │  │              (chunks arrive when they arrive)
   ▼  ▼  ▼  ▼  ▼  ▼  ▼  ▼
   20 20 20 20 20 20 20 20 ms

   No frame at a tick? → carrier underruns → click.
   You cannot "pause" the sink. You can only choose WHAT to feed it.
```

The job of the output stage is to be the **shock absorber** between a lumpy
producer and a merciless consumer. Everything below is about *what to feed the
sink at a tick when the producer hasn't given you real audio yet.*

---

## Step 2: The jitter-buffer "theorem" — and where it breaks

A jitter buffer absorbs lumpiness by banking audio *ahead*. But banking ahead has
a hard precondition:

```text
   CASE A — producer is, on average, FASTER than realtime (just bursty)
   ───────────────────────────────────────────────────────────────────
   Source:  ███████████          gap          ████████
   Buffer:      ▁▃▅▇█████ banked ████▇▅▃ drains ▁▃▅▇███   ← cushion survives the gap
   Sink:    ▶ smooth ▶ smooth ▶ smooth ▶ smooth ▶ smooth   ✅
            A finite buffer WORKS here. Bigger gap → bigger buffer. Tunable.

   CASE B — producer is, on average, SLOWER than realtime
   ──────────────────────────────────────────────────────
   Source:  █░█░░█░░░█░░█░░░░█        (delivers <50 frames/sec)
   Buffer:  ▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁        ← never fills; consumer always at the floor
   Sink:    ▶ ·  ▶ ·· ▶ ·  ▶ ···      needs a frame every tick, source can't supply
                                      ❌ underrun on (almost) every tick
            NO finite buffer works here. 250ms, 400ms, 4s — all drain. NOT tunable.
```

**This is the load-bearing idea.** A buffer can only build a cushion if the
producer *transiently outruns* the sink so frames pile up ahead. If the producer
is at-or-below realtime, the buffer sits empty and you underrun forever. Bumping
`250 → 400` only ever helps in Case A.

So the first question the logs must answer is: **are we in A or B?**

---

## Step 3: Read the smoking gun

```text
   17:50:01  sender frames=611  silence=173  queue_frames=0
   17:50:03  sender frames=710  silence=210  queue_frames=0
   17:50:05  sender frames=805  silence=247  queue_frames=0   ← queue_frames=0 EVERY line
   17:50:07  sender frames=886  silence=296  queue_frames=0
   17:50:07  dg-ws tts audio approx_ms=3880   (one 3.88s clip…)
            └─ but the request was at 17:49:59.9 → it took ~7.8s of wall-clock to arrive
```

Two independent readings, same conclusion:
- `queue_frames=0` **always** → the cushion never formed → we are in **Case B**.
- 3.88s of audio spread over ~7.8s of wall-clock → producer delivered at **~half realtime**.

```text
   queue_frames over time, what we WANT vs what we SAW

   want:  depth ▁▃▅▇███████▇▅▃▁   (banked ahead during speech)
   saw:   depth ▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁   (flat on the floor — no shock absorber exists)
```

This kills the "just make the buffer bigger" instinct with data. We're in B. The
buffer is not the lever.

---

## Step 4: The actual defect — an *ambiguity* the old code couldn't resolve

Now the precise mechanism. The old sender had exactly one rule when its queue went
empty: **bridge with μ-law silence (`0xFF`).** But "queue is empty" has **two
completely different meanings**, and the old code couldn't tell them apart:

```text
                         queue went empty
                                │
            ┌───────────────────┴───────────────────┐
            ▼                                        ▼
   MEANING 1: utterance is OVER              MEANING 2: utterance still going,
   (real pause before next reply)            producer just hasn't caught up
            │                                        │
   silence here = correct ✅                 silence here = a 0xFF frame spliced
   (that's what a pause IS)                  BETWEEN two speech samples
                                                     │
                                                     ▼
                                          speech sample → ~0 → speech sample
                                          = step discontinuity at a non-zero
                                            crossing = CLICK 🔊💥
```

So the **exact root cause**, stated as one sentence:

> The output stage had **no signal for "is this utterance finished?"**, so it could
> not distinguish a legitimate inter-utterance pause (silence is correct) from a
> mid-utterance buffer underrun (silence is a click) — and it resolved that
> ambiguity by *always* injecting silence. The slower-than-realtime feed is the
> **trigger**; the missing end-of-utterance signal is the **design defect** that
> converts the trigger into audible cracks.

That reframe is the whole game. It tells you the fix is **not** "treat the trigger"
(more buffer / faster network — those are separate levers). The fix is **"give the
code the missing signal so it stops guessing."**

---

## Step 5: The insight that makes the fix cheap — the signal already exists

"Is the utterance finished?" — Pipecat already emits exactly that:
`TTSStoppedFrame`. The only worry was ordering: does it arrive *after* the audio it
belongs to? Reading `base_output.py` settled it:

```text
   Pipecat sink (no mixer) = UNPACED. It races frames into my queue as fast as
   they arrive. My steady 20ms sender is the ONLY paced consumer.

   producer timeline (fast):   ...audio audio audio  TTSStopped
                                  │     │     │        │
                                  ▼     ▼     ▼        ▼  (set producer_done)
   my μ-law queue:             [ a ][ a ][ a ] ...all here BEFORE I see Stopped
                                  ▲
   my sender (slow, 20ms):  ─────┘ pulls one frame per tick, far behind

   ∴ when process_frame sees TTSStopped, that utterance's audio is already queued.
     The signal is correctly ordered against the audio. Safe to build on. 🧭
```

So I can flip a single flag — `producer_done` — set on `TTSStopped`, cleared on
`TTSStarted`. That flag is the missing disambiguator.

---

## Step 6: Apply the flag in the two places that were guessing

**(a) Boundary-only silence** — the empty-queue decision now *reads the flag*
instead of blindly bridging:

```text
                         queue went empty
                                │
                     producer_done set?
                       ┌────────┴────────┐
                   yes │                 │ no
                       ▼                 ▼
              utterance OVER      utterance STILL GOING, starved
              → DRAINING → IDLE   → this is a TRUE underrun (the alarm case)
              → send NOTHING      → bridge a FEW silence frames (capped),
                (the pause is        log ⚠️, and if budget runs out, STOP
                 just silence)       the segment cleanly — never splice
                                     seconds of 0xFF into a word
```

Silence is now emitted in exactly **one** place: a genuinely-starved utterance,
briefly, loudly logged. The common case — the pause between replies — emits
nothing, which is what a pause physically is. The click *mechanism* is gone.

**(b) The start gate `min(cushion, TTSStopped)`** — same flag, used at the *other*
end. When do we leave BUFFERING and begin playing?

```text
   Naive rule: "wait for a 250ms cushion."
   Problem: a short reply ("Got it.") in Case B may NEVER reach 250ms buffered.
            → we'd wait forever / start late.

   Fix: leave BUFFERING on whichever comes FIRST →  min( cushion , TTSStopped )
   ───────────────────────────────────────────────────────────────────────────
        cushion reached      ┐
        (long reply, bank     ├─►  whichever fires first → PLAY
         margin for jitter)   │
        OR producer_done      ┘
        (short reply, it's
         already all here —
         nothing to wait for)
        (OR max-wait cap, so latency can't run away)
```

Why `min`? Because the two conditions guard against opposite failures:
- **cushion** guards against *jitter* (start too early on a long reply → underrun later).
- **TTSStopped** guards against *waiting for a cushion that will never come* (short reply → start late).

Taking the **earlier** of the two gives you the best of both: long replies bank a
cushion; short replies play the instant they're fully in hand. And notice the
elegant side effect — in Case B, short utterances hit `TTSStopped` *before* the
cushion, so you effectively **whole-utterance buffer** them, which is
*structurally* immune to mid-word underrun.

---

## The full state machine, one picture

```text
        TTSStarted          audio frames                TTSStopped
        (clear flag)        (→ μ-law queue)             (set producer_done)
            │                     │                          │
            ▼                     ▼                          ▼
   ┌──────┐  first frame  ┌───────────┐  cushion OR done  ┌─────────┐ empty & done ┌──────────┐
   │ IDLE │ ────────────► │ BUFFERING │ ────────────────► │ PLAYING │ ───────────► │ DRAINING │
   └──────┘               └───────────┘   = min(cushion,  └─────────┘              └────┬─────┘
       ▲                                     TTSStopped)        │                       │
       │                                                        │ empty & NOT done →    │
       │                                                        │ ⚠️ true underrun:     │
       │                                                        │ brief capped silence, │
       └────────────────────────────────────────────────────────  then clean stop  ◄───┘
                          send NOTHING between utterances (a real pause)
```

---

## The meta-lesson (how to *land* on a fix like this)

1. **Find the invariant the medium demands.** PSTN = "a frame every 20ms, no
   exceptions." Every decision orbits that.
2. **Ask whether the problem is even tunable.** The Case A/B test (does the buffer
   ever fill?) told us *no amount of buffer* fixes Case B — so stop tuning the buffer.
3. **Locate the ambiguity, not the symptom.** The click wasn't "bad silence
   handling," it was *one event (empty queue) with two meanings the code couldn't
   separate*. Bugs that look like tuning problems are often missing-signal problems.
4. **Check whether the missing signal already exists** before inventing one. It did
   — `TTSStopped` — and a 2-minute read of the base class proved it was safe to use.
5. **Use the signal at every site that was guessing.** The same flag fixed both the
   end-decision (boundary-only silence) *and* the start-decision (`min` gate) — that
   symmetry is the tell that you found the *right* abstraction, not a patch.
6. **Make the residual failure loud, not silent.** When the real trigger (slow feed)
   still bites, it now logs `⚠️ underrun` instead of crackling — converting an
   unobservable audio artifact into a metric that points at the *next* lever (the
   network path).

The buffer and the network path are still levers — but they're for the *trigger*.
This fix was about the *defect*: teaching the output stage the one fact it never
knew — whether the sentence was over.
