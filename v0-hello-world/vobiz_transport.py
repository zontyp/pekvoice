"""
☎️ Vobiz ⇄ Pipecat transport adapter.

Big idea:

    Vobiz phone websocket
        │ JSON start/media/playback events
        ▼
    VobizTransport  ← this file, boring edge adapter only
        │ PCM16 @ 16 kHz frames
        ▼
    Shared Pipecat pipeline owns STT → LLM → TTS
        │ PCM16 @ 16 kHz audio
        ▼
    VobizTransport
        │ playAudio μ-law @ 8 kHz JSON frames
        ▼
    Caller hears Ava

The transport should not “think”. No prompt logic, no direct LLM calls, no
booking memory. It only translates wire formats so Pipecat remains the
orchestrator for both browser and phone. 🧠✨
"""

from __future__ import annotations

import asyncio
import base64
import json
import math
import os
import struct
import time

try:
    # 🏎️ C-accelerated resample + μ-law (stdlib). ~1000× faster than a per-sample
    # Python loop AND properly anti-alias-filtered — so it both gets the resample
    # off the event loop's hot path and kills the aliasing our naive decimator had.
    import audioop
    _HAVE_AUDIOOP = True
except Exception:  # 🪦 audioop is slated for removal in Python 3.13+
    _HAVE_AUDIOOP = False
from dataclasses import dataclass
from typing import Optional

from fastapi import WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketState  # ☎️ to tell a hung-up line from a live one
from loguru import logger
from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    Frame,
    InputAudioRawFrame,
    StartFrame,
    StartInterruptionFrame,
    TTSSpeakFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
    OutputAudioRawFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.transports.base_input import BaseInputTransport
from pipecat.transports.base_output import BaseOutputTransport
from pipecat.transports.base_transport import BaseTransport, TransportParams


@dataclass
class VobizCallState:
    """Tiny shared call metadata bag for input + output sides. 📞"""

    call_id: Optional[str] = None
    stream_id: Optional[str] = None
    media_frames: int = 0
    media_bytes: int = 0
    started_at: float = 0.0


class VobizInputTransport(BaseInputTransport):
    """Receive Vobiz JSON media frames and push Pipecat audio frames."""

    def __init__(self, transport: BaseTransport, websocket: WebSocket, params: TransportParams, state: VobizCallState, greeting_text: str | None = None, on_hangup=None, **kwargs):
        super().__init__(params, **kwargs)
        self._transport = transport
        self._websocket = websocket
        self._state = state
        self._greeting_text = greeting_text
        # ☎️🪝 Called exactly once when the pipeline tears down (EndFrame OR
        # CancelFrame), with this call's id, so we can tell Vobiz to actually hang
        # up the PSTN leg. Closing our websocket alone does NOT drop the carrier
        # call — only the REST DELETE does. Fired here so *every* way a call ends
        # (LLM end_call, 90s cap, or the caller hanging up) reaches the hangup API.
        self._on_hangup = on_hangup
        self._hangup_fired = False
        self._receive_task = None

    async def start(self, frame: StartFrame):
        await super().start(frame)
        self._state.started_at = time.monotonic()
        await self._websocket.accept()
        logger.info("[vobiz] websocket connected via Pipecat transport")
        if not self._receive_task:
            self._receive_task = self.create_task(self._receive_messages())

    async def stop(self, frame: EndFrame):
        await super().stop(frame)
        await self._fire_hangup_once()
        await self._stop_receive_task()
        await self._close_websocket_if_needed()

    async def cancel(self, frame: CancelFrame):
        await super().cancel(frame)
        await self._fire_hangup_once()
        await self._stop_receive_task()
        await self._close_websocket_if_needed()

    async def _fire_hangup_once(self):
        # 🔒 Guard so a stop()+cancel() pair (or repeated teardown) can't double-fire.
        # The hangup helper itself is also idempotent per call_id, so even a race
        # across paths is harmless — this just keeps the logs honest.
        if self._hangup_fired:
            return
        self._hangup_fired = True
        if self._on_hangup:
            try:
                await self._on_hangup(self._state.call_id)
            except Exception as e:
                logger.warning(f"[vobiz] on_hangup callback failed: {e}")

    async def _stop_receive_task(self):
        if self._receive_task:
            await self.cancel_task(self._receive_task)
            self._receive_task = None

    async def _close_websocket_if_needed(self):
        try:
            await self._websocket.close()
        except Exception:
            pass

    async def _receive_messages(self):
        try:
            while True:
                msg = await self._websocket.receive()

                if msg.get("type") == "websocket.disconnect":
                    self._log_disconnect(msg.get("code"))
                    break

                if msg.get("text") is not None:
                    await self._handle_text_message(msg["text"])
                elif msg.get("bytes") is not None:
                    logger.info(f"[vobiz] bytes: {len(msg['bytes'])}")
        except WebSocketDisconnect:
            self._log_disconnect(None)
        except RuntimeError as e:
            # 🧯 Starlette raises if receive() is called after a disconnect frame.
            # Treat it as a normal provider hangup, not an angry traceback.
            logger.info(f"[vobiz] websocket receive stopped: {e}")
        except Exception as e:
            logger.warning(f"[vobiz] websocket receive error: {e.__class__.__name__}: {e}")
        finally:
            await self.push_frame(EndFrame())

    async def _handle_text_message(self, text: str):
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            preview = " ".join(text.split())[:500]
            logger.info(f"[vobiz] text raw: {preview}")
            return

        event = data.get("event")
        if event == "start":
            await self._handle_start_event(data)
        elif event == "media":
            await self._handle_media_event(data)
        elif event in {"playedStream", "clearedAudio"}:
            logger.info(f"[vobiz] event={event} payload={data}")
        else:
            logger.info(f"[vobiz] event={event or 'unknown'} payload={str(data)[:500]}")

    async def _handle_start_event(self, data: dict):
        start = data.get("start") or {}
        self._state.stream_id = start.get("streamId") or data.get("streamId")
        self._state.call_id = start.get("callId")
        media_format = start.get("mediaFormat") or {}
        logger.info(
            "[vobiz] event=start "
            f"call_id={self._state.call_id} stream_id={self._state.stream_id} "
            f"tracks={start.get('tracks')} "
            f"encoding={media_format.get('encoding')} sample_rate={media_format.get('sampleRate')} "
            "pipeline=pipecat"
        )

        # 👋 Phone callers need to hear that the line is alive. Inject a TTS
        # speak frame into the shared Pipecat pipeline instead of calling a
        # Vobiz-only TTS helper. The transport still doesn’t think; it just asks
        # Pipecat to say the configured greeting.
        if self._greeting_text:
            await self.push_frame(TTSSpeakFrame(self._greeting_text))

    async def _handle_media_event(self, data: dict):
        media = data.get("media") or {}
        payload = media.get("payload") or ""
        try:
            audio = base64.b64decode(payload, validate=False) if payload else b""
        except Exception:
            audio = b""

        self._state.media_frames += 1
        self._state.media_bytes += len(audio)

        if audio:
            # 🪞 Vobiz documents L16/network-byte-order, but live testing showed
            # the bytes Deepgram understands are the raw little-endian-ish bytes
            # as received. Keep that choice at the edge so the Pipecat core only
            # ever sees normal PCM16 @ 16 kHz.
            await self.push_audio_frame(
                InputAudioRawFrame(audio=audio, sample_rate=16000, num_channels=1)
            )

        # 📉 Vobiz sends ~50 media frames/sec. Log the first few and then once
        # per second so persistent logs stay readable.
        if self._state.media_frames <= 5 or self._state.media_frames % 50 == 0:
            rms, peak = _pcm16le_stats(audio)
            logger.info(
                "[vobiz] event=media "
                f"stream_id={data.get('streamId') or self._state.stream_id} "
                f"track={media.get('track')} chunk={media.get('chunk')} "
                f"timestamp={media.get('timestamp')} payload_bytes={len(audio)} "
                f"frames={self._state.media_frames} total_bytes={self._state.media_bytes} "
                f"pipecat_audio=pcm16_16k raw_le rms={rms} peak={peak}"
            )

    def _log_disconnect(self, code):
        duration = time.monotonic() - self._state.started_at if self._state.started_at else 0
        logger.info(
            f"[vobiz] websocket disconnected code={code} "
            f"call_id={self._state.call_id} stream_id={self._state.stream_id} "
            f"media_frames={self._state.media_frames} media_bytes={self._state.media_bytes} "
            f"duration={duration:.1f}s"
        )


class VobizOutputTransport(BaseOutputTransport):
    """Convert Pipecat output audio to smooth Vobiz playAudio frames.

    PSTN wants one 20ms μ-law frame every 20ms, forever — but Deepgram TTS
    delivers audio in bursts with gaps, sometimes slower than real-time. The old
    design forwarded each burst immediately and spliced μ-law silence into the
    gaps; that silence, landing mid-word, *was* the crackle it tried to prevent.

    This version is an utterance-aware playback state machine:

    ```text
              TTSStarted / audio frames / TTSStopped
                         │
                         ▼
        IDLE ─first frame─► BUFFERING ─(cushion OR TTSStopped)─► PLAYING
          ▲                                                        │
          └───────── queue empty AND producer done ◄───── DRAINING ┘
                                  (clean end, no silence)
    ```

    The start gate is **min(cushion, TTSStopped)**: play once we have a cushion
    of audio *or* the producer says the utterance is fully delivered (short
    replies that will never reach the cushion). Silence is no longer the steady
    state — it's an alarmed, capped *underrun bridge* used only when the producer
    genuinely starves us mid-word, which is the signal to go fix the feed, not to
    paper over it. Between utterances we simply send nothing (a real pause). ☎️🧈

    Ordering note: Pipecat's BaseOutputTransport sink runs *without* pacing (no
    mixer here), so it drains audio into our queue as fast as it arrives. Our
    steady sender is the only paced consumer — which is why observing
    TTSStarted/TTSStopped in `process_frame` is correctly ordered against the
    audio already sitting in our μ-law queue. 🧭
    """

    SILENCE_FRAME = b"\xff" * 160  # μ-law idle code, 20ms @ 8kHz — the conceal *floor*

    # 🎚️ PLC-lite (packet-loss-concealment): when the queue starves mid-word we
    # don't snap to 0xFF (that step-to-zero IS the click). Instead we fade the
    # last real frame toward silence, then fade the resumed speech back up — a
    # continuous amplitude envelope, so neither boundary clicks. Costs 0ms of
    # latency; it only changes the bytes we were already going to send.
    CONCEAL_DECAY = 0.5    # halve amplitude per 20ms gap frame → ~silent in ~6 frames (120ms)
    CONCEAL_FLOOR = 0.03   # below this, just send true 0xFF silence (inaudible, saves compute)

    def __init__(self, transport: BaseTransport, websocket: WebSocket, params: TransportParams, state: VobizCallState, **kwargs):
        super().__init__(params, **kwargs)
        self._transport = transport
        self._websocket = websocket
        self._state = state
        # 🎛️ Tunables. cushion = how much audio to bank before playing; underrun
        # budget = how many silence frames we'll bridge before giving up a starved
        # segment rather than splicing seconds of silence into a word.
        self._jitter_buffer_ms = int(os.environ.get("PEKVOICE_VOBIZ_JITTER_BUFFER_MS", "350"))
        self._underrun_silence_ms = int(os.environ.get("PEKVOICE_VOBIZ_UNDERRUN_SILENCE_MS", "300"))
        self._cushion_frames = max(1, math.ceil(self._jitter_buffer_ms / 20))
        self._max_buffer_wait_s = self._jitter_buffer_ms / 1000.0
        self._underrun_budget_frames = max(0, math.ceil(self._underrun_silence_ms / 20))
        self._mulaw_queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        # 🏁 Set when TTSStopped says the current utterance's audio is fully
        # delivered; cleared when a new utterance starts. Drives both halves of
        # the design: the start gate and "empty queue == clean end, not starve".
        self._producer_done = asyncio.Event()
        # ✋ Raised by a barge-in so the paced sender drops the audio it has
        # already buffered locally (not just the queue) and returns to IDLE.
        self._flush_requested = False
        # 🛡️ When True, we're mid-farewell on our way to hanging up — so ignore
        # barge-in interruptions entirely. The caller (or echo of our own goodbye)
        # talking over "…I am hanging up the call now" must NOT flush the tail:
        # we're ending the call regardless, so the line has to play to completion.
        self._protect_farewell = False
        self._playback_state = "IDLE"
        # 🧠 Last *real* μ-law frame we played — the timbre PLC-lite fades out of
        # (and back into) when the producer briefly starves us mid-word.
        self._last_real_frame: bytes | None = None
        # 🏎️ Resampler state threaded across an utterance's chunks (so audioop's
        # filter doesn't reset mid-word) + leftover μ-law bytes that didn't fill a
        # whole 160-byte frame last call (carried so we never drop sub-frame audio).
        self._resample_state = None
        self._mulaw_partial = b""
        self._sender_task = None
        self._sent_frames = 0
        self._sent_underrun_frames = 0
        self._last_sender_summary_at = 0.0
        self._last_queue_summary_at = 0.0

    async def start(self, frame: StartFrame):
        await super().start(frame)
        if not self._sender_task:
            self._sender_task = self.create_task(self._steady_play_audio_sender())
        logger.info(
            f"[vobiz] playAudio state machine enabled cushion_frames={self._cushion_frames} "
            f"({self._jitter_buffer_ms}ms) underrun_budget_frames={self._underrun_budget_frames} "
            f"({self._underrun_silence_ms}ms)"
        )

    async def stop(self, frame: EndFrame):
        await super().stop(frame)
        await self._stop_sender_task()

    async def cancel(self, frame: CancelFrame):
        await super().cancel(frame)
        await self._stop_sender_task()

    async def _stop_sender_task(self):
        if self._sender_task:
            await self._mulaw_queue.put(None)
            await self.cancel_task(self._sender_task)
            self._sender_task = None

    async def wait_until_spoken(self, *, start_timeout: float = 3.0, idle_gap: float = 0.14, max_total: float = 25.0) -> bool:
        """⏳🔊 Block until the audio we just queued has actually been *sent* to the
        carrier, so a hangup right after a farewell doesn't clip it.

        Why we need this: our paced sender (`_steady_play_audio_sender`) drains the
        μ-law queue one 20ms frame at a time, but `stop()` on an EndFrame cancels
        that sender *immediately* — any frames still buffered are dropped. So before
        we end the pipeline to hang up, the caller of this method (see
        `speak_then_hang_up` in server.py) waits here until the line goes quiet.

        Read-only on purpose: we never touch the carefully-tuned playback state
        machine. We key off `_sent_frames` (incremented on every real `send_text`)
        as a liveness signal — while audio is going out it climbs ~50/sec; once the
        utterance is fully delivered it stops. "Stopped climbing for `idle_gap`,
        queue empty, and producer marked done" == the farewell finished playing. ✅

        Returns True if we observed a clean drain, False if we hit `max_total`.
        """
        t0 = time.monotonic()
        # ── Phase 1: wait for playback to actually *begin* (first frame goes out).
        # Guards the pre-start race where producer_done is still set from the
        # previous utterance (e.g. the greeting) and the queue is momentarily empty.
        baseline = self._sent_frames
        while time.monotonic() - t0 < start_timeout and self._sent_frames == baseline:
            await asyncio.sleep(0.02)

        # ── Phase 2: wait for it to fully play out (sender goes quiet + queue empty).
        last_seen = self._sent_frames
        last_change_at = time.monotonic()
        while time.monotonic() - t0 < max_total:
            await asyncio.sleep(0.04)
            if self._sent_frames != last_seen:
                last_seen = self._sent_frames
                last_change_at = time.monotonic()
                continue
            quiet_for = time.monotonic() - last_change_at
            if quiet_for >= idle_gap and self._mulaw_queue.empty() and self._producer_done.is_set():
                logger.info(
                    f"[vobiz] 🔇 farewell drained — sent_frames={self._sent_frames} "
                    f"quiet_for={quiet_for*1000:.0f}ms"
                )
                return True
        logger.warning(
            f"[vobiz] ⏳ wait_until_spoken hit max_total={max_total}s "
            f"(sent_frames={self._sent_frames}, queue={self._mulaw_queue.qsize()}) — proceeding to hang up"
        )
        return False

    async def write_raw_audio_frames(self, frames: bytes):
        # 🔊 Pipecat gives us PCM16 @ 16 kHz. Vobiz playback is happiest with
        # telephony-native μ-law @ 8 kHz, one 160-byte frame every 20ms. We only
        # enqueue real audio here; boundary/silence decisions live in the sender.
        mulaw, self._resample_state = _resample_16k_to_mulaw_8k(frames, self._resample_state)
        # 🧩 Prepend last call's leftover, emit only whole 160-byte (20ms) frames,
        # and carry whatever's left so we never silently drop a sub-frame tail.
        buf = self._mulaw_partial + mulaw
        offset = 0
        while offset + 160 <= len(buf):
            await self._mulaw_queue.put(buf[offset : offset + 160])
            offset += 160
        self._mulaw_partial = buf[offset:]

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        if isinstance(frame, TTSStartedFrame):
            # 🎬 A new utterance's audio is starting to flow — producer is active.
            # Fresh resampler filter + no carried bytes from the previous utterance.
            self._producer_done.clear()
            self._resample_state = None
            self._mulaw_partial = b""
            # 🧹 Clear any *stale* barge-in flush flag. Here's the subtle race it
            # fixes: if the caller barges in while the sender is IDLE (previous
            # reply already finished), the sender has already run its IDLE-top
            # `_flush_requested = False` and is blocked waiting for the next frame —
            # so the barge-in's `_flush_requested = True` has nothing to flush and
            # instead *leaks into this new utterance*. The sender would buffer our
            # opening ~500ms cushion, hit the flush check on its first PLAYING
            # iteration, and throw those frames away — chopping the start of the
            # reply. A fresh TTSStarted means "this audio is wanted"; drop the flag.
            self._flush_requested = False
        elif isinstance(frame, TTSStoppedFrame):
            # 🏁 Producer has delivered everything for this utterance. Before we
            # raise `producer_done`, flush any carried sub-20ms tail by padding it
            # to one final μ-law frame. Without this, the last phoneme/tail can be
            # silently dropped — exactly the kind of "muffled goodbye" that makes
            # phone endings feel clipped. ☎️✂️
            if self._mulaw_partial:
                await self._mulaw_queue.put(self._mulaw_partial + (self.SILENCE_FRAME[: 160 - len(self._mulaw_partial)]))
                self._mulaw_partial = b""
            # "TTSStopped" is the min(cushion, TTSStopped) gate, and it tells the
            # sender that an empty queue now means a *clean end*.
            self._producer_done.set()
        elif isinstance(frame, StartInterruptionFrame):
            # 🛡️ Farewell guard: if we're already speaking the goodbye on the way
            # to a hangup, a barge-in here would flush the tail ("…I am hanging up
            # the call now") and our drain detector would then call it "spoken" and
            # cut the call early — exactly the clipped goodbye we saw in testing.
            # We're ending regardless, so DON'T flush the queued tail — keep playing.
            # BUT we still mark the producer done: the interrupt means no *new* audio
            # is coming (upstream TTS gets cancelled), so this lets wait_until_spoken
            # finish the instant the already-queued goodbye drains, instead of blocking
            # its full max_total (~25s) waiting for a TTSStoppedFrame that never comes.
            if self._protect_farewell:
                self._producer_done.set()
                logger.info("[vobiz] 🛡️ barge-in softened — keeping farewell audio, marking producer done so drain completes")
                return
            # ✋ Barge-in: stop feeding stale audio to the carrier. We clear our
            # local queue and let the sender fall back to IDLE. (Phase 2 will also
            # send a Vobiz `clearAudio` to flush audio already buffered downstream
            # at the carrier; clearing our queue is the strictly-safer minimum.)
            drained = self._drain_mulaw_queue()
            self._flush_requested = True
            self._producer_done.set()
            self._resample_state = None
            self._mulaw_partial = b""
            logger.info(f"[vobiz] ✋ barge-in — dropped {drained} queued μ-law frames, flushing playback")
        elif isinstance(frame, OutputAudioRawFrame):
            now = time.monotonic()
            if now - self._last_queue_summary_at >= 1.0:
                self._last_queue_summary_at = now
                logger.info(
                    f"[vobiz] assistant audio queued state={self._playback_state} "
                    f"bytes={len(frame.audio)} queue_frames={self._mulaw_queue.qsize()}"
                )

    def _drain_mulaw_queue(self) -> int:
        # 🧽 Empty the μ-law queue without blocking (used on barge-in). Returns the
        # number of real audio frames dropped, for the log.
        dropped = 0
        while True:
            try:
                item = self._mulaw_queue.get_nowait()
            except asyncio.QueueEmpty:
                return dropped
            if item is not None:
                dropped += 1

    def _drain_ready_frames(self, pending: list[bytes]) -> bool:
        # 🪣 Opportunistically move every frame already sitting in the queue into
        # `pending`. Returns True if a shutdown sentinel (None) was seen.
        while True:
            try:
                item = self._mulaw_queue.get_nowait()
            except asyncio.QueueEmpty:
                return False
            if item is None:
                return True
            pending.append(item)

    async def _steady_play_audio_sender(self):
        """The single paced consumer: one 20ms μ-law frame per 20ms. 🕒"""
        while True:
            # ───────────── IDLE: wait for the first frame of a new segment ──────
            # A flush only applies to playback that was in flight when the barge-in
            # landed; a brand-new segment must not inherit a stale flush flag.
            self._flush_requested = False
            self._playback_state = "IDLE"
            first = await self._mulaw_queue.get()
            if first is None:
                return
            pending: list[bytes] = [first]

            # ──────────── BUFFERING: bank a cushion, OR start early ─────────────
            # Leave when we have a cushion (margin for a bursty feed) OR the
            # producer is already done (short utterance — nothing left to wait
            # for) OR we've waited the cap (don't add unbounded latency). This is
            # the min(cushion, TTSStopped) gate.
            self._playback_state = "BUFFERING"
            buffer_started = time.monotonic()
            shutdown = False
            while (
                len(pending) < self._cushion_frames
                and not self._producer_done.is_set()
                and (time.monotonic() - buffer_started) < self._max_buffer_wait_s
            ):
                timeout = self._max_buffer_wait_s - (time.monotonic() - buffer_started)
                try:
                    item = await asyncio.wait_for(self._mulaw_queue.get(), timeout=max(0.0, timeout))
                except asyncio.TimeoutError:
                    break
                if item is None:
                    shutdown = True
                    break
                pending.append(item)
            if shutdown:
                return
            logger.info(
                f"[vobiz] ▶️ play start buffered_frames={len(pending)} "
                f"cushion={self._cushion_frames} producer_done={self._producer_done.is_set()} "
                f"waited_ms={(time.monotonic() - buffer_started) * 1000:.0f}"
            )

            # ──────────── PLAYING / DRAINING: steady 20ms cadence ───────────────
            self._playback_state = "PLAYING"
            next_send_at = time.monotonic()
            underrun_left = self._underrun_budget_frames
            # 🎚️ PLC-lite envelope: 1.0 = real speech at full level. It decays
            # while we're starved and ramps back to 1.0 when audio resumes, so the
            # waveform never *snaps* — that snap is what the ear hears as a crackle.
            conceal_gain = 1.0
            while True:
                if self._flush_requested:
                    # ✋ Barge-in mid-playback: drop everything we were about to
                    # say and go quiet immediately, back to IDLE for the new turn.
                    self._flush_requested = False
                    pending.clear()
                    break
                if pending:
                    raw = pending.pop(0)
                    if conceal_gain < 1.0:
                        # 🎚️ Coming out of a gap: fade the resumed speech up from
                        # exactly where the decay tail left off → continuous
                        # envelope, no resume click. Self-scaling: a short gap
                        # barely ramps; a long gap fades in fully.
                        frame = _scale_mulaw_frame(raw, conceal_gain, 1.0)
                        conceal_gain = 1.0
                    else:
                        frame = raw
                    self._last_real_frame = raw  # remember full-level timbre for next conceal
                    underrun_left = self._underrun_budget_frames  # reset on real audio
                else:
                    # Queue ran dry. First try to refill instantly...
                    if self._drain_ready_frames(pending):
                        return  # shutdown sentinel
                    if pending:
                        continue
                    # ...still empty. Why?
                    if self._producer_done.is_set():
                        # 🏁 Producer finished and we've played it all → clean end.
                        # No mid-word silence; just go quiet until the next turn.
                        self._playback_state = "DRAINING"
                        break
                    if underrun_left <= 0:
                        # 🛑 Sustained mid-utterance starvation: the feed is slower
                        # than real-time (the real network problem). Stop the
                        # segment cleanly instead of splicing seconds of silence
                        # into a word — and make the cause loud in the logs.
                        logger.warning(
                            "[vobiz] ⚠️ mid-utterance underrun exhausted budget — feed slower "
                            f"than real-time? stopping segment sent_underrun_frames={self._sent_underrun_frames}"
                        )
                        break
                    # 🩹 Brief, alarmed underrun bridge: keep the carrier fed across
                    # a *tiny* producer hiccup. Capped, and counted separately.
                    # PLC-lite: fade the last real frame toward silence instead of
                    # snapping to 0xFF. Below the floor it *is* silence, so we send
                    # the cheap 0xFF frame and skip the per-sample re-encode.
                    next_gain = max(0.0, conceal_gain * self.CONCEAL_DECAY)
                    if self._last_real_frame is None or next_gain < self.CONCEAL_FLOOR:
                        frame = self.SILENCE_FRAME
                        next_gain = 0.0
                    else:
                        frame = _scale_mulaw_frame(self._last_real_frame, conceal_gain, next_gain)
                    conceal_gain = next_gain
                    underrun_left -= 1
                    self._sent_underrun_frames += 1
                    logger.warning(
                        f"[vobiz] ⚠️ mid-utterance underrun: concealing (gain={conceal_gain:.2f}) "
                        f"budget_left={underrun_left}"
                    )

                if not await self._send_one_mulaw_frame(frame):
                    # ☎️ Caller hung up — the socket is gone, there's nobody to
                    # pace audio to. Stop cleanly instead of looping on a dead line.
                    return

                # ⏲️ Hold the 20ms cadence. If we fell behind (slow uplink), resync
                # to now rather than trying to send a burst we can't actually push.
                next_send_at += 0.02
                sleep_for = next_send_at - time.monotonic()
                if sleep_for > 0:
                    await asyncio.sleep(sleep_for)
                else:
                    next_send_at = time.monotonic()

                # Pull in anything that arrived while we slept.
                if self._drain_ready_frames(pending):
                    return

    async def _send_one_mulaw_frame(self, frame: bytes) -> bool:
        """Push one 20ms μ-law frame to Vobiz. Returns False if the caller is gone
        (socket already closed) so the pacer can stop cleanly. ☎️

        Why this guard exists: when a caller hangs up, Starlette/uvicorn has already
        sent `websocket.close`, so the very next `send_text` raises
        `RuntimeError: Unexpected ASGI message 'websocket.send', after sending
        'websocket.close'`. That used to bubble all the way up as an angry traceback
        on *every* hangup. A hangup isn't an error — it's the normal end of a call.
        """
        # 🚪 Fast path: if the peer already disconnected, don't even try to send.
        if self._websocket.application_state == WebSocketState.DISCONNECTED:
            return False
        payload = base64.b64encode(frame).decode("ascii")
        try:
            await self._websocket.send_text(
                json.dumps(
                    {
                        "event": "playAudio",
                        "media": {
                            "contentType": "audio/x-mulaw",
                            "sampleRate": 8000,
                            "payload": payload,
                        },
                    }
                )
            )
        except (WebSocketDisconnect, RuntimeError) as e:
            # 🧯 Lost the line between the state check and the send (classic race on
            # a fast hangup). Treat it as the call ending, not a crash.
            logger.info(f"[vobiz] peer gone mid-send, stopping pacer cleanly: {e}")
            return False
        self._sent_frames += 1
        now = time.monotonic()
        if now - self._last_sender_summary_at >= 1.0:
            self._last_sender_summary_at = now
            logger.info(
                f"[vobiz] playAudio sender state={self._playback_state} frames={self._sent_frames} "
                f"underrun_frames={self._sent_underrun_frames} queue_frames={self._mulaw_queue.qsize()}"
            )
        return True


class VobizTransport(BaseTransport):
    """Pipecat transport facade for Vobiz phone websockets. ☎️"""

    def __init__(self, websocket: WebSocket, params: TransportParams, greeting_text: str | None = None, on_hangup=None, input_name: str | None = None, output_name: str | None = None):
        super().__init__(input_name=input_name, output_name=output_name)
        self._params = params
        self._state = VobizCallState()
        # 🪝 on_hangup(call_id) fires once on teardown so the input side can tell
        # Vobiz to drop the PSTN leg. Threaded onto the input transport (it's the
        # side that already owns stop()/cancel() + the receive loop).
        self._input = VobizInputTransport(self, websocket, params, self._state, greeting_text=greeting_text, on_hangup=on_hangup, name=self._input_name)
        self._output = VobizOutputTransport(self, websocket, params, self._state, name=self._output_name)

    def input(self) -> VobizInputTransport:
        return self._input

    def output(self) -> VobizOutputTransport:
        return self._output


def _pcm16le_stats(audio: bytes) -> tuple[int, int]:
    if len(audio) < 2:
        return 0, 0
    even = audio[: len(audio) - (len(audio) % 2)]
    samples = struct.unpack("<" + "h" * (len(even) // 2), even)
    if not samples:
        return 0, 0
    peak = max(abs(s) for s in samples)
    rms = int(math.sqrt(sum(s * s for s in samples) / len(samples)))
    return rms, peak


def _pcm16_sample_to_mulaw(sample: int) -> int:
    # 📞 G.711 μ-law encoder. Small and dependency-free for the prototype.
    bias = 0x84
    clip = 32635
    sign = 0x80 if sample < 0 else 0
    if sample < 0:
        sample = -sample
    sample = min(sample, clip) + bias

    exponent = 7
    mask = 0x4000
    while exponent > 0 and not (sample & mask):
        exponent -= 1
        mask >>= 1
    mantissa = (sample >> (exponent + 3)) & 0x0F
    return (~(sign | (exponent << 4) | mantissa)) & 0xFF


def _mulaw_to_pcm16_sample(mu: int) -> int:
    # 📞 G.711 μ-law decoder (canonical Sun reference), the inverse of the
    # encoder above. Needed so PLC-lite can fade a μ-law frame in the *linear*
    # domain — scaling μ-law codes directly would be nonsense (it's logarithmic).
    mu = ~mu & 0xFF
    t = ((mu & 0x0F) << 3) + 0x84
    t <<= (mu & 0x70) >> 4
    return (0x84 - t) if (mu & 0x80) else (t - 0x84)


def _scale_mulaw_frame(frame: bytes, start_gain: float, end_gain: float) -> bytes:
    # 🎚️ Decode → apply a linear gain ramp (start_gain → end_gain across the 160
    # samples) → re-encode. start==end gives a flat attenuation; a ramp gives a
    # smooth fade. This is the heart of PLC-lite's click-free envelope. Cheap:
    # 160 samples, and only runs while we're actually starved.
    n = len(frame)
    if n == 0:
        return frame
    out = bytearray(n)
    step = (end_gain - start_gain) / n
    for i in range(n):
        gain = start_gain + step * i
        out[i] = _pcm16_sample_to_mulaw(int(_mulaw_to_pcm16_sample(frame[i]) * gain))
    return bytes(out)


def _resample_16k_to_mulaw_8k(pcm16_little: bytes, state):
    # 🏎️ The fast path: downsample 16k→8k *with* an anti-alias filter and μ-law
    # encode, both in C (audioop). `state` threads ratecv's filter memory across an
    # utterance's chunks so boundaries don't click. Returns (mulaw_bytes, new_state).
    # This is what moved the resample off the event loop's hot path — the change
    # that confirms whether residual jitter was ours rather than Deepgram's. 🔬
    if not _HAVE_AUDIOOP:
        return _pcm16le_16k_to_mulaw_8k_pure(pcm16_little), None
    pcm8k, state = audioop.ratecv(pcm16_little, 2, 1, 16000, 8000, state)
    return audioop.lin2ulaw(pcm8k, 2), state


def _pcm16le_16k_to_mulaw_8k_pure(pcm16_little: bytes) -> bytes:
    # 🐌 Fallback only (Python 3.13+ where audioop is gone): naive decimation (no
    # anti-alias filter) + per-sample μ-law in Python. Kept for resilience; the C
    # path above is preferred whenever audioop exists.
    out = bytearray()
    sample_count = len(pcm16_little) // 2
    for sample_index in range(0, sample_count, 2):
        sample = struct.unpack_from("<h", pcm16_little, sample_index * 2)[0]
        out.append(_pcm16_sample_to_mulaw(sample))
    return bytes(out)
