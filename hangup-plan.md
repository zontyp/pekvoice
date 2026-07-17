# Pekvoice — Call Hangup (`end_call` tool + 90-second safety cap)

> Status: **implemented** in `v0-hello-world/` (run via `./run-pekvoice.sh`).
> Pipecat is pinned to **`pipecat-ai==0.0.59`** (classic 0.0.x tool API). The live
> LLM is Groq `llama-3.3-70b-versatile` (OpenAI-compatible, supports tool-calling).
> `Vobiz-X-Pipecat/` is reference-only — not used.

## Context

Outbound Vobiz phone calls connect and converse, but the agent never hung up — the
phone route `/vobiz/ws` had no duration cap and no way to end a call. Now a phone
call ends cleanly two ways, both of which **speak a line, let it finish, then
terminate the call via the Vobiz REST hangup API**:

1. **LLM-driven (primary), per-agent.** The "when do I hang up?" rule lives on the
   agent, not globally. The `pekvoice` (Appointments) agent's `hangup_directive`
   says: once it has **both the appointment day and the time**, call the `end_call`
   tool, passing an LLM-authored farewell with the real day/time filled in (e.g.
   *"Thank you for booking your appointment on Monday at 3 PM. Goodbye for now. I am
   hanging up the call now."*). We speak it, drain it, then hang up. Agents without a
   `hangup_directive` (hotel, visit, dynamic) get **no** end_call tool — they'll add
   their own trigger later. **Note:** the day/time "check" is the LLM's judgment over
   the conversation (driven by the directive), not a server-side parse.
2. **90-second hard cap.** A timer started at connect; if it fires the agent speaks
   a fixed time-limit line (*"The allowed time limit on this call is completed, so I
   am hanging up the call now. Our team will get back to you."*), drains it, then
   hangs up — with a hard fallback DELETE if the drain stalls.

**Vobiz hangup endpoint:** `DELETE {VOBIZ_API_BASE}/Account/{auth_id}/Call/{call_uuid}/`
with `X-Auth-ID` + `X-Auth-Token`, no body → `204 No Content` (`404` = already gone).

## Key design decisions

- **Farewell is a tool *argument*.** OpenAI/Groq chat-completions reliably emit
  *either* spoken text *or* a tool call per turn — not both in a guaranteed order.
  Passing the line through `end_call(farewell_message=…)` makes "speak, then hang
  up" deterministic, and the LLM writes it in Hindi automatically on `?lang=hi`.
- **Speak → drain → DELETE.** A naive `EndFrame` right after the farewell would
  clip it: `VobizOutputTransport.stop()` cancels the paced μ-law sender without
  draining. So we wait until the line has actually been *sent* before ending.
- **DELETE is authoritative and lives in teardown.** The PSTN leg only drops on the
  REST DELETE (closing our websocket doesn't). Firing it from transport teardown
  means *any* end path — `end_call`, the 90s cap, or the caller hanging up — hangs
  up the call. Idempotent, so it goes out exactly once.
- **Phone-only token bump.** `max_tokens=40` (tuned for browser latency) would
  truncate the farewell tool-argument (worse in Hindi). The phone pipeline uses
  `PEKVOICE_VOBIZ_LLM_MAX_TOKENS` (default 220). The cap only bites when the model
  wants more tokens, so normal short replies are unaffected.

## What changed (as built)

### `v0-hello-world/server.py`
- **Imports:** added `TTSSpeakFrame`, `FunctionCallResultProperties` (both from
  `pipecat.frames.frames`).
- **Config block** (after `GREETING`): `PEKVOICE_VOBIZ_HANGUP_SECONDS` (90),
  `PEKVOICE_VOBIZ_LLM_MAX_TOKENS` (220), `DEFAULT_FAREWELL`,
  `PEKVOICE_VOBIZ_CAP_MESSAGE` / `…_HI`, `END_CALL_DIRECTIVE`, and the `END_CALL_TOOL`
  schema (one required string arg `farewell_message`).
- **Helpers** (after `_call_vobiz_outbound`):
  - `_delete_vobiz_call_sync(call_id)` — blocking DELETE, mirrors the outbound style.
  - `hang_up_vobiz_call(call_id, reason)` — idempotent (`_HUNG_UP_CALLS` set), runs
    the DELETE via `asyncio.to_thread`, treats `204`/`404` as success, never raises.
  - `speak_then_hang_up(task, transport, text)` — `queue_frame(TTSSpeakFrame(text))`
    → `transport.output().wait_until_spoken()` → `task.stop_when_done()`.
- **Per-agent gating:** the `pekvoice` agent bundle gains a `hangup_directive`
  field (= `END_CALL_DIRECTIVE`). `build_voice_pipeline_task` computes
  `can_hang_up = is_vobiz and agent.get("hangup_directive")`; **everything** below is
  gated on it, so only agents that opt in get the tool + token bump.
- **`build_voice_pipeline_task` (when `can_hang_up`):** raises `max_tokens`, appends
  the agent's `hangup_directive`, `context.set_tools([END_CALL_TOOL])`, and
  `llm.register_function("end_call", _end_call)` after the task is built. The handler
  captures `task` + `transport`, returns the tool result with
  `FunctionCallResultProperties(run_llm=False)`, then `speak_then_hang_up(...)`.
  Agents without a directive keep `max_tokens=40` and no tool.
- **Where the day/time "check" happens:** nowhere in Python — it's the LLM's call,
  made each turn against the `hangup_directive`. The server only runs once the model
  emits `end_call`.
- **`build_vobiz_pipeline_task`:** builds `VobizTransport(on_hangup=…)` and now
  returns `(task, tts, transport)`.
- **`/vobiz/ws` route:** races `runner.run(task)` against
  `sleep(PEKVOICE_VOBIZ_HANGUP_SECONDS)`. Timer win → `speak_then_hang_up(cap line
  by lang)` then `await` the runner with a 10s `wait_for` fallback that forces
  `hang_up_vobiz_call(...)`. Runner win → cancel the timer. Existing
  `kill_tts_reconnect_loop(tts)` cleanup preserved.

### `v0-hello-world/vobiz_transport.py`
- **`VobizInputTransport`:** new `on_hangup` param; `stop()`/`cancel()` call
  `_fire_hangup_once()` → `on_hangup(self._state.call_id)` (guarded, once).
- **`VobizOutputTransport.wait_until_spoken()`:** read-only drain detector. Phase 1
  waits for playback to start (first sent frame past baseline); phase 2 waits until
  `_sent_frames` stops climbing for ~140 ms *and* the μ-law queue is empty *and*
  `_producer_done` is set. No changes to the playback state machine.
- **`VobizTransport`:** new `on_hangup` param threaded to the input transport.

## Flow diagrams

### ① LLM `end_call` — say farewell, THEN hang up
```
 caller: "3 PM"  ─▶  LLM (day+time) ─one turn─▶ end_call(farewell_message="…<day>…<time>…")
                                                      │
   _end_call handler:                                 ▼
     result_callback(run_llm=False)            (no follow-up LLM turn)
     speak_then_hang_up(task, transport, farewell):
        1. queue_frame(TTSSpeakFrame(farewell)) ─▶ caller HEARS the goodbye
        2. transport.output().wait_until_spoken() ─▶ blocks until fully SENT (no clip)
        3. task.stop_when_done()                ─▶ EndFrame → VobizInputTransport.stop()
                          on_hangup(call_id) → hang_up_vobiz_call() ──DELETE──▶ Vobiz (204)
```

### ② 90-second cap — announce, THEN cut
```
 /vobiz/ws:  runner_task  vs  sleep(90)   →  asyncio.wait(FIRST_COMPLETED)
   timer wins:
     speak_then_hang_up(task, transport, CAP_MESSAGE[lang])  → caller HEARS it → drain → DELETE
     await runner_task (wait_for 10s)
        └─ on timeout → hang_up_vobiz_call(call_id, "duration-cap-fallback") + cancel
   runner wins (caller/LLM already ended) → cancel the timer
```

### ③ One DELETE per call (idempotent)
```
 LLM end_call ─┐
 90s cap ──────┼─▶ first path adds call_id to _HUNG_UP_CALLS and sends DELETE
 caller drop ──┘     later teardown paths see it's already done → no-op
                     ( + 404 from Vobiz is treated as success, so any race is harmless )
```

## Configuration (env, all optional)

| Var | Default | Meaning |
| --- | --- | --- |
| `PEKVOICE_VOBIZ_HANGUP_SECONDS` | `90` | Hard cap before the spoken time-limit hangup |
| `PEKVOICE_VOBIZ_LLM_MAX_TOKENS` | `220` | Phone-only LLM token cap (room for the tool arg) |
| `PEKVOICE_VOBIZ_CAP_MESSAGE` | (English line) | Spoken at the cap (English calls) |
| `PEKVOICE_VOBIZ_CAP_MESSAGE_HI` | (Hindi line) | Spoken at the cap (`?lang=hi` calls) |

`VOBIZ_AUTH_ID` / `VOBIZ_AUTH_TOKEN` / `VOBIZ_API_BASE` (already present) drive the DELETE.

## Verification

- ✅ **Syntax** (`py_compile`) and **clean container boot** after `./run-pekvoice.sh`.
- ✅ **In-process build check:** vobiz pipeline registers `end_call`, `max_tokens=220`,
  `on_hangup` wired, `wait_until_spoken` present; browser pipeline has **no** tool and
  keeps `max_tokens=40`.
- ⏳ **Live call (do this on a real call):**
  1. Place an outbound call, give a day + time → agent speaks the full goodbye, the
     caller hears it completely, call drops; logs show `📞🔚 end_call invoked` then
     `☎️🔚 Vobiz hangup … status=204`.
  2. Stall past 90s → agent speaks the time-limit line, then the call drops.
  3. `?lang=hi` → farewell / cap line spoken in Hindi, still hangs up.
  4. Confirm exactly one DELETE per call (a late `404` is logged, not an error).
  5. **call_id check (main unknown):** if Vobiz `404`s a *live* call, the
     `start`-event `callId` differs from the REST `call_uuid` — capture the
     `call_uuid` from the `/start` response and thread it into the `/vobiz/ws` query
     string instead.
- ✅ **Browser untouched:** `client.html` sessions get no `end_call` tool and no directive.
