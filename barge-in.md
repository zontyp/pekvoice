# Barge-in test cases 🧪☎️

These tests verify that a caller can interrupt Ava safely, and that old audio from an interrupted turn does not play late.

## What to watch in logs

Useful log lines:

```text
assistant long filler spoken: ...
assistant short filler spoken: ...
assistant real spoken: ...
tts turn guard reset on user speech generation=...
tts turn guard saw interruption generation=...
abandoning pending REST reply after barge-in reason=...
[vobiz] ✋ barge-in — dropped ... queued μ-law frames, flushing playback
```

Success means: after a barge-in, the interrupted turn should not continue with stale fillers or stale real answer audio.

---

## Test 1 — Barge in during cached greeting

### Steps

1. Place a call.
2. As soon as Ava starts the cached greeting, speak over it:

```text
Book an appointment.
```

### Expected caller experience

- Greeting stops quickly.
- Ava proceeds with appointment booking.

### Expected logs

```text
assistant real spoken: 'Hello, this is Ava from Pekvoice. How can I help you?'
[vobiz] ✋ barge-in — dropped ... queued μ-law frames, flushing playback
stt final transcript text='Book an appointment.'
```

### Failure signs

- Greeting keeps playing over the caller.
- Ava ignores the interruption.

---

## Test 2 — Barge in during long filler on cache miss

### Steps

1. Trigger a cache-miss answer, e.g. say:

```text
Book an appointment.
```

2. When Ava says a filler like:

```text
One moment while I get that ready for you.
```

interrupt with:

```text
Actually tomorrow.
```

### Expected caller experience

- Filler stops or finishes quickly.
- The old answer should not play.
- Ava should respond to the new user input.

### Expected logs

```text
assistant long filler spoken: ...
tts turn guard saw interruption generation=...
[vobiz] ✋ barge-in — dropped ... queued μ-law frames, flushing playback
abandoning pending REST reply after barge-in reason=...
stt final transcript text='Actually tomorrow.'
```

### Must not happen

After the interruption, logs should not show the old answer playing:

```text
assistant real spoken: '<old pre-interruption answer>'
```

---

## Test 3 — Barge in after filler but before REST answer

### Steps

1. Trigger a cache-miss answer.
2. Let the long filler fully finish.
3. During the pause before the real answer, speak:

```text
No, make it Saturday.
```

### Expected caller experience

- No stale answer from before the correction.
- Ava handles the correction as the next turn.

### Expected logs

```text
assistant long filler spoken: ...
tts turn guard reset on user speech generation=...
abandoning pending REST reply after barge-in reason=after_long_filler
```

Possible reason values may vary, for example:

```text
after_long_filler
before_recheck
during_recheck_wait
before_real_audio
```

Any of these are fine if the old answer does not play.

---

## Test 4 — Barge in during real REST answer

### Steps

1. Complete day/time normally until Ava starts confirming, e.g.:

```text
Your appointment is confirmed for tomorrow at 1PM.
```

2. Interrupt while that real answer is playing:

```text
Wait, make it 2PM.
```

### Expected caller experience

- Confirmation audio stops quickly.
- Ava processes the correction.

### Expected logs

```text
assistant real spoken: 'Your appointment is confirmed ...'
[vobiz] ✋ barge-in — dropped ... queued μ-law frames, flushing playback
stt final transcript text='Wait, make it 2PM.'
```

### Failure signs

- Old confirmation continues over the correction.
- Ava books the old time and ignores the correction.

---

## Test 5 — Barge in during cached repeated answer

### Steps

1. Ask the same summary twice so it becomes a cache hit, e.g.:

```text
What appointment have you booked?
```

2. During cached playback, interrupt:

```text
Cancel that, change it to Sunday.
```

### Expected logs

```text
tts cache HIT key=...
assistant real spoken: ...
[vobiz] ✋ barge-in — dropped ... queued μ-law frames, flushing playback
stt final transcript text='Cancel that, change it to Sunday.'
```

### Failure signs

- Cached audio continues after interruption.
- The correction is not heard.

---

## Test 6 — No barge-in, normal cache miss still works

### Steps

1. Trigger a cache miss.
2. Do not interrupt.

### Expected caller experience

```text
neutral filler → real answer
```

### Expected logs

```text
assistant long filler spoken: ...
assistant real spoken: ...
dg-rest tts audio bytes=... synth_ms=...
```

### Failure signs

- Filler plays, but real answer never plays.
- REST answer is abandoned despite no user speech.

---

## Test 7 — No filler after real answer in same turn

### Steps

1. Trigger a cache miss.
2. Do not interrupt.
3. Listen after the real answer finishes.

### Expected caller experience

- Once the real answer plays, no extra filler should play for that same user turn.

### Expected logs

Expected order:

```text
assistant long filler spoken: ...
assistant real spoken: ...
```

Must not see another filler after real spoken for that turn:

```text
assistant short filler spoken: ...
```

---

## Quick pass criteria ✅

A run passes if:

- cached greeting can be interrupted,
- cached repeated answer can be interrupted,
- filler can be interrupted,
- pending REST answer is abandoned after filler barge-in,
- real REST answer can be interrupted,
- no stale old answer plays after user correction,
- normal no-interruption cache miss still plays filler then real answer.
