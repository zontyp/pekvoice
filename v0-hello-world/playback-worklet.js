// 🔊 Pekvoice playback worklet — continuous, gap-resistant speaker output.
//
// The old browser playback path created one tiny AudioBufferSourceNode per TTS
// chunk and scheduled them back-to-back on the Web Audio clock. Two things tore:
//   1. Each ~16kHz buffer was resampled to the context rate INDEPENDENTLY, so the
//      resampler's interpolation reset at every chunk edge → periodic seams.
//   2. If a chunk arrived a hair late, the scheduled clock slipped past "now" and
//      we punched a silent hole (then re-cushioned, doubling the gap).
//
// This worklet fixes both by being the single, continuous audio producer. The main
// thread ships raw PCM samples here; we hold them in a FIFO and emit a CONTINUOUS
// stream at the context's native rate using ONE fractional read pointer that carries
// across process() calls — no per-chunk seams. A short network stall just shrinks the
// buffer (and, worst case, emits a tiny re-priming silence) instead of tearing. 🧈

class PekvoicePlaybackWorklet extends AudioWorkletProcessor {
    constructor(options) {
        super();
        const opts = (options && options.processorOptions) || {};
        // 📥 TTS arrives at 16kHz; `sampleRate` here is the AudioContext's native
        // rate (a valid AudioWorkletGlobalScope global). ratio = input samples
        // consumed per output sample → <1 because we upsample 16k → 44.1/48k.
        this._inRate = opts.inputSampleRate || 16000;
        this._ratio = this._inRate / sampleRate;

        // 🧈 Jitter cushion: don't start playing a fresh stream until this many INPUT
        // samples are buffered, so the opening stretch has slack to ride out network
        // jitter. ~200ms @ 16kHz = 3200 samples. Re-armed after every underflow/flush.
        this._primeSamples = Math.round(((opts.cushionMs || 200) / 1000) * this._inRate);

        // FIFO of Float32Array input chunks + a running available-sample count.
        this._queue = [];
        this._queued = 0;
        this._head = null;     // chunk currently being drained
        this._headPos = 0;     // integer read index within _head

        // Interpolation state that survives across process() blocks → seamless.
        this._s0 = 0;          // current input sample
        this._s1 = 0;          // next input sample
        this._frac = 0;        // fractional position between _s0 and _s1, in [0,1)
        this._priming = true;  // buffering up to _primeSamples before we emit
        this._underflows = 0;

        this.port.onmessage = (e) => {
            const d = e.data;
            if (d.type === "flush") {
                // ✋ Barge-in: drop everything still queued and re-prime so the next
                // reply starts clean. (Main thread does the audible declick fade.)
                this._queue = [];
                this._queued = 0;
                this._head = null;
                this._headPos = 0;
                this._frac = 0;
                this._priming = true;
                return;
            }
            // 🎵 d.samples is a transferred Float32Array of 16kHz mono PCM.
            this._queue.push(d.samples);
            this._queued += d.samples.length;
        };
    }

    // 🪣 Pull the next INPUT sample (16kHz) off the FIFO, or null if we've run dry.
    _pull() {
        while (!this._head || this._headPos >= this._head.length) {
            if (this._queue.length === 0) return null;
            this._head = this._queue.shift();
            this._headPos = 0;
        }
        this._queued--;
        return this._head[this._headPos++];
    }

    process(inputs, outputs) {
        // ⚠️ Signature is process(inputs, outputs, parameters) — we're a SOURCE node
        // (numberOfInputs: 0), so we write into outputs[0][0], the first output channel.
        const out = outputs[0] && outputs[0][0];
        if (!out) return true;

        // 🧈 Priming: stay silent until we've buffered the cushion, then seed the
        // interpolation pair and start emitting.
        if (this._priming) {
            if (this._queued < this._primeSamples) {
                out.fill(0);
                return true;
            }
            const a = this._pull();
            this._s0 = a === null ? 0 : a;
            const b = this._pull();
            this._s1 = b === null ? this._s0 : b;
            this._frac = 0;
            this._priming = false;
        }

        for (let i = 0; i < out.length; i++) {
            // Linear interpolation between the two held input samples.
            out[i] = this._s0 + (this._s1 - this._s0) * this._frac;
            this._frac += this._ratio;
            // Advance the input window whenever we've crossed a whole input sample.
            // (ratio < 1 for upsampling, so this runs 0–1 times per output sample.)
            while (this._frac >= 1) {
                this._frac -= 1;
                const n = this._pull();
                if (n === null) {
                    // 🫧 Ran dry mid-block: silence the remainder of THIS block, re-prime
                    // so we rebuild a cushion before resuming (prevents underflow cascades),
                    // and tell the main thread for DevTools visibility. Rare on localhost.
                    for (let j = i; j < out.length; j++) out[j] = 0;
                    this._underflows++;
                    this._priming = true;
                    this.port.postMessage({ type: "underflow", count: this._underflows });
                    return true;
                }
                this._s0 = this._s1;
                this._s1 = n;
            }
        }
        return true;
    }
}

registerProcessor("pekvoice-playback-worklet", PekvoicePlaybackWorklet);
