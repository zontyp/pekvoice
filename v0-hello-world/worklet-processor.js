// 🎙️ Pekvoice mic capture worklet
// Runs on the browser audio rendering thread so mic chunk timing does not depend
// on main-thread UI/WebSocket work. We batch 1024 input samples (~21ms @ 48kHz)
// to match the previous ScriptProcessor latency target, but with less jitter.

class PekvoicePCMWorkletProcessor extends AudioWorkletProcessor {
    constructor(options) {
        super();
        const opts = options.processorOptions || {};
        this._batchSize = opts.batchSize || 1024;
        this._buffer = new Float32Array(this._batchSize);
        this._offset = 0;
    }

    process(inputs) {
        const input = inputs[0] && inputs[0][0];
        if (!input) return true;

        let cursor = 0;
        while (cursor < input.length) {
            const toCopy = Math.min(this._batchSize - this._offset, input.length - cursor);
            this._buffer.set(input.subarray(cursor, cursor + toCopy), this._offset);
            this._offset += toCopy;
            cursor += toCopy;

            if (this._offset >= this._batchSize) {
                const chunk = this._buffer;
                this.port.postMessage({ samples: chunk, sampleRate }, [chunk.buffer]);
                this._buffer = new Float32Array(this._batchSize);
                this._offset = 0;
            }
        }

        return true;
    }
}

registerProcessor("pekvoice-pcm-worklet", PekvoicePCMWorkletProcessor);
