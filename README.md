# PekVoice

PekVoice is the voice demo/service for PekZho, built around the `v0-hello-world` realtime voice app and Vobiz/Pipecat experiments.

## Demo

Try it here:

https://pekzho.com/pekvoice

## Repo layout

- `v0-hello-world/` — current PekVoice web/audio service code.
- `Vobiz-X-Pipecat/` — Vobiz + Pipecat integration experiment.
- `scripts/` — networking/WireGuard helper scripts for Deepgram routing tests.
- `ascii_diagrams/` — architecture and call-flow notes.

## Local run

Runtime secrets are intentionally not committed. Use a local env file such as `vobiz.env`, then run:

```bash
./run-pekvoice.sh
```
