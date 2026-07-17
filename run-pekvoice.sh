#!/usr/bin/env bash
# 🎙️ pekvoice — build + (re)run the v0 hello-world container.
#
# Single source of truth for the docker run invocation. Idempotent:
# safe to re-run any time you've changed code or env vars.
#
# Usage:
#   ./run-pekvoice.sh              # rebuild image + restart container
#   ./run-pekvoice.sh --no-build   # restart only (env-file edits)

set -euo pipefail

CONTAINER="pekvoice"
IMAGE="pekvoice:latest"
PORT="${PEKVOICE_PORT:-8765}"
ENV_FILE="${PEKVOICE_ENV_FILE:-$HOME/.pekvoice.env}"
REPO_ROOT="$(cd "$(dirname "$0")" && pwd)"
LOG_DIR="${PEKVOICE_LOG_DIR:-$REPO_ROOT/logs/pekvoice}"

mkdir -p "$LOG_DIR"

cd "$REPO_ROOT/v0-hello-world"

# 🔑 sanity-check the env file exists before we try to mount it
if [[ ! -f "$ENV_FILE" ]]; then
    echo "❌ env file not found at $ENV_FILE"
    echo "   Copy v0-hello-world/.env.example to $ENV_FILE and fill in keys."
    exit 1
fi

# 🏗️ build (skip with --no-build for env-only changes)
if [[ "${1:-}" != "--no-build" ]]; then
    echo "🏗️  building image $IMAGE …"
    docker build -t "$IMAGE" .
fi

# 🧹 stop old container if it exists; -f makes it idempotent on first run
echo "🧹 tearing down old $CONTAINER (if any) …"
docker rm -f "$CONTAINER" >/dev/null 2>&1 || true

# 🚀 launch fresh
echo "🚀 starting $CONTAINER on :$PORT …"
docker run -d \
    --name "$CONTAINER" \
    --restart unless-stopped \
    --network openclaw-net \
    -p "127.0.0.1:${PORT}:8765" \
    --env-file "$ENV_FILE" \
    -e PEKVOICE_LOG_DIR=/logs \
    -v "$LOG_DIR:/logs" \
    "$IMAGE"

# 📜 first few log lines so you can sanity-check it came up
sleep 1
echo "📜 first 10 log lines:"
docker logs "$CONTAINER" 2>&1 | head -n 10

echo ""
echo "✅ pekvoice is up. Open client.html in a browser (or visit http://localhost:$PORT/)"
echo "   Browser will connect to ws://localhost:$PORT/ws by default."
echo "   Persistent logs: $LOG_DIR/pekvoice.log"
