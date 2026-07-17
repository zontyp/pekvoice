# 🐳 pekvoice v0 — slim Python image with Pipecat + Deepgram + OpenAI
#
# Silero VAD pulls in torch (~700 MB) which dominates the image size.
# That's fine for a prototype; if it ever matters we can swap to webrtcvad
# or strip torch's CUDA wheels in v1.

FROM python:3.11-slim

# 🛠️ system deps for audio + native wheels
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        libsndfile1 \
        ffmpeg \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 📦 Python deps first so Docker can cache them across code changes
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# 📁 App code
COPY server.py .
COPY vobiz_transport.py .
COPY client.html .
COPY worklet-processor.js .
COPY playback-worklet.js .
COPY pekzho-logo.png .

# 🌐 WebSocket port the server binds on
EXPOSE 8765

# 🔑 Env vars are passed at `docker run` time via --env-file
ENV PORT=8765
CMD ["python", "-u", "server.py"]
