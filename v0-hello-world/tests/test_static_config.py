#!/usr/bin/env python3
"""🧪 Tiny static checks for the pekvoice v0 prototype.

This repo intentionally has no big test harness, but these tests catch the
exact class of regressions that broke the browser button:

- accidentally reintroducing the Pipecat browser SDK CDN imports
- losing the direct WebSocket URL builder for /pekvoice
- removing the hand-rolled protobuf helpers the raw FastAPI websocket needs

Run from pekvoice/v0-hello-world with:
    python3 -m unittest discover -s tests
"""

from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]
CLIENT_HTML = ROOT / "client.html"
SERVER_PY = ROOT / "server.py"


class PekvoiceStaticSmokeTests(unittest.TestCase):
    def test_client_uses_hand_rolled_websocket_not_brittle_cdn_sdk(self):
        html = CLIENT_HTML.read_text()
        self.assertIn("new WebSocket(wsUrl)", html)
        self.assertIn("encodeAudioFrame", html)
        self.assertIn("decodeAudioFrame", html)
        self.assertNotIn('from "https://esm.sh/@pipecat-ai/client-js', html)
        self.assertNotIn('from "https://esm.sh/@pipecat-ai/websocket-transport', html)

    def test_client_builds_hosted_pekvoice_wss_url(self):
        html = CLIENT_HTML.read_text()
        self.assertIn("/pekvoice", html)
        self.assertIn("wss:", html)
        self.assertIn("ws://localhost:8765/ws", html)

    def test_server_serves_client_and_health_endpoint(self):
        server = SERVER_PY.read_text()
        self.assertIn('FileResponse("/app/client.html")', server)
        self.assertIn('@app.websocket("/ws")', server)
        self.assertIn('@app.get("/healthz")', server)
        self.assertIn('@app.post("/mark-stop")', server)


if __name__ == "__main__":
    unittest.main()
