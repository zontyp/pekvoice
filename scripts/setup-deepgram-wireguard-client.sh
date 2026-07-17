#!/usr/bin/env bash
# 🎙️ Deepgram egress WireGuard CLIENT setup — run this on the pekvoice VPS.
#
# Usage:
#   sudo ./scripts/setup-deepgram-wireguard-client.sh '<SERVER_PUBLIC_KEY>' '<SERVER_ENDPOINT_IP_OR_HOST:51820>'
#
# It brings up wg0 but does NOT route all traffic through it. Instead it installs
# a tiny route refresher that sends only api.deepgram.com IPv4s through wg0.

set -euo pipefail

SERVER_PUBLIC_KEY="${1:-}"
SERVER_ENDPOINT="${2:-}"
WG_ADDR="${WG_ADDR:-10.77.0.2/24}"
SERVER_TUNNEL_IP="${SERVER_TUNNEL_IP:-10.77.0.1}"

if [[ -z "$SERVER_PUBLIC_KEY" || -z "$SERVER_ENDPOINT" ]]; then
  echo "Usage: sudo $0 '<SERVER_PUBLIC_KEY>' '<SERVER_ENDPOINT_IP_OR_HOST:51820>'" >&2
  exit 1
fi

if [[ $EUID -ne 0 ]]; then
  echo "❌ Run with sudo/root" >&2
  exit 1
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y wireguard-tools

install -d -m 700 /etc/wireguard
if [[ ! -f /etc/wireguard/pekvoice-client.key ]]; then
  wg genkey > /etc/wireguard/pekvoice-client.key
  chmod 600 /etc/wireguard/pekvoice-client.key
  wg pubkey < /etc/wireguard/pekvoice-client.key > /etc/wireguard/pekvoice-client.pub
fi
CLIENT_PRIVATE_KEY="$(cat /etc/wireguard/pekvoice-client.key)"

cat > /etc/wireguard/wg0.conf <<EOF
[Interface]
Address = ${WG_ADDR}
PrivateKey = ${CLIENT_PRIVATE_KEY}
Table = off

[Peer]
PublicKey = ${SERVER_PUBLIC_KEY}
Endpoint = ${SERVER_ENDPOINT}
AllowedIPs = 0.0.0.0/0
PersistentKeepalive = 25
EOF
chmod 600 /etc/wireguard/wg0.conf

systemctl enable --now wg-quick@wg0

install -m 755 /home/appuser/pekvoice/scripts/route-deepgram-via-wg.sh /usr/local/sbin/route-deepgram-via-wg
cat > /etc/systemd/system/route-deepgram-via-wg.service <<'EOF'
[Unit]
Description=Route Deepgram API IPv4s through WireGuard
After=network-online.target wg-quick@wg0.service
Wants=network-online.target

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/route-deepgram-via-wg
EOF

cat > /etc/systemd/system/route-deepgram-via-wg.timer <<'EOF'
[Unit]
Description=Refresh Deepgram WireGuard routes every 5 minutes

[Timer]
OnBootSec=20sec
OnUnitActiveSec=5min
Unit=route-deepgram-via-wg.service

[Install]
WantedBy=timers.target
EOF

systemctl daemon-reload
systemctl enable --now route-deepgram-via-wg.timer
systemctl start route-deepgram-via-wg.service

echo ""
echo "✅ WireGuard client is up and Deepgram routes are installed"
echo "Client public key: $(cat /etc/wireguard/pekvoice-client.pub)"
echo "Test: curl -Iv --max-time 10 https://api.deepgram.com/v1/projects"
