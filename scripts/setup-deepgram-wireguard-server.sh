#!/usr/bin/env bash
# 🌉 Deepgram egress WireGuard SERVER setup — run this on the working/other VPS.
#
# Usage:
#   sudo ./setup-deepgram-wireguard-server.sh '<CLIENT_PUBLIC_KEY>'
#
# It creates wg0 at 10.77.0.1/24, enables NAT, and prints the SERVER_PUBLIC_KEY
# that the pekvoice VPS needs.

set -euo pipefail

CLIENT_PUBLIC_KEY="${1:-}"
WG_PORT="${WG_PORT:-51820}"
WG_NET="${WG_NET:-10.77.0.1/24}"
CLIENT_TUNNEL_IP="${CLIENT_TUNNEL_IP:-10.77.0.2/32}"

if [[ -z "$CLIENT_PUBLIC_KEY" ]]; then
  echo "Usage: sudo $0 '<CLIENT_PUBLIC_KEY>'" >&2
  exit 1
fi

if [[ $EUID -ne 0 ]]; then
  echo "❌ Run with sudo/root" >&2
  exit 1
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y wireguard-tools iptables

install -d -m 700 /etc/wireguard
if [[ ! -f /etc/wireguard/pekvoice-server.key ]]; then
  wg genkey > /etc/wireguard/pekvoice-server.key
  chmod 600 /etc/wireguard/pekvoice-server.key
  wg pubkey < /etc/wireguard/pekvoice-server.key > /etc/wireguard/pekvoice-server.pub
fi

# 🧭 Pick the default egress interface for NAT (usually eth0/ens3).
EGRESS_IFACE="${EGRESS_IFACE:-$(ip route get 8.8.8.8 | awk '{for (i=1;i<=NF;i++) if ($i=="dev") {print $(i+1); exit}}')}"
SERVER_PRIVATE_KEY="$(cat /etc/wireguard/pekvoice-server.key)"

cat > /etc/wireguard/wg0.conf <<EOF
[Interface]
Address = ${WG_NET}
ListenPort = ${WG_PORT}
PrivateKey = ${SERVER_PRIVATE_KEY}

# 🛣️ NAT tunneled traffic out via the working VPS public IP.
PostUp = iptables -t nat -A POSTROUTING -o ${EGRESS_IFACE} -j MASQUERADE
PostDown = iptables -t nat -D POSTROUTING -o ${EGRESS_IFACE} -j MASQUERADE

[Peer]
PublicKey = ${CLIENT_PUBLIC_KEY}
AllowedIPs = ${CLIENT_TUNNEL_IP}
EOF
chmod 600 /etc/wireguard/wg0.conf

# 🚦 Enable forwarding now and after reboot.
sysctl -w net.ipv4.ip_forward=1 >/dev/null
cat >/etc/sysctl.d/99-pekvoice-wireguard.conf <<EOF
net.ipv4.ip_forward=1
EOF

systemctl enable --now wg-quick@wg0

SERVER_PUBLIC_KEY="$(cat /etc/wireguard/pekvoice-server.pub)"
PUBLIC_IP="$(curl -fsS --max-time 5 https://ifconfig.me || true)"

echo ""
echo "✅ WireGuard server is up"
echo "SERVER_PUBLIC_KEY=${SERVER_PUBLIC_KEY}"
echo "SERVER_ENDPOINT=${PUBLIC_IP:-OTHER_VPS_PUBLIC_IP}:${WG_PORT}"
echo "SERVER_TUNNEL_IP=10.77.0.1"
echo ""
echo "⚠️ Make sure UDP ${WG_PORT} is open in this VPS firewall/security group."
