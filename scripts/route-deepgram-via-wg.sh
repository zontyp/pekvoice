#!/usr/bin/env bash
# 🧭 Route Deepgram's rotating IPv4s through wg0.
#
# Deepgram DNS returns several anycast/edge IPs. We refresh periodically so new
# SDK connections use the working VPS egress without sending all server traffic
# through the tunnel.

set -euo pipefail

HOST="${DEEPGRAM_HOST:-api.deepgram.com}"
WG_IFACE="${WG_IFACE:-wg0}"
SERVER_TUNNEL_IP="${SERVER_TUNNEL_IP:-10.77.0.1}"
STATE_FILE="${STATE_FILE:-/var/lib/pekvoice-deepgram-routes/ips.txt}"

mkdir -p "$(dirname "$STATE_FILE")"

declare -A wanted=()
while read -r ip _rest; do
  [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || continue
  wanted["$ip"]=1
done < <(getent ahostsv4 "$HOST" | sort -u)

if [[ ${#wanted[@]} -eq 0 ]]; then
  echo "❌ No IPv4s resolved for $HOST" >&2
  exit 1
fi

# 🧹 Remove stale routes we installed earlier, but only if they still point to wg0.
if [[ -f "$STATE_FILE" ]]; then
  while read -r old_ip; do
    [[ -n "$old_ip" ]] || continue
    if [[ -z "${wanted[$old_ip]:-}" ]] && ip route get "$old_ip" 2>/dev/null | grep -q "dev ${WG_IFACE}"; then
      ip route del "$old_ip/32" dev "$WG_IFACE" 2>/dev/null || true
    fi
  done < "$STATE_FILE"
fi

: > "$STATE_FILE"
for ip in "${!wanted[@]}"; do
  # 🛣️ Route this Deepgram edge through the WireGuard peer. `via 10.77.0.1`
  # keeps the route explicit and avoids relying on interface-only behavior.
  ip route replace "$ip/32" via "$SERVER_TUNNEL_IP" dev "$WG_IFACE"
  echo "$ip" >> "$STATE_FILE"
done

sort -u -o "$STATE_FILE" "$STATE_FILE"
echo "✅ Routed $HOST via $WG_IFACE: $(tr '\n' ' ' < "$STATE_FILE")"
