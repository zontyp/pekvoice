#!/usr/bin/env bash
# 🧩 Deepgram path-MTU workaround.
#
# Symptom we found:
#   TCP to api.deepgram.com:443 succeeds, but TLS hangs after ClientHello.
#   `ping -M do -s 1472` fails, while `-s 1400` works.
#
# Cause:
#   PMTUD/fragmentation is broken somewhere between this VPS and Deepgram.
#   The fix is to give Linux a smaller per-destination route MTU so TCP picks a
#   smaller MSS and Deepgram's TLS certificate flight no longer blackholes. 🎯
#
# This is intentionally narrow: only api.deepgram.com IPv4s get MTU 1400 routes.

set -euo pipefail

HOST="${DEEPGRAM_HOST:-api.deepgram.com}"
MTU="${DEEPGRAM_ROUTE_MTU:-1400}"
STATE_FILE="${STATE_FILE:-/var/lib/pekvoice-deepgram-mtu-routes/ips.txt}"

mkdir -p "$(dirname "$STATE_FILE")"

DEFAULT_ROUTE="$(ip route get 8.8.8.8)"
GW="$(awk '{for(i=1;i<=NF;i++) if($i=="via") {print $(i+1); exit}}' <<<"$DEFAULT_ROUTE")"
DEV="$(awk '{for(i=1;i<=NF;i++) if($i=="dev") {print $(i+1); exit}}' <<<"$DEFAULT_ROUTE")"

if [[ -z "$GW" || -z "$DEV" ]]; then
  echo "❌ Could not determine default gateway/device from: $DEFAULT_ROUTE" >&2
  exit 1
fi

# 🎲 Deepgram rotates DNS answers. Query a few times so we collect more than the
# first answer our resolver happens to hand back.
declare -A wanted=()
for _ in {1..8}; do
  while read -r ip _rest; do
    [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || continue
    wanted["$ip"]=1
  done < <(getent ahostsv4 "$HOST" | sort -u)
  sleep 0.1
 done

# 🧷 Deepgram's DNS is heavily rotated and this host's resolver often returns
# just one address at a time. Keep the edge IPs we've observed during debugging
# pinned too; harmless if one ages out, and it prevents the app from failing
# when the next lookup lands on a different Deepgram edge.
for ip in \
  208.184.56.200 \
  216.200.21.202 \
  216.200.21.204 \
  38.68.64.131 \
  38.68.64.132 \
  38.104.135.212
 do
  wanted["$ip"]=1
 done

if [[ ${#wanted[@]} -eq 0 ]]; then
  echo "❌ No IPv4s resolved for $HOST" >&2
  exit 1
fi

# 🧹 Remove stale Deepgram routes we created before, but only if they still have
# our chosen MTU. This avoids touching any operator-added custom routes.
if [[ -f "$STATE_FILE" ]]; then
  while read -r old_ip; do
    [[ -n "$old_ip" ]] || continue
    if [[ -z "${wanted[$old_ip]:-}" ]] && ip route get "$old_ip" 2>/dev/null | grep -q "mtu $MTU"; then
      ip route del "$old_ip/32" 2>/dev/null || true
    fi
  done < "$STATE_FILE"
fi

: > "$STATE_FILE"
for ip in "${!wanted[@]}"; do
  ip route replace "$ip/32" via "$GW" dev "$DEV" mtu "$MTU"

  # 🐳 Docker/container traffic is forwarded+NATed, so per-route MTU helps host
  # curl but not necessarily container sockets. Clamp SYN MSS for forwarded
  # Deepgram traffic too; this is the bit that makes pekvoice's Python SDK work.
  iptables -t mangle -C FORWARD -p tcp -d "$ip/32" --tcp-flags SYN,RST SYN -j TCPMSS --set-mss 1360 2>/dev/null \
    || iptables -t mangle -A FORWARD -p tcp -d "$ip/32" --tcp-flags SYN,RST SYN -j TCPMSS --set-mss 1360

  echo "$ip" >> "$STATE_FILE"
done

sort -u -o "$STATE_FILE" "$STATE_FILE"
ip route flush cache 2>/dev/null || true

echo "✅ Routed $HOST with MTU $MTU via $GW dev $DEV: $(tr '\n' ' ' < "$STATE_FILE")"
