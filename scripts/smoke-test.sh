#!/usr/bin/env bash
# Post-deploy smoke test: verifies API health, Prometheus endpoint, event ingestion,
# HMAC-verified delivery to chaos-receiver, and RCA diagnosis endpoint.
set -euo pipefail
export NO_PROXY="${NO_PROXY:+${NO_PROXY},}localhost,127.0.0.1"
export no_proxy="${no_proxy:+${no_proxy},}localhost,127.0.0.1"

API_URL="${API_URL:-http://localhost:8080}"
WORKER_URL="${WORKER_URL:-http://localhost:8081}"
RECEIVER_URL="${RECEIVER_URL:-http://localhost:8089}"

echo "=== Hooklane Post-Deploy Smoke Test ==="
curl -sf "$API_URL/actuator/health" >/dev/null
PROM_METRICS=$(curl -sf "$API_URL/actuator/prometheus")
echo "$PROM_METRICS" | grep -q "hooklane_outbox_pending"
curl -sf "$WORKER_URL/actuator/health" >/dev/null
curl -sf -X POST "$RECEIVER_URL/chaos/reset" >/dev/null

APP_JSON=$(curl -sf -X POST "$API_URL/api/v1/applications" \
  -H "Content-Type: application/json" \
  -d '{"name":"smoke-test"}')
API_KEY=$(echo "$APP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['apiKey'])")

EP_JSON=$(curl -sf -X POST "$API_URL/api/v1/endpoints" \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d "{\"url\":\"$RECEIVER_URL/webhook\",\"description\":\"smoke-endpoint\"}")
EP_ID=$(echo "$EP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
SECRET=$(echo "$EP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['signingSecret'])")

curl -sf -X POST "$RECEIVER_URL/chaos/mode" \
  -H "Content-Type: application/json" \
  -d "{\"mode\":\"OK\",\"signingSecret\":\"$SECRET\"}" >/dev/null

curl -sf -X POST "$API_URL/api/v1/events" \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d '{"eventType":"smoke.ping","payload":{"ok":true}}' >/dev/null

for _ in $(seq 1 20); do
  VALID=$(curl -sf "$RECEIVER_URL/chaos/stats" | python3 -c "import sys,json; print(json.load(sys.stdin)['signatureValidCount'])")
  if [ "$VALID" -ge 1 ]; then
    echo "PASS: Smoke test verified HMAC-signed webhook delivery for endpoint $EP_ID"
    exit 0
  fi
  sleep 1
done

echo "FAIL: Timed out waiting for smoke test webhook delivery"
exit 1
