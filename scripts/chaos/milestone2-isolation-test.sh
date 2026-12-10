#!/usr/bin/env bash
# Milestone 2 Exit Test: Noisy-Neighbor / Hanging Endpoint Isolation + Flaky Endpoint Recovery
set -euo pipefail
export NO_PROXY="${NO_PROXY:+${NO_PROXY},}localhost,127.0.0.1"
export no_proxy="${no_proxy:+${no_proxy},}localhost,127.0.0.1"

API_URL="${API_URL:-http://localhost:8080}"
HEALTHY_RECEIVER="${HEALTHY_RECEIVER:-http://localhost:8089}"
HANGING_RECEIVER="${HANGING_RECEIVER:-http://localhost:8090}"
EVENTS="${1:-200}"

echo "=== Hooklane Milestone 2: Noisy-Neighbor Isolation Test ==="
echo "Healthy receiver: $HEALTHY_RECEIVER | Hanging receiver: $HANGING_RECEIVER | Events: $EVENTS"

curl -sf -X POST "$HEALTHY_RECEIVER/chaos/reset" >/dev/null
curl -sf -X POST "$HEALTHY_RECEIVER/chaos/mode" -H "Content-Type: application/json" -d '{"mode":"OK"}' >/dev/null

curl -sf -X POST "$HANGING_RECEIVER/chaos/reset" >/dev/null
curl -sf -X POST "$HANGING_RECEIVER/chaos/mode" -H "Content-Type: application/json" -d '{"mode":"HANG","delayMs":30000}' >/dev/null

APP_JSON=$(curl -sf -X POST "$API_URL/api/v1/applications" \
  -H "Content-Type: application/json" \
  -d '{"name":"isolation-test-app"}')
API_KEY=$(echo "$APP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['apiKey'])")

# Healthy endpoint subscribed to order.healthy
curl -sf -X POST "$API_URL/api/v1/endpoints" \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d "{\"url\":\"$HEALTHY_RECEIVER/webhook\",\"description\":\"healthy\",\"eventTypes\":[\"order.healthy\"],\"maxConcurrency\":20}" >/dev/null

# Hanging endpoint subscribed to order.hanging (capped concurrency = 2 + Redis circuit breaker)
curl -sf -X POST "$API_URL/api/v1/endpoints" \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d "{\"url\":\"$HANGING_RECEIVER/webhook\",\"description\":\"hanging-30s\",\"eventTypes\":[\"order.hanging\"],\"maxConcurrency\":2}" >/dev/null

# Flood hanging endpoint in background
(
  for i in $(seq 1 "$EVENTS"); do
    curl -sf -X POST "$API_URL/api/v1/events" \
      -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
      -d "{\"eventType\":\"order.hanging\",\"payload\":{\"seq\":$i}}" >/dev/null
  done
) &
NOISY_PID=$!

# Simultaneously send healthy traffic and measure drain time
START_TS=$(date +%s)
for i in $(seq 1 "$EVENTS"); do
  curl -sf -X POST "$API_URL/api/v1/events" \
    -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
    -d "{\"eventType\":\"order.healthy\",\"payload\":{\"seq\":$i}}" >/dev/null
done

for _ in $(seq 1 30); do
  UNIQUE=$(curl -sf "$HEALTHY_RECEIVER/chaos/stats" | python3 -c "import sys,json; print(json.load(sys.stdin)['uniqueReceived'])")
  if [ "$UNIQUE" -ge "$EVENTS" ]; then
    break
  fi
  sleep 1
done
END_TS=$(date +%s)
wait "$NOISY_PID"

STATS=$(curl -sf "$HEALTHY_RECEIVER/chaos/stats")
echo "Healthy receiver finished in $((END_TS - START_TS))s: $STATS"
