#!/usr/bin/env bash
# Milestone 1 Exit Test: Zero-Loss Worker Crash Test (repeated kill -9 under live load)
# Usage: ./scripts/chaos/milestone1-crash-test.sh [total_events] [kill_rounds]
set -euo pipefail
export NO_PROXY="${NO_PROXY:+${NO_PROXY},}localhost,127.0.0.1"
export no_proxy="${no_proxy:+${no_proxy},}localhost,127.0.0.1"

API_URL="${API_URL:-http://localhost:8080}"
RECEIVER_URL="${RECEIVER_URL:-http://localhost:8089}"
TOTAL_EVENTS="${1:-500}"
KILL_ROUNDS="${2:-10}"
WORKER_JAR="${WORKER_JAR:-webhook-worker/target/webhook-worker-0.1.0-SNAPSHOT.jar}"

echo "=== Hooklane Milestone 1: Zero-Loss Crash Test ==="
echo "API: $API_URL | Receiver: $RECEIVER_URL | Events: $TOTAL_EVENTS | Kill rounds: $KILL_ROUNDS"

curl -sf -X POST "$RECEIVER_URL/chaos/reset" >/dev/null
curl -sf -X POST "$RECEIVER_URL/chaos/mode" \
  -H "Content-Type: application/json" \
  -d '{"mode":"OK"}' >/dev/null

APP_JSON=$(curl -sf -X POST "$API_URL/api/v1/applications" \
  -H "Content-Type: application/json" \
  -d '{"name":"crash-test-app"}')
API_KEY=$(echo "$APP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['apiKey'])")

EP_JSON=$(curl -sf -X POST "$API_URL/api/v1/endpoints" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"url\":\"$RECEIVER_URL/webhook\",\"description\":\"crash-target\"}")
SIGNING_SECRET=$(echo "$EP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['signingSecret'])")

curl -sf -X POST "$RECEIVER_URL/chaos/mode" \
  -H "Content-Type: application/json" \
  -d "{\"mode\":\"OK\",\"signingSecret\":\"$SIGNING_SECRET\"}" >/dev/null

# Start a dedicated worker process to kill -9 repeatedly
start_worker() {
  ALLOW_PRIVATE_WEBHOOK_URLS=true PORT=8091 java -jar "$WORKER_JAR" >/tmp/hooklane-crash-worker.log 2>&1 &
  WORKER_PID=$!
}

start_worker
trap 'kill -9 "$WORKER_PID" 2>/dev/null || true' EXIT
sleep 5

# Fire events in background while kill -9ing the worker repeatedly
(
  for i in $(seq 1 "$TOTAL_EVENTS"); do
    curl -sf -X POST "$API_URL/api/v1/events" \
      -H "X-API-Key: $API_KEY" \
      -H "Content-Type: application/json" \
      -d "{\"eventType\":\"payment.succeeded\",\"idempotencyKey\":\"crash-$i\",\"payload\":{\"seq\":$i}}" >/dev/null
  done
) &
SENDER_PID=$!

for round in $(seq 1 "$KILL_ROUNDS"); do
  sleep 1
  echo "[round $round/$KILL_ROUNDS] Sending SIGKILL (kill -9) to worker PID=$WORKER_PID"
  kill -9 "$WORKER_PID" 2>/dev/null || true
  wait "$WORKER_PID" 2>/dev/null || true
  start_worker
done

wait "$SENDER_PID"
echo "All $TOTAL_EVENTS events ingested. Waiting for worker to drain Kafka..."

for _ in $(seq 1 60); do
  STATS=$(curl -sf "$RECEIVER_URL/chaos/stats")
  UNIQUE=$(echo "$STATS" | python3 -c "import sys,json; print(json.load(sys.stdin)['uniqueReceived'])")
  if [ "$UNIQUE" -ge "$TOTAL_EVENTS" ]; then
    break
  fi
  sleep 1
done

STATS=$(curl -sf "$RECEIVER_URL/chaos/stats")
echo "Final receiver stats: $STATS"
UNIQUE=$(echo "$STATS" | python3 -c "import sys,json; print(json.load(sys.stdin)['uniqueReceived'])")
INVALID_SIG=$(echo "$STATS" | python3 -c "import sys,json; print(json.load(sys.stdin)['signatureInvalidCount'])")

if [ "$UNIQUE" -ne "$TOTAL_EVENTS" ]; then
  echo "FAIL: Expected $TOTAL_EVENTS unique deliveries, got $UNIQUE"
  exit 1
fi
if [ "$INVALID_SIG" -ne 0 ]; then
  echo "FAIL: Expected 0 invalid signatures, got $INVALID_SIG"
  exit 1
fi

echo "PASS: Zero event loss across $KILL_ROUNDS forced kill -9 crashes!"
