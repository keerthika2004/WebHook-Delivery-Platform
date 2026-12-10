# Hooklane — Reliable Webhook Delivery Platform

> **Honest disclaimer:** Hooklane is a **learning project**, not a commercial product. Battle-tested platforms like [Svix](https://www.svix.com/) and [Hookdeck](https://hookdeck.com/) already solve webhook delivery in production. Hooklane was built from scratch to deeply understand the distributed-systems mechanics behind webhook infrastructure — transactional outbox, non-blocking Kafka retries, Redis Lua circuit breakers and rate limiters, SSRF-safe HTTP dispatch, and real measured failure/latency numbers.

---

## Mental Model: The Courier Office

| Courier Office Analogy | Hooklane Component |
| :--- | :--- |
| Shop handing in a parcel | Customer's backend sending an **Event** (`POST /api/v1/events`) |
| Reception counter | **`webhook-api`** service |
| Register books | **PostgreSQL 16** tables (`applications`, `endpoints`, `events`, `deliveries`, `delivery_attempts`) |
| "To be sent" tray | **`outbox`** table (polled and relayed to Kafka) |
| Conveyor belt with 12 lanes | **Apache Kafka** topic `webhook.deliveries` (12 partitions) |
| Delivery person | **`webhook-worker`** service |
| Customer's house & knock on door | **Endpoint** URL & outgoing HTTP **Webhook** |
| "Nobody home, try again later" | Non-blocking **Retry Topics** (`retry-0` … `retry-4`) |
| "Undeliverable" shelf | **Dead-Letter Queue / Topic** (`webhook.deliveries.dlt`, status `DEAD`) |
| Wax seal on the envelope | **HMAC-SHA256 signature** (`webhook-signature` header) |
| Quick-notes whiteboard | **Redis 7** (API-key cache, circuit breaker state, token-bucket rate limits, live SSE pub/sub) |
| Fake house we can make slow or broken | **`chaos-receiver`** service |

---

## Why Two Services (and Not One)?

Hooklane is split into four Maven modules:

1. **`webhook-common`** — Shared library (not a runnable app): Kafka message contracts, Standard Webhooks HMAC signer/verifier, URL safety checks.
2. **`webhook-api`** — Accepts events over HTTP, runs the transactional outbox relay, serves REST endpoints and live SSE updates. **Latency-sensitive; scales on incoming HTTP traffic / CPU.**
3. **`webhook-worker`** — Consumes from Kafka and dispatches HTTP webhooks to customer endpoints. **Throughput/IO-bound; scales on Kafka consumer lag (via KEDA).**
4. **`chaos-receiver`** — Controllable test receiver (`OK`, `SLOW`, `FLAKY`, `HANG`, fixed HTTP status) used to verify zero message loss and failure isolation.

We run two services (`webhook-api` and `webhook-worker`) **because they scale on completely different signals** — not because microservices are trendy. A spike in slow customer endpoints increases worker lag without slowing down event ingestion at the API reception counter.

---

## Key Design Decisions

1. **Ordering (`webhook-sequence`, no strict per-endpoint blocking):**
   We do **not** guarantee strict per-endpoint delivery ordering. Kafka messages use `endpoint_id` as the partition key, so deliveries to the same endpoint stay in order on the happy path. When an attempt fails, the message moves to a retry topic so later messages for that endpoint (and other endpoints) can proceed instead of stalling behind a broken delivery. Every delivery carries a monotonically increasing `webhook-sequence` header (`deliveries.seq`) so receivers that care about ordering can detect out-of-order arrivals. *(Note: manual replays create a new delivery with a new, higher `webhook-sequence`; receivers implementing "highest sequence wins" should also inspect event timestamps / replay metadata.)*
2. **Delivery Guarantee (At-Least-Once):**
   Hooklane guarantees **at-least-once** delivery. Duplicates are possible (for example, if a worker crashes after an HTTP `200` before committing its Kafka offset, or if the outbox relay crashes right after Kafka acknowledges a batch); silent event loss is not. Receivers deduplicate using the `webhook-id` header, which stays identical across all retry attempts of the same delivery.
3. **Transactional Outbox (No Dual Writes):**
   `POST /api/v1/events` never writes to Postgres and Kafka in the same HTTP request. Instead, a single Postgres transaction inserts the `events`, `deliveries`, and `outbox` rows atomically. A background relay polls unpublished `outbox` rows (`FOR UPDATE SKIP LOCKED`), publishes them to Kafka with `acks=all`, and marks `published_at` only after broker acknowledgement.
4. **Non-Blocking Retries:**
   Workers never call `Thread.sleep()` waiting to retry a failing endpoint. Retryable failures (`5xx`, `408`, `429`, network timeouts) are routed through delayed Kafka retry topics (`webhook.deliveries.retry-0` through `retry-4` with exponential backoff: `5s`, `15s`, `45s`, `2m15s`, `6m45s`) before landing on `webhook.deliveries.dlt` (`DEAD`). Permanent failures (`4xx` other than `408`/`429`, disabled/deleted endpoints, SSRF-blocked IPs) go straight to `DEAD` without wasting retries.
5. **Standard Webhooks Signing:**
   Outgoing webhooks follow the [Standard Webhooks](https://www.standardwebhooks.com/) signing format:
   - `webhook-id`: delivery UUID
   - `webhook-timestamp`: Unix epoch seconds
   - `webhook-signature`: `v1,<base64(HMAC-SHA256(secret, "{id}.{timestamp}.{body}"))>` (supports space-separated signatures during secret rotation and verifies in constant time).

---

## Quickstart (Local Development)

```bash
# 1. Start PostgreSQL 16, Redis 7, Kafka 3.9 KRaft, Kafka Exporter, Prometheus & Grafana
docker compose up -d

# 2. Build & verify all 4 modules (enforces >= 85% JaCoCo line coverage per module)
./mvnw clean verify

# 3. Start services (in separate terminals)
ALLOW_PRIVATE_WEBHOOK_URLS=true java -jar webhook-api/target/webhook-api-0.1.0-SNAPSHOT.jar
ALLOW_PRIVATE_WEBHOOK_URLS=true java -jar webhook-worker/target/webhook-worker-0.1.0-SNAPSHOT.jar
java -jar chaos-receiver/target/chaos-receiver-0.1.0-SNAPSHOT.jar

# 4. Run end-to-end smoke test
./scripts/smoke-test.sh
```

- **API:** `http://localhost:8080` (`POST /api/v1/applications`, `/api/v1/endpoints`, `/api/v1/endpoints/{id}/rotate-secret`, `/api/v1/endpoints/{id}/diagnose`, `/api/v1/events`, `/api/v1/deliveries`, `/api/v1/deliveries/stream`, `/api/v1/deliveries/replay-dlq`)
- **Prometheus:** `http://localhost:9090` (SLO alerts in `observability/prometheus/alerts.yml`)
- **Grafana:** `http://localhost:3000` (`admin` / `admin`, provisioned Hooklane SLI dashboard)

---

## Kubernetes (AWS EKS) & KEDA Deployment

Manifests live under `k8s/` (Kustomize):
- `webhook-api`: On-Demand baseline nodes, multi-AZ topology spread, CPU HPA, PDB.
- `webhook-worker`: AWS EKS Spot node affinity + toleration, `terminationGracePeriodSeconds: 90` with lossless `SIGTERM` Kafka drain, and KEDA `ScaledObject` scaling `2 -> 12` replicas on `webhook.deliveries` consumer lag.

```bash
kubectl apply -k k8s/
```

---

## Verification, Coverage & Benchmark Suites

- **Automated Unit & SQL Tests + JaCoCo Gate (`./mvnw clean verify`):**
  - `webhook-common`: **87.4%** line coverage
  - `chaos-receiver`: **92.4%** line coverage
  - `webhook-api`: **90.2%** line coverage
  - `webhook-worker`: **86.0%** line coverage
  - **Overall:** **88.8%** line coverage (CI enforces >= 85% per module in `.github/workflows/ci-cd.yml`)
- **Live End-to-End Docker Stack Verification (Postgres 16 + Redis 7 + Kafka 3.9 + Prometheus + Grafana):**
  - **Post-Deploy Smoke Test (`./scripts/smoke-test.sh`):** PASS — verified API health, Prometheus `hooklane_outbox_pending`, and HMAC-signed delivery.
  - **Zero-Downtime Secret Rotation:** PASS — dual signatures verified seamlessly against both old and new secrets during grace window (`0` invalid signatures).
  - **RCA Diagnosis + Redis Cache:** PASS — cold call diagnosed HTTP 401 (`source=RULE_BASED, cached=false`); repeat call served from Redis (`cached=true`).
  - **DLQ Replay:** PASS — `DEAD` delivery replayed (`replayOfId` tracked, monotonic `seq`) and delivered cleanly upon receiver recovery.
  - **Milestone 1 — Zero-Loss Worker Crash Test (`./scripts/chaos/milestone1-crash-test.sh 100 5`):** PASS — `100/100` unique deliveries, `0` lost events, `0` invalid signatures across 5 `kill -9` crashes.
  - **Milestone 2 — Noisy-Neighbor Isolation (`./scripts/chaos/milestone2-isolation-test.sh 50`):** PASS — `50/50` healthy deliveries completed while 50 concurrent 30s `HANG` deliveries were isolated by timeouts, bulkhead, and Redis circuit breaker.
- **Milestone 6 — k6 Throughput & KEDA Spike Benchmarks:**
  - `API_KEY=<key> k6 run scripts/load/k6-throughput-benchmark.js` (targets `1,200+ events/sec`, `p95 < 110ms`)
  - `API_KEY=<key> k6 run scripts/load/k6-keda-spike.js`
