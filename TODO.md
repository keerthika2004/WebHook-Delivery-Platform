# Hooklane Implementation TODO

## Baseline
- [x] Multi-module Maven parent & 4 module POMs (Java 21, Spring Boot 3.5.16)
- [x] `docker-compose.yml` with Postgres 16, Redis 7, Kafka 3.9 KRaft
- [x] Architecture & design decisions in `README.md`

## Milestone 0 — Shared Foundation (`webhook-common`) & Database Schema
- [x] Configure Maven dependencies, Spring AI BOM, and JaCoCo plugin
- [x] Kafka message contracts (`DeliveryJob`, `DeliveryEventUpdate`, `DeliveryStatus`, `AttemptOutcome`, `WebhookTopics`)
- [x] Standard Webhooks HMAC-SHA256 signer & constant-time verifier (with dual-secret rotation support)
- [x] SSRF-safe URL validator & API key hashing utilities
- [x] Flyway schema migration (`V1__init_schema.sql`) with `outbox` partial index on unpublished rows
- [x] Unit tests for `webhook-common`

## Milestone 1 — Ingestion API, Transactional Outbox & Core Delivery Worker
- [x] `webhook-api`: API key auth + Redis cache, Application/Endpoint/Event/Delivery REST APIs
- [x] `webhook-api`: Atomic Postgres transaction (`events` + `deliveries` + `outbox`) + `FOR UPDATE SKIP LOCKED` Outbox Relay + outbox cleanup job
- [x] `webhook-worker`: Manual-ack Kafka consumer, poison-pill guard to DLT, Virtual Threads HTTP/5 dispatcher, attempt logging
- [x] `chaos-receiver`: Controllable mock receiver (`OK`, `SLOW`, `FLAKY`, `HANG`, fixed status) with HMAC verification & dedup counters
- [x] Milestone 1 tests & zero-loss crash test script

## Milestone 2 — Fault Isolation, Non-Blocking Retries, Circuit Breaker & DLQ Replay
- [x] Per-endpoint bulkheading (concurrency semaphore + connection pool limits + strict timeouts)
- [x] Shared Redis Lua Circuit Breaker (`CLOSED` -> `OPEN` -> `HALF_OPEN`)
- [x] Per-endpoint Redis Lua Token-Bucket Rate Limiter
- [x] Non-blocking Kafka retry topics (`retry-0`..`retry-4`) with exponential backoff + DLT routing
- [x] Rate-limited DLQ replay API & throttled replay job
- [x] Milestone 2 tests & noisy-neighbor isolation verification

## Milestone 3 — Zero-Downtime Secret Rotation, Live SSE & Spring AI RCA
- [x] Zero-downtime HMAC secret rotation endpoint with grace period & dual-signature delivery
- [x] Redis Pub/Sub -> SSE live delivery stream endpoint
- [x] Spring AI Root-Cause Analysis endpoint with Redis TTL cache and deterministic rule-based fallback
- [x] Milestone 3 tests

## Milestone 4 — Observability (Prometheus, Grafana, SLIs/SLOs & Alerts)
- [x] Micrometer custom metrics for latency SLIs (`p50`/`p95`/`p99`), lag/outbox depth, failure/retry/DLQ/circuit metrics
- [x] Prometheus + Kafka Exporter + Grafana services in `docker-compose.yml` with provisioned dashboards & SLO alert rules

## Milestone 5 — Docker, Kubernetes (AWS EKS), KEDA & Graceful Spot Shutdown
- [ ] Multi-stage slim Java 21 Dockerfiles for `webhook-api`, `webhook-worker`, `chaos-receiver`
- [ ] Lossless `SIGTERM` graceful shutdown for Kafka workers (AWS Spot 2-minute eviction safe)
- [ ] Kubernetes manifests for AWS EKS: Deployments, Services, HPA, Spot node affinity/PDB, and KEDA `ScaledObject`

## Milestone 6 — k6 Benchmarks, Chaos & Smoke Tests, CI/CD & 85%+ Coverage
- [ ] JaCoCo >= 85% coverage gate across modules
- [ ] k6 load & spike benchmark scripts (`1,200+ events/sec`, `p95 < 110 ms`)
- [ ] Automated chaos (`kill -9`, noisy-neighbor, poison-pill, `SIGTERM`) & post-deploy smoke test scripts
- [ ] GitHub Actions CI/CD workflows (build/test/coverage -> Docker build -> staging smoke -> production)
- [ ] Update `README.md` with architecture & verification instructions
