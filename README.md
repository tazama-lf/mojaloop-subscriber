# cch-mla — Mojaloop Adaptor

**CCH FRMS | Paysys Labs.** Production implementation of the Mojaloop Adaptor (MLA), including its PII tokenization step.

## Context

CCH FRMS is a fraud-detection deployment of Tazama sitting behind COMESA's DRPP — a Mojaloop-based payment switch handling cross-border P2P transfers. Tazama needs to see every quote, FX quote, transfer and FX transfer as it happens, in ISO 20022 form, to make a fraud decision before or as a payment settles. Mojaloop does not speak ISO 20022 natively and has no reason to expose its internal event stream directly to a system sitting in a different network and trust boundary.

Two adaptor services close that gap:

```
Mojaloop DRPP ──Kafka──▶  MLA  ──Event Envelope, HTTPS + mTLS──▶  PPA  ──ISO 20022──▶  Tazama TMS
   (Mojaloop boundary)                                              (Tazama boundary)
```

- **MLA (Mojaloop Adaptor)** — this repository. Sits inside Mojaloop's network boundary. Consumes one Kafka audit topic, works out what each event is, protects the personal data it carries, packages it into a standard envelope, and hands it to the PPA. It does no correlation, no enrichment, and no ISO 20022 translation — by design, that restraint is what lets it hold no Tazama-scoped credential.
- **PPA (Payment Platform Adaptor)** — a separate component, inside Tazama's boundary. Accumulates each payment's state across its several events, translates to ISO 20022, and submits to Tazama's TMS. Not implemented in this repository; referenced here only for context.

## The problem this component solves

Mojaloop publishes every event for a payment — quote, FX quote, transfer prepare, transfer fulfil — onto a forensic audit topic, but not in a form anything downstream can use directly:

- Events aren't announced by type; the MLA has to work out what each one is.
- The topic double-writes some events and single-writes others, asymmetrically — naively forwarding everything would duplicate messages downstream, and naively filtering could drop real ones.
- Every event carries personally identifiable information (MSISDNs, legal names) that must not cross into Tazama's boundary unprotected.
- Every event must be authenticated as genuinely DFSP-signed before it's trusted.
- Nothing may be lost, and nothing may be silently duplicated, even across a crash, a restart, or a downstream outage.

The MLA is the one component positioned to solve all of this exactly once, at the boundary, instead of leaving each downstream consumer to solve it independently.

## Current status

**Phases 0 through 6 are built and live-verified, and Phase 7 (hardening and validation) is development-complete and live-verified though not formally closed; Phase 4's mechanism is built and live-verified too, though that phase is likewise not formally closed.** The TypeScript + Fastify skeleton, its typed configuration, health endpoints, and CI gates exist and pass. `tools/` holds a real local Kafka broker (Redpanda via `docker-compose.dev.yml`), `capture-feeder` and `ppa-stub` (a fault-injecting mTLS test double for PPA), `tools/dfsp-keys` and `tools/pii-secret` (local keypair/secret generation), `tools/verify-tokenization` (a checked-in live-verification tool), golden-file regression (topic-level and, from Phase 2, decision-level), and a named scenario library. **A real ingestion pipeline exists**, and on top of it, **real envelope construction, real JWS verification, real PII tokenization, real delivery to PPA, and now full observability and operability**: the MLA consumes from a real Kafka broker, classifies each event, cryptographically verifies the DFSP's signature (RS256/384/512, against a configurable, hot-reloadable key store), tokenizes party-identity fields (deterministic HMAC-SHA256, prefixed), builds a schema-valid `EventEnvelope`, and delivers it to PPA over mTLS with a per-call timeout, committing the Kafka offset only on HTTP 200 — wired into one handler and live-verified end to end: a genuinely re-signed record was accepted by a live `ppa-stub` over real mTLS with prefixed tokens in every listed field, a tampered one failed, a stripped signature failed distinctly, a simulated key-source outage failed distinctly from an invalid signature. **A PII secret outage is fail-closed and transient** — retried with exponential backoff and genuine jitter, then parked and its partition paused, feeding one process-wide circuit breaker; live-verified against the real harness with the secret genuinely removed (retry → park → breaker trip → partition pause, confirmed by zero further activity on that partition), with restart-based recovery equally live-proven (the exact parked record redelivered first, nothing lost or duplicated) — self-healing without a restart is unit-verified only pending the still-open secret-rotation decision. **A PPA delivery failure is classified three ways and handled accordingly**: a 5xx/timeout/TLS-handshake failure retries with the same genuine-jitter shape (live-verified against a real `ppa-stub` — a hung connection and a persistent 503 each produced four real requests spaced visibly, differently apart); a 4xx is logged in full (including its tokenized fields) and advances immediately, never retried (live-verified); retry exhaustion parks the event behind a **per-partition** circuit breaker (deliberately not process-wide, unlike the PII secret's — a PPA-side issue can be localized to one corridor) that re-probes on a timer and **resumes entirely on its own, no restart required** — live-verified end to end: a persistent 503 tripped the breaker at its configured threshold, and restoring `ppa-stub` health recovered the exact parked record automatically. **Every stage above is now also observable and alertable**: structured logs carry `correlationId`/`eventType`/pipeline step on every line, ten Prometheus-compatible metrics answer every operator question, and all five named alert conditions (missing/invalid signature, a PPA 4xx, retry exhaustion, a breaker trip, a PII tokenization failure) raise a real alert — a metrics-based signal always active, plus an optional configurable webhook — live-verified independently against the real harness, with a full 500-record feed accounted for in exactly one bucket, summing to 500. **Phase 4 is not formally closed** — one CCH decision (secret rotation's own trigger mechanism) is still open, tracked in `docs - MLA/plan.md` §16; nothing about it is unbuilt engineering, and it is unaffected by Phase 5 or 6 closing. **Phase 5 is done** [2026-09-07] and **Phase 6 is done** [2026-09-08] — every clause of each phase's own exit criterion is live-proven; only R-37 (alerting destination/routing) stays open with CCH, gating no engineering this repository controls. Code is being built **iteratively, one epic at a time**, each piece live-verified against real data before it's considered done. **Phase 7 — hardening and validation** is now done as engineering and proven live: sustained load at 25 TPS for 30 minutes and peak load at 125 TPS, with **every ack-latency sample inside the 200 ms p95 budget** and consumer lag never leaving zero; a 125→25 TPS step-down with 6,000 records fed and exactly 6,000 accounted for; two MLA instances rebalancing across 12 partitions and delivering exactly the single-instance baseline set, with no double-processing and no gaps; and chaos — broker restart mid-feed, an MLA `SIGKILL` mid-dispatch, and a flapping downstream — each losing nothing. `npm run scenario:all` now runs **all 15 named scenarios unattended from a cold start** and passes, generating its own certs, keys, secret, broker and topic. **The phase is not formally closed**: its exit criterion also requires those scenarios to run in CI, and the project's first-ever pipeline revealed the GitLab runner is a `shell` executor on a host running Node < 16 — so it cannot host a broker and cannot yet run them. That is an infrastructure matter, not outstanding engineering. See `docs - MLA/plan.md` §16 for the full record of what has been built and proven.


## Scope of this repository

**MLA and its PII tokenization step only.** Tokenization was originally specified as a separate upstream component but is now built as part of MLA's own processing pipeline — see the PII epic below. PPA is out of scope here; its user stories live alongside MLA's for cross-reference, but PPA is implemented elsewhere.

## The major steps, at a high level

One cross-border payment produces exactly four Tazama messages downstream, and the MLA is the pipeline every event of that payment passes through first. In order:

| Step | What it does |
| --- | --- |
| **1. Ingest** | Subscribe to the one Mojaloop audit topic, and only that topic. Resume from the last committed offset on every restart — never lose an event, never re-process cleanly. |
| **2. Classify** | Work out which of the four event types (quote, FX quote, transfer, FX transfer) a given record is, and select the one canonical record where the topic carries duplicates. |
| **3. Decode** | Extract the usable payload from transfer/FX-transfer events, which arrive base64-encoded. |
| **4. Validate** | Check every event's DFSP signature before trusting or touching its content. |
| **5. Tokenize** | Replace party-identity fields (MSISDNs, legal names) with deterministic tokens — after signature validation, never before, so the signature still checks out against what was actually signed. |
| **6. Envelope** | Package the validated, tokenized event into a standard Event Envelope — the one contract the PPA ever sees. |
| **7. Deliver** | Hand the envelope to the PPA over an authenticated channel, and only advance the Kafka offset once the PPA has durably accepted it. Retry and circuit-break on failure rather than dropping anything. |

These map directly onto the epics we'll build against, in this order:

1. **Epic 1 — Kafka Subscription & Audit Topic Ingestion** (US-MLA-01–03): subscribe, classify, decode.
2. **Epic 2 — Envelope Construction & JWS Validation** (US-MLA-04–05): build the envelope, validate signatures.
3. **Epic PII — Tokenization** (US-PII-01–02): tokenize party identity fields, in the correct order relative to Epic 2.
4. **Epic 3 — Delivery to PPA & Offset Management** (US-MLA-06–07): deliver, retry, circuit-break, commit the offset.


## Relationship to the earlier proof of concept

An earlier POC (`poc-mla-ppa`) proved the MLA/PPA split end to end against real captured Mojoloop data, a live Tazama TMS, and a live ValKey. 

It is a **structural precedent, not a specification**: file layout, the offset-gated durability contract, and the retry/circuit-breaker shape carry forward largely as-is. Several of its concrete decisions do not — where the POC's captures and the current user stories disagree,is recorded of which side holds the evidence, item by item. Nothing from the POC is reused into this codebase without that comparison having been made first.

## Engineering rules and how we'll work

This is production-grade work carrying real payment traffic into a fraud-detection pipeline, built with rigorous engineering and above 95% automated test coverage on every piece of code — not bolted on after the fact:

- **SOLID, applied where it earns its place — not for its own sake.** Decoupling happens at real seams (I/O, policy vs. mechanism); the code stays readable and maintainable over cleverness. 
- **We don't just design on paper — we live-verify.** Every feature is proven against something real (real captures, a real broker, a real downstream) before it's called done, the same discipline the POC used to find its own real bugs.
- **Above 95% Jest coverage, zero lint errors — enforced by a CI gate, not by good intentions.** Every table row, every failure path, and every race gets its own test, written alongside the code rather than after it.
- **One epic at a time.** We build, test and verify each story before moving to the next, updating documentation in the same commit as the code that made it true.

