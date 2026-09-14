<!-- SPDX-License-Identifier: Apache-2.0 -->

# `tools/` — the Phase 1 harness <!-- omit in toc -->

**What this is.** The local test harness that stands in for COMESA's DRPP environment, which is not available and has no date (`plan.md` §2; [`environment-simulation.md`](../../docs/docs%20-%20MLA/environment-simulation.md) is the design authority). Everything here is checked-in product, not a scratch script — `capture-feeder` and `ppa-stub` are meant to be reused for the life of this project, per `environment-simulation.md` §3.

- [1. Prerequisites](#1-prerequisites)
- [2. Quick start](#2-quick-start)
- [3. `capture-feeder`](#3-capture-feeder)
- [4. `ppa-stub`](#4-ppa-stub)
- [5. `tools/golden` — golden-file regression](#5-toolsgolden--golden-file-regression)
- [6. `tools/scenario-library` — the named scenarios](#6-toolsscenario-library--the-named-scenarios)
- [7. `tools/curate-fixtures`](#7-toolscurate-fixtures)
- [8. The one property that is *not* reproduced](#8-the-one-property-that-is-not-reproduced)

---

## 1. Prerequisites

- Docker with the Compose plugin. **The snap-packaged `docker compose` plugin fails when run from a process tree rooted in the VS Code snap** — including every command Claude Code's Bash tool runs — every subcommand exits non-zero with no output, traced to AppArmor denying both inheritance of a file descriptor from the `code` snap and the abstract Unix socket the compose plugin uses to talk back to the CLI (`snap.docker.docker` `file_inherit` and `bind`, both `DENIED`, confirmed via `journalctl -k`). A plain terminal shell, not spawned under VS Code, is unaffected. **Workaround, verified live:** a standalone `docker-compose` v2 binary (not the CLI plugin) talks to the daemon directly, carries no snap confinement, and works regardless of which shell invokes it — `curl -fsSL -o ~/.local/bin/docker-compose https://github.com/docker/compose/releases/download/v2.29.7/docker-compose-linux-x86_64 && chmod +x ~/.local/bin/docker-compose`, then use `docker-compose` (with the hyphen) in place of `docker compose` throughout this document. This is specific to invocation nested under the VS Code snap, not a blanket machine fact or a project dependency — a plain terminal, or a non-snap `docker compose` install, may work unmodified.
- Node >=22.17 (repository standard), `npm install` already run at the repository root.
- `openssl` (for `npm run certs:generate`).

## 2. Quick start

```bash
npm run harness:up            # Redpanda up, topic-event-audit created at 12 partitions
npm run certs:generate         # local CA + server + client certs for ppa-stub's mTLS
npm run ppa-stub               # in one terminal - business endpoints (mTLS) + control/health (plain HTTP)
npm run feeder -- --file __tests__/fixtures/raw_export_500/raw_export_500.json   # in another
npm run harness:down          # tear down when done
```

## 3. `capture-feeder`

Reads one or more capture files and produces each record onto `topic-event-audit`, **faithfully**: explicit per-message partition (never key-hashed), per-partition offset order preserved, the original key and headers, the original timestamp. Absolute offsets are **not** reproduced — Kafka assigns fresh ones; nothing downstream may depend on the absolute value, only on monotonicity within a partition.

```bash
npm run feeder -- --file <path> [--file <path> ...] [flags]
```

| Flag | Purpose |
| --- | --- |
| `--file <path>` | A capture file (repeatable — files are merged and re-sorted by timestamp/partition/offset). |
| `--topic <name>` | Default: `KAFKA_AUDIT_TOPIC` env, else `topic-event-audit`. |
| `--brokers <a,b>` | Default: `KAFKA_BROKERS` env, else `localhost:19092`. |
| `--speed burst\|real\|Nx` | `burst` (default): as fast as possible. `real`: honour inter-record gaps from `timestamp`. `Nx`: `real` gaps divided by N (e.g. `--speed 4x`). |
| `--only <id>` | Feed only records whose JSON contains this string — a deliberately simple substring match, not a modelled identifier-chain resolution (see `tools/capture-feeder/load-records.ts`). |
| `--delay-partition N=Xms` | Hold partition `N`'s records back by `X` ms, sent only after every other partition's records — forces deterministic out-of-order arrival instead of hoping the natural split reproduces. |
| `--duplicate <idx>[,idx]` | Re-emit the record(s) at this index (position in the loaded/filtered list) immediately after the original. |
| `--drop <operation>` | Omit every record whose `operation` tag matches. Repeatable. |
| `--corrupt <idx>[,idx]` | Emit malformed JSON instead of the record's real value — the unreadable-message skip path. |
| `--strip-signature <idx>[,idx]` | Remove `content.headers['fspiop-signature']` before emitting. |
| `--resign <idx>[,idx]` | Re-sign against a locally generated keypair (`npm run keys:generate -- <dfspId>` first, matching the record's own `fspiop-source`) — US-MLA-05's "verify against a locally re-signed fixture." |
| `--tamper-body <idx>[,idx]` | Mutate the body *after* signing (combine with `--resign`) — proves a tampered body fails verification distinctly. |
| `--loop` | Repeat the whole feed indefinitely — sustained load, memory behaviour. |

Every flag maps to an acceptance criterion with no other route to coverage (`environment-simulation.md` §3.1) — none is speculative.

## 4. `ppa-stub`

A test double for PPA, **never a re-implementation** — it must never translate, correlate, or accumulate transaction state (`environment-simulation.md` §3.2). Two listeners:

- **Business endpoints** (`/QUOTES`, `/FXQUOTES`, `/TRANSFERS`, `/FXTRANSFERS`), on `PPA_STUB_MTLS_PORT` (default `4443`), **mTLS** against the local CA generated by `npm run certs:generate`. Validates every body against `src/interfaces/event-envelope.schema.json` (imported directly, not duplicated — see the comment in `tools/ppa-stub/validator.ts`), returns `400` on drift, and records every **accepted** envelope, in receipt order, to JSONL at `PPA_STUB_OUTPUT` (default `tools/ppa-stub/output/received.jsonl`).
- **Control/health** (`/control`, `/health/live`, `/health/ready`), on `PPA_STUB_CONTROL_PORT` (default `4001`), plain HTTP — deliberately unauthenticated, matching the real PPA's own health-endpoint scoping (`core-knowledge.md` §6.2) and keeping the exit-criterion `curl` examples working without a client cert. Named `_CONTROL_PORT`, not the more obvious `PPA_STUB_PORT`, because Kubernetes auto-injects a same-named `<SERVICE_NAME>_PORT` variable into every pod that can see a Service named `ppa-stub` — found running this as a real K8s Service (`docs/deployment/local-deployment.md`), not a hypothetical.

```bash
curl -X POST http://localhost:4001/control -H 'Content-Type: application/json' \
  -d '{"mode":"503","afterN":2,"forMs":30000}'
```

| `mode` | Behaviour |
| --- | --- |
| `ok` (default) | Normal validate-and-record. |
| `503` | Every call returns 503. |
| `500` | Every call returns 500. |
| `4xx` | Every call returns `code` (default 400). |
| `timeout` | The call never responds — the caller's own client-side timeout must fire. |
| `flaky` | ~50% of calls return 500. |

`afterN`: the fault engages only once this many requests have already been served cleanly. `forMs`: the fault auto-reverts to `ok` after this many milliseconds. `POST /control/reset` clears the fault state **and** truncates the JSONL output — a convenience for golden-file automation (`tools/golden`), not part of the `environment-simulation.md` §3.2 contract itself.

**mTLS is real, not decorative** — a request without a client certificate fails at the TLS layer (`tlsv13 alert certificate required`), which is exactly the handshake-failure-as-transient path US-MLA-06 (R-22) needs to be genuine TLS to test:

```bash
curl --cacert tools/ppa-stub/certs/ca.crt \
     --cert tools/ppa-stub/certs/client.crt --key tools/ppa-stub/certs/client.key \
     -H 'Content-Type: application/json' -X POST https://localhost:4443/TRANSFERS -d '{...envelope...}'
```

## 5. `tools/golden` — golden-file regression

Targets the exact failure class that hurt the POC twice — a record silently stops being forwarded and nothing errors (`environment-simulation.md` §3.3). **Phase 1 has no envelope-construction logic yet**, so there is nothing downstream of Kafka to run a `ppa-stub`-JSONL diff against; that comparison starts paying off from Phase 2 onward. What this tool proves today, and what the Phase 1 exit criterion actually asks for: produce a capture onto a real broker, read the topic back, and diff the read-back against the source — per partition, in order, ignoring only absolute offset.

```bash
npm run golden -- --name <name> --file <path> [--file <path> ...]     # check against the checked-in golden
npm run golden:record -- --name <name> --file <path>                  # (re)record the golden baseline
```

Goldens recorded for the three named captures (`plan.md` §4): `01_MWK_to_ZMW_PRIMARY`, `raw_topic_slice_partition2`, `raw_export_500` — checked in at `tools/golden/goldens/*.golden.json`. Each run creates a throwaway scratch topic (`golden-<name>-<timestamp>`), sized to the source's own partition span, and deletes it afterward (`--keep-topic` to skip that).

## 6. `tools/scenario-library` — the named scenarios

Every scenario from `plan.md` §4's checklist, as data plus (where the harness alone is enough to run it) an executor:

```bash
npm run scenario -- --list
npm run scenario -- <name>
```

`feeder` scenarios run `capture-feeder` with the flags the scenario names. `stub-fault` scenarios `POST` to a **running** `ppa-stub`'s `/control`. `infra` scenarios (`broker-restart`, `mla-restart`, `two-mla-instances`) are documented procedures — `mla-restart` and `two-mla-instances` need the real MLA (Phase 2 onward) to observe the property they test, and print a note explaining that rather than attempting to fake it.

## 7. `tools/curate-fixtures`

Regenerates `__tests__/fixtures/curated/` — small, purpose-built record sets (classification cases, transfer/FX-quote rejections, party-lookup records) extracted byte-for-byte from `__tests__/fixtures/raw_export_500/raw_export_500.json`. See `__tests__/fixtures/curated/README.md` for what each file contains and its provenance.

```bash
npx ts-node --project tools/tsconfig.json tools/curate-fixtures/extract.ts
```

## 8. The one property that is *not* reproduced

**Offsets are not reproduced, ordering is.** The captures' original offsets (e.g. 74865–79081) are what Redpanda Console happened to assign when they were captured; a fresh local topic starts at 0 and assigns its own. Nothing in the MLA depends on the absolute offset value — only on **monotonicity within a partition**, which every tool in this directory preserves exactly. This is the one thing about the harness someone will assume is faithful and needs to be told explicitly is not.
