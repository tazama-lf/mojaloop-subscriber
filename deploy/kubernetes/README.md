# MLA Kubernetes Deployment

This directory contains the Kubernetes manifests required to deploy MLA (Mojaloop Ledger Adapter) to the
CCH cluster.

## Contents

| File | Purpose |
| --- | --- |
| `00-namespace.yaml` | Creates the `mla` namespace. |
| `01-configmap.yaml` | Static application configuration, owned and shipped by Paysys. |
| `02-env-configmap.yaml` | Environment-specific configuration (broker address, PPA address) — a template CCH fills in with real values and owns going forward. |
| `03-mla-deployment.yaml` | The `cch-mla` Deployment and Service. |

## Configuration Values

| Variable | Value | Status |
| --- | --- | --- |
| Container image | pinned by digest (`sha256:1e99…`, tag `a0437cd`) | Set. Digest pinning means the running version can never silently change under the same reference. This build includes fixes for all Critical- and High-severity issues identified during internal QA review; Medium- and Low-severity items remain open as follow-up work and will ship in a subsequent build. |
| `KAFKA_BROKERS` | placeholder in `02-env-configmap.yaml` | **To be set by CCH** to the Kafka broker address reachable from the deployment cluster. |
| `KAFKA_GROUP_ID` | `paysys_cch_mla` | Set. Confirmed not to conflict with existing consumer groups. Must remain dedicated to MLA — a shared or reused consumer group can disrupt existing payment processing. |
| `KAFKA_AUDIT_TOPIC` | `topic-event-audit` | Confirm this matches the deployment target (12 partitions, 7-day / 250MB retention). |
| `PPA_BASE_URL` | placeholder in `02-env-configmap.yaml` | **Pending** — set once the network path between MLA and PPA is established and the PPA address is available. |
| `JWS_VALIDATION_DISABLED` | `false` | Set, and must stay `false` outside an explicitly agreed testing window — see "Signature Validation" below. |
| Registry access | see below | Set. |
| mTLS certificates (MLA → PPA) | see below | Interim certificates provided; target architecture agreed — see "Certificate Provisioning". |
| JWS public keys | not provisioned | **Pending** delivery of DFSP public keys. |
| PII tokenization secret | not provisioned | **Pending** finalization of secret provisioning and rotation procedure. |
| Metrics / health scraping | no action required | `/metrics` and `/health/*` are exposed on the Service; connect your monitoring once the deployment is confirmed reachable. |

## Deployment Steps

1. Edit `02-env-configmap.yaml`: set `KAFKA_BROKERS` and `PPA_BASE_URL` to your environment's real values.
2. Apply the namespace:
   ```bash
   kubectl apply -f 00-namespace.yaml
   ```
3. Create the registry credential (see "Registry Access" below):
   ```bash
   kubectl create secret docker-registry cch-mla-registry \
     --namespace mla \
     --docker-server=ghcr.io \
     --docker-username=<YOUR-GITHUB-USERNAME> \
     --docker-password=<YOUR-GITHUB-PAT-WITH-read:packages>
   ```
4. Apply the configuration:
   ```bash
   kubectl apply -f 01-configmap.yaml
   kubectl apply -f 02-env-configmap.yaml
   ```
5. Create the mTLS secret (see "Certificate Provisioning" below):
   ```bash
   kubectl create secret generic cch-mla-ppa-mtls --namespace mla \
     --from-file=ca.crt=ca.crt --from-file=client.crt=client.crt --from-file=client.key=client.key
   ```
6. Deploy:
   ```bash
   kubectl apply -f 03-mla-deployment.yaml
   ```

**Note:** the pod will not reach `Ready` until the `cch-mla-jws-keys` and `cch-mla-pii-secret` secrets
also exist, as readiness depends on both the Kafka connection and successful loading of the PII secret.
These two secrets are pending separately (see the table above) and are not created by these steps.

## Registry Access

Image registry: **GitHub Container Registry** — `ghcr.io/psl-izyane-cch-frms/cch-mla`.

Pull access is granted by being added as a collaborator on the `psl-izyane-cch-frms/cch-mla` repository;
authenticate with a personal access token scoped to `read:packages` for that account, used as the
password in the `docker login`/`kubectl create secret` commands above.

The image reference in `03-mla-deployment.yaml` is pinned by digest rather than by tag, so the same
reference can never resolve to different content later. As new builds are pushed, a new digest is
issued each time; the digest is expected to change between deployment rounds while testing is ongoing,
and will stabilize once a build is finalized.

## Signature Validation

`JWS_VALIDATION_DISABLED` (default `false`) is a testing-only bypass: when `true`, MLA treats every
record as signature-valid without checking it. It exists because DFSP signature keys are not yet
provisioned end to end, and must never run outside an explicitly agreed testing window — it is not a
substitute for the hub's own signature checks and is not intended as a long-term configuration.

Enabling it is loudly observable, on purpose: a `WARN`-level log line at startup, and the
`mla_jws_validation_bypassed` metric (`1` while active) so it can be alerted on independently of this
document.

## Certificate Provisioning

MLA authenticates to PPA using mutual TLS. The agreed target architecture is a dedicated ingress gateway
on the Paysys side, terminating this mTLS in front of PPA under a certificate authority issued
specifically for this link (not PPA's own service-mesh identity) — full detail on request. That gateway
is new infrastructure and is not yet built.

**Until it is, an interim bridge is provided**, issued the same way the target design intends (a
dedicated authority, used for nothing else):

- A dedicated certificate authority, issued for this purpose only.
- A client certificate for MLA, signed by that authority.

These files (`ca.crt`, `client.crt`, `client.key`) are provided separately from this repository — key
material is never committed. To complete the trust relationship in the interim:

1. Create the `cch-mla-ppa-mtls` secret from the three files (step 5 above).
2. The PPA endpoint must also be configured to trust this certificate authority (add `ca.crt` to its
   trust store, or reissue PPA's own certificate under the same authority). This is a configuration step
   on the PPA side and is tracked separately.
3. Once the ingress gateway is live, MLA is reissued a client certificate under the gateway's own
   authority and this interim CA is retired — no change to the secret's structure or mount path is
   required.

## Outstanding Items

- **Package-to-repository link** — the `cch-mla` GHCR package must be connected to the `cch-mla` repo
  (via the package's own Settings page) for a repo collaborator's access to actually govern the pull;
  this doesn't happen automatically from a manual `docker push`.
- **JWS public keys** — required for signature verification; not yet provisioned.
- **PII tokenization secret** — provisioning and rotation procedure still to be finalized.
- **Network policy** — an egress rule restricting MLA's outbound traffic to the PPA endpoint should be
  added once that endpoint's address is finalized.
- **Ingress gateway** — the target mTLS architecture (see "Certificate Provisioning") is new
  infrastructure on the Paysys side, not yet built.
- **Helm chart** — these are plain Kubernetes manifests, applied directly with `kubectl apply -f`. A Helm
  chart can be produced instead if preferred.
