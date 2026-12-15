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
| Container image | pinned by digest (`sha256:2064…`, tag `61a19c3`) | Set. Digest pinning means the running version can never silently change under the same reference. This build is `1e7610e` plus two changes: `/health/live` reports DOWN once the Kafka consumer has stopped for good, so Kubernetes restarts the pod instead of leaving it up but not consuming (CCH UAT round 5 D4); and a Snappy codec, so a Snappy-compressed batch no longer stops consumption. `1e7610e` includes fixes for all Critical- and High-severity issues identified during internal QA review (Medium- and Low-severity items remain open as follow-up work) and removes MLA's own DFSP signature validation — the switch already validates every message before it reaches the audit topic, so a second validation in MLA guarded nothing. |
| `KAFKA_BROKERS` | placeholder in `02-env-configmap.yaml` | **To be set by CCH** to the Kafka broker address reachable from the deployment cluster. |
| `KAFKA_GROUP_ID` | `paysys_cch_mla` | Set. Confirmed not to conflict with existing consumer groups. Must remain dedicated to MLA — a shared or reused consumer group can disrupt existing payment processing. |
| `KAFKA_AUDIT_TOPIC` | `topic-event-audit` | Confirm this matches the deployment target (12 partitions, 7-day / 250MB retention). |
| `PPA_BASE_URL` | placeholder in `02-env-configmap.yaml` | **Pending** — set once the network path between MLA and PPA is established and the PPA address is available. |
| Registry access | see below | Set. |
| mTLS certificates (MLA → PPA) | see below | Interim certificates provided; target architecture agreed — see "Certificate Provisioning". |
| PII tokenization secret | not provisioned | **Pending** — CCH still needs to create the secret. Format, minimum length and provisioning command are documented below ("PII Tokenization Secret"); rotation is deliberately out of scope, not pending. |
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

**Note:** the pod will not reach `Ready` until the `cch-mla-pii-secret` secret also exists, as readiness
depends on both the Kafka connection and successful loading of the PII secret. That secret is pending
separately (see the table above) and is not created by these steps.

## Registry Access

Image registry: **GitHub Container Registry** — `ghcr.io/psl-izyane-cch-frms/cch-mla`.

Pull access is granted directly on the package itself (package Settings → "Manage access" → "Invite
teams or people", role Read) — not via repository collaboration, which would also expose the private
source repo. Confirmed working: an invited account with Read access pulled successfully using their own
personal access token (`read:packages` scope), used as the password in the `docker login`/
`kubectl create secret` commands above.

The image reference in `03-mla-deployment.yaml` is pinned by digest rather than by tag, so the same
reference can never resolve to different content later. As new builds are pushed, a new digest is
issued each time; the digest is expected to change between deployment rounds while testing is ongoing,
and will stabilize once a build is finalized.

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

## PII Tokenization Secret

MLA uses this secret as an HMAC key to tokenize PII fields before they leave the process (`US-PII-01`,
`US-PII-02`). It is read once, from a mounted file, at process startup.

**Format:** raw bytes, used exactly as the HMAC key — not base64, not any other encoding. Surrounding
whitespace (spaces, tabs, `\r`, `\n`) is trimmed from both ends before use, so a value created with
`echo` or a YAML block scalar (which typically appends a trailing newline) still produces the same
token as the same value without one. **Minimum length: 32 bytes.** A shorter secret, or a secret that
is empty or only whitespace, is refused at boot — MLA will not start rather than tokenize with a weak
or unkeyed key.

**Provisioning:**

```bash
kubectl create secret generic cch-mla-pii-secret --namespace mla --from-file=secret=<path-to-32-random-bytes>
```

Generate the file with, for example, `openssl rand -out secret 32` or `head -c 32 /dev/urandom > secret`
— any source of 32+ cryptographically random bytes. `--from-file` mounts the file's bytes into the pod
unmodified; no encoding step is needed on either side.

**This secret has no rotation procedure** — it is long-lived, generated once and not currently rotated
(confirmed [2026-09-22]; see `plan.md` §16). Changing it changes every subsequent MSISDN/name token, so
treat it with the same care as key material anywhere else in the system: never commit it, never log it.
MLA logs a short, non-reversible fingerprint of the loaded secret at boot (at `debug` log level) so two
environments' keys can be confirmed to match, or confirmed to differ, without exposing either.

## Outstanding Items

- **PII tokenization secret** — provisioning is documented above; rotation is explicitly out of scope
  (see above), not merely pending.
- **Network policy** — an egress rule restricting MLA's outbound traffic to the PPA endpoint should be
  added once that endpoint's address is finalized.
- **Ingress gateway** — the target mTLS architecture (see "Certificate Provisioning") is new
  infrastructure on the Paysys side, not yet built.
- **Helm chart** — these are plain Kubernetes manifests, applied directly with `kubectl apply -f`. A Helm
  chart can be produced instead if preferred.
