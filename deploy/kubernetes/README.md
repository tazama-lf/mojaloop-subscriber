# MLA Kubernetes Deployment

This directory contains the Kubernetes manifests required to deploy MLA (Mojaloop Ledger Adapter) to the
CCH cluster.

## Contents

| File | Purpose |
| --- | --- |
| `00-namespace.yaml` | Creates the `mla` namespace. |
| `01-configmap.yaml` | Application configuration. |
| `02-mla-deployment.yaml` | The `cch-mla` Deployment and Service. |

## Configuration Values

| Variable | Value | Status |
| --- | --- | --- |
| Container image | `10.0.70.91:5005/open-frms/cch-frms/cch-mla:a0437cd` | Set. Pinned to a specific build, not `latest`, so the running version is always traceable. This build includes fixes for all Critical- and High-severity issues identified during internal QA review; Medium- and Low-severity items remain open as follow-up work and will ship in a subsequent build. |
| `KAFKA_BROKERS` | placeholder | **To be set by CCH** to the Kafka broker address reachable from the deployment cluster. |
| `KAFKA_GROUP_ID` | `paysys_cch_mla` | Set. Confirmed not to conflict with existing consumer groups. Must remain dedicated to MLA — a shared or reused consumer group can disrupt existing payment processing. |
| `KAFKA_AUDIT_TOPIC` | `topic-event-audit` | Confirm this matches the deployment target (12 partitions, 7-day / 250MB retention). |
| `PPA_BASE_URL` | placeholder | **Pending** — set once the network path between MLA and PPA is established and the PPA address is available. |
| Registry access | see below | Set. |
| mTLS certificates (MLA → PPA) | see below | Interim certificates provided; see "Certificate Provisioning". |
| JWS public keys | not provisioned | **Pending** delivery of DFSP public keys. |
| PII tokenization secret | not provisioned | **Pending** finalization of secret provisioning and rotation procedure. |
| Metrics / health scraping | no action required | `/metrics` and `/health/*` are exposed on the Service; connect your monitoring once the deployment is confirmed reachable. |

## Deployment Steps

1. Edit `01-configmap.yaml`: set `KAFKA_BROKERS` to the correct value.
2. Apply the namespace:
   ```bash
   kubectl apply -f 00-namespace.yaml
   ```
3. Create the registry credential (see "Registry Access" below):
   ```bash
   kubectl create secret docker-registry cch-mla-registry \
     --namespace mla \
     --docker-server=10.0.70.91:5005 \
     --docker-username=<DEPLOY-TOKEN-USERNAME> \
     --docker-password=<DEPLOY-TOKEN-VALUE>
   ```
4. Apply the configuration:
   ```bash
   kubectl apply -f 01-configmap.yaml
   ```
5. Create the mTLS secret (see "Certificate Provisioning" below):
   ```bash
   kubectl create secret generic cch-mla-ppa-mtls --namespace mla \
     --from-file=ca.crt=ca.crt --from-file=client.crt=client.crt --from-file=client.key=client.key
   ```
6. Deploy:
   ```bash
   kubectl apply -f 02-mla-deployment.yaml
   ```

**Note:** the pod will not reach `Ready` until the `cch-mla-jws-keys` and `cch-mla-pii-secret` secrets
also exist, as readiness depends on both the Kafka connection and successful loading of the PII secret.
These two secrets are pending separately (see the table above) and are not created by these steps.

## Registry Access

Image registry: `10.0.70.91:5005/open-frms/cch-frms/cch-mla`

A read-only deploy token (`comesa-mla-deploy`) has been created for pulling this image and has been
verified to work. The token credentials are provided separately from this repository and should never
be committed to it.

## Certificate Provisioning

MLA authenticates to PPA using mutual TLS. Since MLA and PPA currently sit in separate, independently
managed environments, an interim certificate authority has been issued to bridge the two until a shared
certificate management solution is in place:

- A dedicated certificate authority, issued for this purpose only.
- A client certificate for MLA, signed by that authority.

These files (`ca.crt`, `client.crt`, `client.key`) are provided separately from this repository — key
material is never committed. To complete the trust relationship:

1. Create the `cch-mla-ppa-mtls` secret from the three files (step 5 above).
2. The PPA endpoint must also be configured to trust this certificate authority (add `ca.crt` to its
   trust store, or reissue PPA's own certificate under the same authority). This is a configuration step
   on the PPA side and is tracked separately.
3. When a shared certificate management solution becomes available, both sides can reissue under it and
   retire this interim authority — no change to the secret's structure or mount path is required.

## Outstanding Items

- **JWS public keys** — required for signature verification; not yet provisioned.
- **PII tokenization secret** — provisioning and rotation procedure still to be finalized.
- **Network policy** — an egress rule restricting MLA's outbound traffic to the PPA endpoint should be
  added once that endpoint's address is finalized.
- **Helm chart** — these are plain Kubernetes manifests, applied directly with `kubectl apply -f`. A Helm
  chart can be produced instead if preferred.
