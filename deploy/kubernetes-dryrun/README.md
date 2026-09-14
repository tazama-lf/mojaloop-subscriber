# MLA Kubernetes dry run — manifests

Not the manifests to send to COMESA. These are for the local dry run described in
`docs/deployment/local-deployment.md`, run against the `mojaloop-fx` kind cluster on `10.0.150.69`,
proving `../../docs/deployment/MLA-deployment-kubernetes.md`'s deliverable set actually works before that
document's real manifests (with CCH's real values) go to Oscar's team.

Apply order matters (`ppa-stub` before `cch-mla`, since MLA's readiness doesn't gate on it but you want a
working downstream to see through the whole path on first boot):

```bash
kubectl apply -f 00-configmap.yaml
kubectl apply -f 01-ppastub-deployment.yaml
kubectl apply -f 02-mla-deployment.yaml
```

Secrets (`cch-mla-ppa-mtls`, `cch-ppastub-server-tls`, `cch-mla-jws-keys`, `cch-mla-pii-secret`) are
created directly with `kubectl create secret generic` from locally generated files — see
`local-deployment.md` §4/§10, not committed here as manifests since they'd otherwise need real secret
material inlined into a YAML file.
