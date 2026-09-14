#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Generates a local self-signed CA plus a server cert (for ppa-stub) and a
# client cert (for whatever POSTs to it - capture-feeder's scenario runner,
# curl, or eventually the real MLA's delivery client in Phase 5) - the local
# CA environment-simulation.md §3.2 requires ppa-stub to speak mTLS against.
#
# Dev/test only. Never committed (tools/ppa-stub/certs/ is gitignored) -
# regenerate per machine with `npm run certs:generate`.
#
# PPA_STUB_EXTRA_SAN: optional, comma-separated extra SAN entries (e.g.
# "DNS:ppa-stub.mla.svc.cluster.local") appended to the server cert - for
# running ppa-stub as a real Service (a Kubernetes dry run) rather than on
# localhost. Unset by default, so plain `npm run certs:generate` for the
# docker-compose harness is unchanged.
set -euo pipefail

CERT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/certs"
mkdir -p "$CERT_DIR"
cd "$CERT_DIR"

DAYS=825
SERVER_SAN="DNS:localhost, IP:127.0.0.1"
if [ -n "${PPA_STUB_EXTRA_SAN:-}" ]; then
  SERVER_SAN="$SERVER_SAN, $PPA_STUB_EXTRA_SAN"
fi

echo "Generating local CA..."
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout ca.key -out ca.crt -days "$DAYS" \
  -subj "/O=cch-mla dev harness/CN=cch-mla-harness-ca" 2>/dev/null

echo "Generating server cert (ppa-stub), SAN: $SERVER_SAN ..."
openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr \
  -subj "/O=cch-mla dev harness/CN=localhost" 2>/dev/null
cat > server.ext <<EOF
subjectAltName = $SERVER_SAN
extendedKeyUsage = serverAuth
EOF
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days "$DAYS" -extfile server.ext 2>/dev/null

echo "Generating client cert (capture-feeder / test caller)..."
openssl req -newkey rsa:2048 -nodes -keyout client.key -out client.csr \
  -subj "/O=cch-mla dev harness/CN=cch-mla-client" 2>/dev/null
cat > client.ext <<EOF
extendedKeyUsage = clientAuth
EOF
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days "$DAYS" -extfile client.ext 2>/dev/null

rm -f server.csr client.csr server.ext client.ext ca.srl

echo "Done. Certs written to $CERT_DIR:"
ls -1 "$CERT_DIR"
