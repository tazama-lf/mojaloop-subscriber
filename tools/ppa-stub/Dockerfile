# SPDX-License-Identifier: Apache-2.0
#
# ppa-stub as a container — for running it as a real Kubernetes Service in a
# dry run of MLA-deployment-kubernetes.md (docs/deployment/local-deployment.md),
# not for shipping anywhere near COMESA. This is a test double, so unlike
# cch-mla's own Dockerfile it does not need a distroless multi-stage build —
# a single stage running ts-node directly is the right amount of engineering
# for something that only ever runs in our own dry-run/dev environments.
FROM node:22-bullseye

WORKDIR /home/app
COPY package*.json ./
RUN npm ci --ignore-scripts
COPY tools ./tools
COPY src/interfaces ./src/interfaces

ENV NODE_ENV=production
EXPOSE 4001 4443

CMD ["npx", "ts-node", "--project", "tools/tsconfig.json", "tools/ppa-stub/index.ts"]
