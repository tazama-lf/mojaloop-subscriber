ARG BUILD_IMAGE=node:22-bullseye
ARG RUN_IMAGE=gcr.io/distroless/nodejs22-debian12:nonroot

FROM ${BUILD_IMAGE} AS builder
LABEL stage=build
# TS -> JS stage

WORKDIR /home/app
COPY ./src ./src
COPY ./package*.json ./
COPY ./tsconfig.json ./

RUN npm ci --ignore-scripts
RUN npm run build

FROM ${BUILD_IMAGE} AS dep-resolver
LABEL stage=pre-prod
# To filter out dev dependencies from the final build

WORKDIR /home/app
COPY package*.json ./
RUN npm ci --omit=dev --ignore-scripts

FROM ${RUN_IMAGE} AS run-env
USER nonroot

WORKDIR /home/app
COPY --from=dep-resolver /home/app/node_modules ./node_modules
COPY --from=builder /home/app/build ./build
COPY package.json ./

ENV NODE_ENV=production
EXPOSE 3001

CMD ["build/index.js"]
