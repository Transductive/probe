# syntax=docker/dockerfile:1
FROM node:24-bookworm-slim AS ui
WORKDIR /web
ENV CI=true SCARF_ANALYTICS=false NODE_OPTIONS=--max-old-space-size=4096
RUN npm install --global pnpm@11.25.0
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
RUN --mount=type=cache,target=/pnpm/store pnpm install --frozen-lockfile --store-dir=/pnpm/store
COPY web/ ./
RUN pnpm build

FROM rust:1.100.1-bookworm AS build
WORKDIR /work
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    cargo build --locked -j 6 && cp target/debug/probe /probe

FROM debian:bookworm-slim
RUN apt-get update -qq && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /probe /usr/local/bin/probe
COPY --from=ui /web/dist /usr/local/share/probe/ui
COPY config/catalogs.json /etc/probe/catalogs.json
RUN mkdir -p /var/lib/probe && chown 65532:65532 /var/lib/probe
ENV PROBE_UI_DIR=/usr/local/share/probe/ui \
    PROBE_CATALOG_CONFIG=/etc/probe/catalogs.json \
    PROBE_CATALOG_REGISTRY=/var/lib/probe/catalogs.runtime.json
USER 65532:65532
EXPOSE 8080 50051
ENTRYPOINT ["/usr/local/bin/probe"]
