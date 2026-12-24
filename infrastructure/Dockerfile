# syntax=docker/dockerfile:1
FROM node:24-bookworm-slim AS ui
WORKDIR /web
ENV CI=true SCARF_ANALYTICS=false NODE_OPTIONS=--max-old-space-size=4096
RUN npm install --global pnpm@11.25.0
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
RUN --mount=type=cache,target=/pnpm/store pnpm install --frozen-lockfile --store-dir=/pnpm/store
COPY web/ ./
RUN pnpm build

FROM rust:1.100.1-bookworm AS rust-source
WORKDIR /work
COPY Cargo.toml Cargo.lock ./
COPY src ./src

FROM rust-source AS test
RUN rustup component add rustfmt && cargo fmt --all --check
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    cargo test --locked -j 2 && \
    cargo test --locked --no-default-features --lib -j 2 && \
    cargo test --locked --no-default-features --features monitor --lib -j 2

FROM rust-source AS build
ARG PROBE_BUILD_PROFILE=release
ARG PROBE_BUILD_JOBS=4
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    cargo build --locked --profile "$PROBE_BUILD_PROFILE" -j "$PROBE_BUILD_JOBS" && \
    if [ "$PROBE_BUILD_PROFILE" = dev ]; then cp target/debug/probe /probe; else cp "target/$PROBE_BUILD_PROFILE/probe" /probe; fi
RUN install -d -o 65532 -g 65532 -m 0755 /runtime-data

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /probe /usr/local/bin/probe
COPY --from=ui /web/dist /usr/local/share/probe/ui
COPY --from=build --chown=65532:65532 /runtime-data /var/lib/probe
ENV PROBE_UI_DIR=/usr/local/share/probe/ui \
    PROBE_CATALOG_REGISTRY=/var/lib/probe/catalogs.runtime.json \
    PROBE_MONITOR_STATE_FILE=/var/lib/probe/monitor.runtime.json
USER 65532:65532
EXPOSE 8080 50051
ENTRYPOINT ["/usr/local/bin/probe"]
