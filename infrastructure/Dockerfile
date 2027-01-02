# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
ARG PROBE_BUILD_SOURCE=rust-source

FROM node:26-bookworm-slim@sha256:91800df00693b328158b9ed5ed77eb28d63afdba500fed37789eed57dc17e214 AS ui-source
WORKDIR /web
ENV CI=true SCARF_ANALYTICS=false NODE_OPTIONS=--max-old-space-size=4096
RUN npm install --global pnpm@11.25.0
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
RUN --mount=type=cache,target=/pnpm/store pnpm install --frozen-lockfile --store-dir=/pnpm/store
COPY web/ ./

FROM ui-source AS ui-tests
RUN node --test test/*.test.mjs

FROM ui-tests AS ui-check
RUN pnpm exec tsc --noEmit

# The package build already type-checks before bundling with Vite.
FROM ui-tests AS ui
RUN pnpm build

FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS rust-toolchain

FROM rust-toolchain AS rust-source
WORKDIR /work
COPY Cargo.toml Cargo.lock ./
COPY src ./src

FROM rust-source AS formatted
RUN rustup component add rustfmt && cargo fmt --all --check

FROM formatted AS test
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/work/target \
    cargo test --locked -j 2 && \
    cargo test --locked --no-default-features --lib -j 2 && \
    cargo test --locked --no-default-features --features monitor --lib -j 2

FROM formatted AS lint
RUN rustup component add clippy
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/work/target \
    cargo clippy --locked --all-targets --all-features -j 2 -- -D warnings

FROM rust-source AS rust-docs
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/work/target \
    RUSTDOCFLAGS="-D warnings -D missing_docs" cargo doc --locked --no-deps --lib --all-features --document-private-items -j 2 && \
    cp -a target/doc /docs

FROM scratch AS docs
COPY --from=rust-docs /docs/ /

# Remote BuildKit caches export layers but omit the local cache mounts below.
# Keep CI dependencies in a layer keyed by the toolchain and Cargo manifests.
FROM rust-toolchain AS ci-release-source
WORKDIR /ci
ENV CARGO_HOME=/ci/cargo
ARG PROBE_BUILD_JOBS=2
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && touch src/lib.rs && \
    cargo build --locked --release --lib -j "$PROBE_BUILD_JOBS" && \
    cargo clean --locked --release -p probe && rm src/lib.rs
COPY src ./src

FROM ${PROBE_BUILD_SOURCE} AS build
ARG PROBE_BUILD_PROFILE=release
ARG PROBE_BUILD_JOBS=4
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/work/target \
    cargo build --locked --profile "$PROBE_BUILD_PROFILE" -j "$PROBE_BUILD_JOBS" && \
    if [ "$PROBE_BUILD_PROFILE" = dev ]; then cp target/debug/probe /probe; else cp "target/$PROBE_BUILD_PROFILE/probe" /probe; fi
RUN install -d -o 65532 -g 65532 -m 0755 /runtime-data

FROM cgr.dev/chainguard/glibc-dynamic:latest@sha256:ec0f05adaabc2f25e9c7c762d168a95bc9b5d094cabd524dd56f034279cf1a77
COPY --from=build /probe /usr/local/bin/probe
COPY --from=ui /web/dist /usr/local/share/probe/ui
COPY --from=build --chown=65532:65532 /runtime-data /var/lib/probe
ENV PROBE_UI_DIR=/usr/local/share/probe/ui \
    PROBE_CATALOG_REGISTRY=/var/lib/probe/catalogs.runtime.json \
    PROBE_MONITOR_STATE_FILE=/var/lib/probe/monitor.runtime.json
USER 65532:65532
EXPOSE 8080 50051
ENTRYPOINT ["/usr/local/bin/probe"]
