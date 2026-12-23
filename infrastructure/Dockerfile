# syntax=docker/dockerfile:1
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
USER 65532:65532
EXPOSE 8080 50051
ENTRYPOINT ["/usr/local/bin/probe"]
