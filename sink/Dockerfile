# ---- build: compiles the release binary (librdkafka is built from C and linked statically)
FROM rust:1-slim-trixie AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends make g++ perl \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# BuildKit cache for the crate registry and target/: rebuilds only recompile what changed
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked && cp target/release/sd01-sink /usr/local/bin/sd01-sink

# ---- runtime: distroless (only glibc + libgcc, no shell) with a non-root user
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /usr/local/bin/sd01-sink /usr/local/bin/sd01-sink
ENV RUST_LOG=info
CMD ["sd01-sink"]
