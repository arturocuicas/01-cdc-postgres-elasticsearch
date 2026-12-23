# ---- build: compiles the release binary
FROM rust:1-slim-trixie AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# BuildKit cache for the crate registry and target/: rebuilds only recompile what changed
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked && cp target/release/sd01-api /usr/local/bin/sd01-api

# ---- runtime: distroless (only glibc + libgcc, no shell) with a non-root user
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /usr/local/bin/sd01-api /usr/local/bin/sd01-api
ENV BIND_ADDR=0.0.0.0:8000 RUST_LOG=info
EXPOSE 8000
CMD ["sd01-api"]
