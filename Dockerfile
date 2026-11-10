# Build stage: dependencies need Rust 1.91+ (alloy-tx-macros); the crate
# itself uses edition 2024 and let-chains.
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

# Runtime stage: a slim image with CA roots for the HTTPS APIs.
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/polymm /usr/local/bin/polymm
# Ledger and pending markets live here. Mount a persistent volume at /data,
# or the kill switch and pending settles reset on every redeploy.
ENV POLYMM_DATA_DIR=/data \
    RUST_LOG=polymm=info,polymarket_client_sdk_v2=warn,polymarket_client_sdk_v2::serde_helpers=error
WORKDIR /data
# SIGTERM makes polymm pull orders and wait up to 10 min for settles.
STOPSIGNAL SIGTERM
# A full CMD (no ENTRYPOINT), so a platform start command such as
# `polymm live --confirm` replaces it cleanly.
CMD ["polymm", "paper"]
