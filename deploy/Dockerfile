# Multi-stage Linux build for AWS EC2 / ECS / EKS (x86_64 & arm64)
FROM rust:1-bookworm AS builder

WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates

RUN cargo build --release --bin ironledger-node --bin ironledger-cli

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -m -d /var/lib/ironledger ironledger

COPY --from=builder /src/target/release/ironledger-node /usr/local/bin/ironledger-node
COPY --from=builder /src/target/release/ironledger-cli /usr/local/bin/ironledger-cli

USER ironledger
VOLUME ["/var/lib/ironledger"]
EXPOSE 50051 6001 9090

ENTRYPOINT ["/usr/local/bin/ironledger-node"]
