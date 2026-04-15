FROM rust:1.82-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.toml
RUN mkdir -p src && echo 'fn main() {}' > src/main.rs
RUN cargo build --release || true

COPY src src
RUN cargo build --release

FROM debian:bookworm-slim
RUN useradd -r -u 10001 -m astra
WORKDIR /app
COPY --from=builder /app/target/release/astra-relay /usr/local/bin/astra-relay
USER astra
EXPOSE 8080
ENV RUST_LOG=info,tower_http=info
ENV ASTRA_BIND_ADDR=0.0.0.0:8080
ENTRYPOINT ["/usr/local/bin/astra-relay"]
