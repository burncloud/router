FROM rust:1.100.0-bookworm AS builder

WORKDIR /src

COPY rust-toolchain.toml Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --locked --release -p relay-server \
    && chmod 0555 /src/target/release/relay-server

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 65532 relay \
    && useradd --system --uid 65532 --gid 65532 --no-create-home --no-log-init --home-dir /nonexistent --shell /usr/sbin/nologin relay \
    && install -d -o 0 -g 65532 -m 0550 /etc/relay-server \
    && install -d -o 65532 -g 65532 -m 0700 /var/lib/relay-server

ENV XDG_STATE_HOME=/var/lib/relay-server
VOLUME ["/var/lib/relay-server"]

COPY --from=builder --chown=0:65532 /src/target/release/relay-server /usr/local/bin/relay-server
COPY --chown=0:65532 docker/config.toml /etc/relay-server/config.toml

RUN chmod 0440 /etc/relay-server/config.toml

EXPOSE 8080

USER 65532:65532

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD out=$(curl -sS --noproxy '*' --max-time 2 -w ':%{http_code}' http://127.0.0.1:8080/healthz) && [ "$out" = 'ok:200' ] || exit 1

ENTRYPOINT ["/usr/local/bin/relay-server"]
CMD ["/etc/relay-server/config.toml"]
