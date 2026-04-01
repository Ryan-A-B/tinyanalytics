# syntax=docker/dockerfile:1

FROM rust:1.93-slim-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release

FROM debian:bookworm-slim AS runtime
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 tinyanalytics \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /app --shell /usr/sbin/nologin tinyanalytics \
    && mkdir -p /app/data \
    && chown -R 10001:10001 /app

COPY --from=builder --chown=10001:10001 /app/target/release/tinyanalytics /app/tinyanalytics

ENV ANALYTICS_HOST=0.0.0.0
ENV ANALYTICS_PORT=9000
ENV ANALYTICS_DB_PATH=/app/data/analytics_v0.db
ENV ANALYTICS_QUEUE_CAPACITY=4096
ENV ANALYTICS_MAX_SESSIONS=50
ENV ANALYTICS_SESSION_TTL_SECONDS=12

EXPOSE 9000
VOLUME ["/app/data"]
USER 10001:10001

ENTRYPOINT ["/app/tinyanalytics"]
CMD ["serve"]
