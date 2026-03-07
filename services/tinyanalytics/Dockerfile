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
    && useradd --system --create-home --uid 10001 tinyanalytics \
    && mkdir -p /app/data \
    && chown -R tinyanalytics:tinyanalytics /app/data

COPY --from=builder /app/target/release/tinyanalytics /app/tinyanalytics

USER tinyanalytics

ENV ANALYTICS_HOST=0.0.0.0
ENV ANALYTICS_PORT=9000
ENV ANALYTICS_DB_PATH=/app/data/analytics_v0.db
ENV ANALYTICS_QUEUE_CAPACITY=4096
ENV ANALYTICS_MAX_SESSIONS=50
ENV ANALYTICS_SESSION_TTL_SECONDS=12

EXPOSE 9000
VOLUME ["/app/data"]

ENTRYPOINT ["/app/tinyanalytics"]
CMD ["serve"]
