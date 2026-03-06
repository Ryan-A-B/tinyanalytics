#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/dev.docker-compose.yml"
DATA_DIR="${SCRIPT_DIR}/services/tinyanalytics/data"
DB_FILE="${DATA_DIR}/analytics_v0.db"

mkdir -p "${DATA_DIR}"
chmod 0777 "${DATA_DIR}"
if [[ -f "${DB_FILE}" && ! -w "${DB_FILE}" ]]; then
  docker run --rm -v "${DATA_DIR}:/data" alpine:3.20 sh -c \
    'chown -R 10001:10001 /data && chmod 0777 /data && chmod 0666 /data/analytics_v0.db || true'
fi

docker compose -f "${COMPOSE_FILE}" up --build "$@"
