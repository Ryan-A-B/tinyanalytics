#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/dev.docker-compose.yml"
DATA_DIR="${SCRIPT_DIR}/services/tinyanalytics/data"

mkdir -p "${DATA_DIR}"

docker compose -f "${COMPOSE_FILE}" up --build "$@"
