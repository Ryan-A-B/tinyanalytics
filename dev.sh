#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/dev.docker-compose.yml"
DATA_DIR="${SCRIPT_DIR}/services/tinyanalytics/data"

mkdir -p "${DATA_DIR}"

# Match the bind-mounted directory owner so the backend can create its lock
# and session files without making the development container privileged.
export TINYANALYTICS_UID="$(id -u)"
export TINYANALYTICS_GID="$(id -g)"

docker compose -f "${COMPOSE_FILE}" up --build "$@"
