#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DATA_DIR="${SCRIPT_DIR}/services/tinyanalytics/data"

IMAGE_TAG="${1:-tinyanalytics:v0}"
HOST_PORT="${2:-4500}"
CONTAINER_PORT="${3:-8080}"

mkdir -p "${DATA_DIR}"
chmod 0777 "${DATA_DIR}"

echo "Running Docker image: ${IMAGE_TAG}"
echo "Ports: ${HOST_PORT}:${CONTAINER_PORT}"
echo "Data mount: ${DATA_DIR}:/app/data"

docker run --rm \
  -p "${HOST_PORT}:${CONTAINER_PORT}" \
  -v "${DATA_DIR}:/app/data" \
  "${IMAGE_TAG}"
