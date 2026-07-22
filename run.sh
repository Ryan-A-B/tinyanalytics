#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DATA_DIR="${SCRIPT_DIR}/services/tinyanalytics/data"

IMAGE_TAG="${1:-tinyanalytics:v0}"
HOST_PORT="${2:-9000}"
CONTAINER_PORT="${3:-9000}"
: "${ANALYTICS_JWT_SECRET:?Set ANALYTICS_JWT_SECRET before running TinyAnalytics}"

mkdir -p "${DATA_DIR}"

echo "Running Docker image: ${IMAGE_TAG}"
echo "Ports: ${HOST_PORT}:${CONTAINER_PORT}"
echo "Data mount: ${DATA_DIR}:/app/data"

docker run --rm \
  --user "$(id -u):$(id -g)" \
  -p "${HOST_PORT}:${CONTAINER_PORT}" \
  -v "${DATA_DIR}:/app/data" \
  -e ANALYTICS_JWT_SECRET \
  "${IMAGE_TAG}"
