#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_DIR="${SCRIPT_DIR}/services/tinyanalytics"

IMAGE_TAG="${1:-tinyanalytics:v0}"

echo "Building Docker image: ${IMAGE_TAG}"
docker build -t "${IMAGE_TAG}" "${SERVICE_DIR}"
