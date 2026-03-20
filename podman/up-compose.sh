#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/docker-compose.yaml"

if ! command -v podman >/dev/null 2>&1; then
  echo "Podman não encontrado no PATH." >&2
  exit 1
fi

if ! podman compose version >/dev/null 2>&1; then
  echo "podman compose não está disponível. Instale podman-compose/compose plugin." >&2
  exit 1
fi

podman compose -f "${COMPOSE_FILE}" up -d
podman compose -f "${COMPOSE_FILE}" ps
