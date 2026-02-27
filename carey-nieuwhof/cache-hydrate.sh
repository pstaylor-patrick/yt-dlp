#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
IMAGE_NAME="${CAREY_IMAGE_NAME:-carey-nieuwhof-scraper}"

echo "Building docker image: ${IMAGE_NAME}"
docker build -t "${IMAGE_NAME}" "${SCRIPT_DIR}"

ENV_FILE="${ENV_FILE:-${SCRIPT_DIR}/.env.local}"
ENV_ARGS=()
if [[ -f "${ENV_FILE}" ]]; then
  ENV_ARGS+=(--env-file "${ENV_FILE}")
else
  echo "Env file not found at ${ENV_FILE}; relying on caller-provided environment."
fi

# Forward CAREY_* plus database URLs from the host environment.
while IFS='=' read -r name _; do
  if [[ "${name}" == CAREY_* ]]; then
    ENV_ARGS+=(-e "${name}")
  fi
done < <(env)

for name in POSTGRES_URL DATABASE_URL; do
  if [[ -n "${!name:-}" ]]; then
    ENV_ARGS+=(-e "${name}")
  fi
done

docker run --rm \
  -v "${SCRIPT_DIR}/scrape-youtube:/app/scrape-youtube" \
  -v "${SCRIPT_DIR}/db:/app/db" \
  "${ENV_ARGS[@]}" \
  "${IMAGE_NAME}" "$@"
