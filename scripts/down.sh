#!/usr/bin/env bash
# Stops the environment and removes its containers and volumes.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile drills down -v --remove-orphans
