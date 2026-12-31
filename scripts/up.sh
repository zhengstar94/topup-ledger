#!/usr/bin/env bash
# Builds and starts the environment: PostgreSQL, Kafka, the ledger application and the simulated channel.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d --build --wait postgres kafka channel-sim app
docker compose ps
echo "ledger-app:  http://localhost:8080"
echo "channel-sim: http://localhost:8090"
