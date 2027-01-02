#!/usr/bin/env bash
# Runs the ADR-4 top-up manual-resolution Maker-Checker regression suite against real
# PostgreSQL + Kafka in Docker. Independent of scripts/drill.sh and the other special suites.
# Exit 0 only if all cases passed and Surefire reported the exact expected counts with zero skips.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p drill-results/manual-resolution-regression
echo "== Starting real PostgreSQL + Kafka for manual-resolution regression =="
docker compose up -d --wait postgres kafka

echo "== Running manual-resolution regression =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-manual-resolution-regression-in-container.sh
code=$?
set -e
echo "== manual-resolution regression exit code: $code =="
exit "$code"
