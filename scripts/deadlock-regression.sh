#!/usr/bin/env bash
# Runs the deterministic deadlock synchronization-barrier regression suite against real
# PostgreSQL + Kafka in Docker. Independent of scripts/drill.sh and the other special suites.
# Exit 0 only if both cases passed and Surefire reported the exact expected counts with zero skips.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p drill-results/deadlock-regression
echo "== Starting real PostgreSQL + Kafka for deadlock regression =="
docker compose up -d --wait postgres kafka

echo "== Running deadlock regression =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-deadlock-regression-in-container.sh
code=$?
set -e
echo "== deadlock regression exit code: $code =="
exit "$code"
