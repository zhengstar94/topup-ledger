#!/usr/bin/env bash
# Runs the fail-closed consumer DB-fault regression suite against real PostgreSQL + Kafka in Docker.
# Independent of scripts/drill.sh and the other special regression suites. Exit 0 only if both cases
# passed and Surefire reported the exact expected counts with zero skips.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p drill-results/consumer-dbfault
echo "== Starting real PostgreSQL + Kafka for consumer-dbfault regression =="
docker compose up -d --wait postgres kafka

echo "== Running consumer-dbfault regression =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-consumer-dbfault-regression-in-container.sh
code=$?
set -e
echo "== consumer-dbfault regression exit code: $code =="
exit "$code"
