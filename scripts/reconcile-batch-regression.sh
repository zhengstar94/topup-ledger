#!/usr/bin/env bash
# Runs the lightweight reconcile-batch regression suite against real PostgreSQL in Docker.
# Independent of scripts/drill.sh (the 53 milestone drills). Exit 0 only if every case passed
# and Surefire reported a non-zero number of executed tests.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p drill-results/special-regression
echo "== Starting real PostgreSQL for reconcile-batch regression =="
docker compose up -d --wait postgres

echo "== Running reconcile-batch regression =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-reconcile-batch-regression-in-container.sh
code=$?
set -e
echo "== reconcile-batch regression exit code: $code =="
exit "$code"
