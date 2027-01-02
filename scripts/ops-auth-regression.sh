#!/usr/bin/env bash
# Runs the Stage 2 /api/ops/** operator Bearer authentication and identity-binding regression suite
# against real PostgreSQL in Docker. Independent of scripts/drill.sh and the other special suites.
# Exit 0 only if all cases passed and Surefire reported the exact expected counts with zero skips.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p drill-results/ops-auth-regression
echo "== Starting real PostgreSQL for ops-auth regression =="
docker compose up -d --wait postgres

echo "== Running ops-auth regression =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-ops-auth-regression-in-container.sh
code=$?
set -e
echo "== ops-auth regression exit code: $code =="
exit "$code"
