#!/usr/bin/env bash
# Runs the Stage 1 channel-callback HMAC-SHA256 signature regression suite against real
# PostgreSQL in Docker. Independent of scripts/drill.sh and the other special suites.
# Exit 0 only if all cases passed and Surefire reported the exact expected counts with zero skips.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p drill-results/callback-signature-regression
echo "== Starting real PostgreSQL for callback-signature regression =="
docker compose up -d --wait postgres

echo "== Running callback-signature regression =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-callback-signature-regression-in-container.sh
code=$?
set -e
echo "== callback-signature regression exit code: $code =="
exit "$code"
