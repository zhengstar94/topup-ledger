#!/usr/bin/env bash
# Lightweight Outbox Phase 2C active partial-index correctness suite.
set -euo pipefail
cd "$(dirname "$0")/.."

rm -rf drill-results/outbox-phase2c
mkdir -p drill-results/outbox-phase2c

echo "== Running outbox-phase2c lightweight tests =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-outbox-phase2c-regression-in-container.sh
code=$?
set -e
echo "== outbox-phase2c regression exit code: $code =="
exit "$code"
