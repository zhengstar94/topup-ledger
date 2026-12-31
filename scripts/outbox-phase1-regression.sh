#!/usr/bin/env bash
# Lightweight Outbox Phase 1 correctness suite.
set -euo pipefail
cd "$(dirname "$0")/.."

# Clean old host-side output before this run (in-container script also cleans Surefire + /results/outbox-phase1).
rm -rf drill-results/outbox-phase1
mkdir -p drill-results/outbox-phase1

echo "== Running outbox-phase1 lightweight tests =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-outbox-phase1-regression-in-container.sh
code=$?
set -e
echo "== outbox-phase1 regression exit code: $code =="
exit "$code"
