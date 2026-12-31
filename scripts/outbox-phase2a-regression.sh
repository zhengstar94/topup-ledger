#!/usr/bin/env bash
# Lightweight Outbox Phase 2A set-claim correctness suite.
set -euo pipefail
cd "$(dirname "$0")/.."

# Clean old host-side output before this run (in-container script also cleans Surefire + /results/outbox-phase2a).
rm -rf drill-results/outbox-phase2a
mkdir -p drill-results/outbox-phase2a

echo "== Running outbox-phase2a lightweight tests =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-outbox-phase2a-regression-in-container.sh
code=$?
set -e
echo "== outbox-phase2a regression exit code: $code =="
exit "$code"
