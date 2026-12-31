#!/usr/bin/env bash
# Lightweight Outbox Phase 2B segmented SENT write-back correctness suite.
set -euo pipefail
cd "$(dirname "$0")/.."

# Clean old host-side output before this run (in-container script also cleans Surefire + /results/outbox-phase2b).
rm -rf drill-results/outbox-phase2b
mkdir -p drill-results/outbox-phase2b

echo "== Running outbox-phase2b lightweight tests =="
set +e
docker compose --profile drills run --rm --entrypoint sh drills \
  /workspace/scripts/run-outbox-phase2b-regression-in-container.sh
code=$?
set -e
echo "== outbox-phase2b regression exit code: $code =="
exit "$code"
