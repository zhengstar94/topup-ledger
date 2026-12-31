#!/usr/bin/env bash
# Runs the fault drills and the global ledger audit against real infrastructure in Docker.
#   scripts/drill.sh        -> every milestone implemented so far
#   scripts/drill.sh m1     -> one milestone
# Exit code 0 only if every assertion and every global audit passed.
set -euo pipefail
cd "$(dirname "$0")/.."

IMPLEMENTED="m1 m2 m3 m4 m5 m6 m7"

target="${1:-all}"
if [ "$target" = "all" ]; then
  selected="$IMPLEMENTED"
else
  case " $IMPLEMENTED " in
    *" $target "*) selected="$target" ;;
    *) echo "Milestone '$target' is not implemented. Implemented: $IMPLEMENTED" >&2; exit 2 ;;
  esac
fi
groups="$(echo "$selected" | sed 's/ / | /g')"

mkdir -p drill-results
infra="postgres"
# M3 delivers through Kafka; M4 traces one business ID through the Kafka message as well.
# M6 stops and restarts the real Kafka broker in the middle of a drill.
case " $selected " in *" m3 "*|*" m4 "*|*" m6 "*|*" m7 "*) infra="postgres kafka" ;; esac
echo "== Starting real infrastructure: $infra =="
docker compose up -d --wait $infra
# The drills address the broker container by ID when they stop and start it.
DRILL_KAFKA_CONTAINER=""
case " $infra " in *" kafka "*) DRILL_KAFKA_CONTAINER="$(docker compose ps -q kafka)" ;; esac
export DRILL_KAFKA_CONTAINER
echo "== Running drills: $groups (first run downloads Maven dependencies) =="
set +e
docker compose --profile drills run --rm drills "$groups"
code=$?
set -e
echo "== drill exit code: $code (results in ./drill-results) =="
exit "$code"
