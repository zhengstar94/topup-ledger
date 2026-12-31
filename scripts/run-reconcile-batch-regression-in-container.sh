#!/bin/sh
# Runs inside the "drills" compose service. Not meant to be called directly;
# use scripts/reconcile-batch-regression.sh.
set -u
RESULTS_ROOT="${DRILL_RESULTS_DIR:-/results}"
OUT="${RESULTS_ROOT}/special-regression"
REPORT_NAME="io.topupledger.drills.special.ReconcileBatchRegressionTests.txt"
EXPECTED_EXECUTED=4
EXPECTED_PASSED=4
EXPECTED_SKIPPED=0
EXPECTED_FAILURES=0
EXPECTED_ERRORS=0

# Drop previous special-regression output and Surefire reports so a stale file cannot be reused.
rm -rf "$OUT"
mkdir -p "$OUT"
rm -rf /build && mkdir -p /build
cd /workspace
tar -cf - --exclude=./.git --exclude=./drill-results --exclude='./*/target' . | tar -xf - -C /build

cd /build
rm -rf drills/target/surefire-reports
mvn -B -ntp -pl drills -am -DskipDrills=false \
  -Ddrill.groups=reconcile-batch-regression \
  -Dtest=io.topupledger.drills.special.ReconcileBatchRegressionTests \
  -Dsurefire.failIfNoSpecifiedTests=false \
  test > "$OUT/maven.log" 2>&1
MVN_EXIT=$?

REPORT="drills/target/surefire-reports/${REPORT_NAME}"
mkdir -p "$OUT/surefire"
if [ -f "$REPORT" ]; then
  cp "$REPORT" "$OUT/surefire/"
fi
chown -R "$(stat -c '%u:%g' /workspace)" "$RESULTS_ROOT" 2>/dev/null || true

echo
echo "=== reconcile-batch regression Surefire summary ==="
# Parse only the newly generated ReconcileBatchRegressionTests report.
COPIED="$OUT/surefire/${REPORT_NAME}"
if [ -f "$COPIED" ]; then
  grep -H "Tests run:" "$COPIED" | tee "$OUT/counts.txt" || true
else
  echo "No newly generated Surefire report for ReconcileBatchRegressionTests" | tee "$OUT/counts.txt"
fi

TOTAL_RUN=0
TOTAL_FAIL=0
TOTAL_ERR=0
TOTAL_SKIP=0
SUMMARY_LINES=0
while IFS= read -r line; do
  # Example: Tests run: 4, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: ... -- in io.topupledger.drills.special.ReconcileBatchRegressionTests
  case "$line" in
    *"Tests run:"*) ;;
    *) continue ;;
  esac
  case "$line" in
    *"in io.topupledger.drills.special.ReconcileBatchRegressionTests"*) ;;
    *) continue ;;
  esac
  run=$(printf '%s' "$line" | sed -n 's/.*Tests run: \([0-9][0-9]*\).*/\1/p')
  fail=$(printf '%s' "$line" | sed -n 's/.*Failures: \([0-9][0-9]*\).*/\1/p')
  err=$(printf '%s' "$line" | sed -n 's/.*Errors: \([0-9][0-9]*\).*/\1/p')
  skip=$(printf '%s' "$line" | sed -n 's/.*Skipped: \([0-9][0-9]*\).*/\1/p')
  [ -n "$run" ] || continue
  SUMMARY_LINES=$((SUMMARY_LINES + 1))
  TOTAL_RUN=$run
  TOTAL_FAIL=${fail:-0}
  TOTAL_ERR=${err:-0}
  TOTAL_SKIP=${skip:-0}
done < "$OUT/counts.txt"

PASSED=$((TOTAL_RUN - TOTAL_FAIL - TOTAL_ERR - TOTAL_SKIP))
{
  echo "SPECIAL_REGRESSION_EXECUTED=${TOTAL_RUN}"
  echo "SPECIAL_REGRESSION_PASSED=${PASSED}"
  echo "SPECIAL_REGRESSION_FAILURES=${TOTAL_FAIL}"
  echo "SPECIAL_REGRESSION_ERRORS=${TOTAL_ERR}"
  echo "SPECIAL_REGRESSION_SKIPPED=${TOTAL_SKIP}"
} | tee "$OUT/summary.txt"

record_result() {
  echo "$1" | tee -a "$OUT/summary.txt"
}

if [ "$MVN_EXIT" -ne 0 ]; then
  record_result "SPECIAL_REGRESSION_RESULT=FAIL (maven exit ${MVN_EXIT})"
  tail -n 80 "$OUT/maven.log"
  exit 1
fi
if [ ! -f "$COPIED" ] || [ "$SUMMARY_LINES" -ne 1 ]; then
  record_result "SPECIAL_REGRESSION_RESULT=FAIL (missing or ambiguous ReconcileBatchRegressionTests Surefire report)"
  tail -n 80 "$OUT/maven.log"
  exit 1
fi
if [ "$TOTAL_RUN" -ne "$EXPECTED_EXECUTED" ] \
  || [ "$PASSED" -ne "$EXPECTED_PASSED" ] \
  || [ "$TOTAL_SKIP" -ne "$EXPECTED_SKIPPED" ] \
  || [ "$TOTAL_FAIL" -ne "$EXPECTED_FAILURES" ] \
  || [ "$TOTAL_ERR" -ne "$EXPECTED_ERRORS" ]; then
  record_result "SPECIAL_REGRESSION_RESULT=FAIL (expected executed=${EXPECTED_EXECUTED} passed=${EXPECTED_PASSED} skipped=${EXPECTED_SKIPPED} failures=${EXPECTED_FAILURES} errors=${EXPECTED_ERRORS})"
  exit 1
fi
record_result "SPECIAL_REGRESSION_RESULT=PASS"
exit 0
