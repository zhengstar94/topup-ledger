#!/bin/sh
# Runs inside the "drills" compose service. Not meant to be called directly; use scripts/drill.sh.
set -u
GROUPS_EXPR="$1"

rm -rf /build && mkdir -p /build
cd /workspace
tar -cf - --exclude=./.git --exclude=./drill-results --exclude='./*/target' . | tar -xf - -C /build
find /results -mindepth 1 -delete 2>/dev/null

cd /build
mvn -B -ntp -DskipDrills=false "-Ddrill.groups=${GROUPS_EXPR}" verify > /results/maven.log 2>&1
MVN_EXIT=$?

mkdir -p /results/test-logs
cp drills/target/surefire-reports/*.txt drills/target/surefire-reports/*-output.txt /results/test-logs/ 2>/dev/null
chown -R "$(stat -c '%u:%g' /workspace)" /results 2>/dev/null

echo
if [ -f /results/summary.txt ]; then
  cat /results/summary.txt
else
  echo "No drill summary was produced. Last lines of the build log:"
  tail -n 60 /results/maven.log
fi

if [ "$MVN_EXIT" -ne 0 ]; then
  echo
  echo "DRILL RUN FAILED (maven exit code ${MVN_EXIT}); see drill-results/maven.log"
  grep -E "ERROR|FAIL" /results/maven.log | head -n 40
  exit 1
fi
if ! grep -q "RESULT: PASS" /results/summary.txt 2>/dev/null; then
  echo "DRILL RUN FAILED: summary does not report PASS"
  exit 1
fi
echo "ALL DRILLS AND GLOBAL AUDITS PASSED"
exit 0
