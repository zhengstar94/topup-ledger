#!/bin/sh
# Runs inside the drills compose service. Not meant to be called directly;
# use scripts/manual-resolution-regression.sh.
set -u
RESULTS_ROOT="${DRILL_RESULTS_DIR:-/results}"
OUT="${RESULTS_ROOT}/manual-resolution-regression"
XML_NAME="TEST-io.topupledger.drills.special.ManualResolutionRegressionTests.xml"
EXPECTED_EXECUTED=12
EXPECTED_PASSED=12
EXPECTED_SKIPPED=0
EXPECTED_FAILURES=0
EXPECTED_ERRORS=0

# 1) Clean old Surefire reports and old output directory before this run.
rm -rf "$OUT"
mkdir -p "$OUT"
rm -rf /build && mkdir -p /build
cd /workspace
tar -cf - --exclude=./.git --exclude=./drill-results --exclude='./*/target' . | tar -xf - -C /build

cd /build
rm -rf drills/target/surefire-reports
mvn -B -ntp -pl drills -am -DskipDrills=false \
  -Ddrill.groups=manual-resolution-regression \
  -Dtest=io.topupledger.drills.special.ManualResolutionRegressionTests \
  -Dsurefire.failIfNoSpecifiedTests=false \
  test > "$OUT/maven.log" 2>&1
MVN_EXIT=$?

SUREFIRE_DIR="drills/target/surefire-reports"
mkdir -p "$OUT/surefire"
if [ -d "$SUREFIRE_DIR" ]; then
  cp -R "$SUREFIRE_DIR"/. "$OUT/surefire/" 2>/dev/null || true
fi
chown -R "$(stat -c '%u:%g' /workspace)" "$RESULTS_ROOT" 2>/dev/null || true

echo
echo "=== manual-resolution-regression Surefire XML strict parse ==="

# 2) Require the newly generated XML to exist uniquely and correspond only to this test class.
XML_MATCHES=$(find "$SUREFIRE_DIR" -maxdepth 1 -type f -name "$XML_NAME" 2>/dev/null | wc -l | tr -d ' ')
XML_PATH="$SUREFIRE_DIR/$XML_NAME"
COPIED="$OUT/surefire/$XML_NAME"

record_counts() {
  {
    echo "EXECUTED=$1"
    echo "PASSED=$2"
    echo "FAILURES=$3"
    echo "ERRORS=$4"
    echo "SKIPPED=$5"
  } | tee "$OUT/summary.txt"
}

record_result() {
  echo "$1" | tee -a "$OUT/summary.txt"
}

if [ "$MVN_EXIT" -ne 0 ]; then
  record_counts 0 0 0 0 0
  record_result "RESULT=FAIL (maven exit ${MVN_EXIT})"
  tail -n 120 "$OUT/maven.log"
  exit 1
fi

if [ ! -f "$XML_PATH" ] || [ "$XML_MATCHES" -ne 1 ]; then
  record_counts 0 0 0 0 0
  record_result "RESULT=FAIL (Surefire XML missing or not unique: matches=${XML_MATCHES} path=${XML_PATH})"
  find "$SUREFIRE_DIR" -maxdepth 1 -type f -name 'TEST-*.xml' 2>/dev/null | tee "$OUT/xml-listing.txt" || true
  tail -n 120 "$OUT/maven.log"
  exit 1
fi

# Reject any other TEST-*.xml that is not this class report.
OTHER_XML=$(find "$SUREFIRE_DIR" -maxdepth 1 -type f -name 'TEST-*.xml' ! -name "$XML_NAME" 2>/dev/null | wc -l | tr -d ' ')
if [ "$OTHER_XML" -ne 0 ]; then
  record_counts 0 0 0 0 0
  record_result "RESULT=FAIL (unexpected extra Surefire XML reports: ${OTHER_XML})"
  find "$SUREFIRE_DIR" -maxdepth 1 -type f -name 'TEST-*.xml' | tee "$OUT/xml-listing.txt"
  exit 1
fi

# 3) Strict XML parse via JDK DocumentBuilderFactory (no sed regex on attributes).
PARSE_JAVA="$OUT/ParseSurefireXml.java"
PARSE_OUT="$OUT/xml-parse.txt"
cat > "$PARSE_JAVA" <<'JAVA'
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

public class ParseSurefireXml {
    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: ParseSurefireXml <xml> <out>");
            System.exit(2);
        }
        Path xmlPath = Path.of(args[0]);
        Path outPath = Path.of(args[1]);
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(false);
        factory.setValidating(false);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        Document doc = factory.newDocumentBuilder().parse(xmlPath.toFile());
        Element suite = doc.getDocumentElement();
        if (suite == null || !"testsuite".equals(suite.getTagName())) {
            Files.writeString(outPath, "PARSE_OK=false\nREASON=root-not-testsuite\n", StandardCharsets.UTF_8);
            System.exit(1);
        }
        String suiteName = suite.getAttribute("name");
        int attrTests = Integer.parseInt(suite.getAttribute("tests"));
        int attrFailures = Integer.parseInt(suite.getAttribute("failures"));
        int attrErrors = Integer.parseInt(suite.getAttribute("errors"));
        int attrSkipped = Integer.parseInt(suite.getAttribute("skipped"));

        NodeList cases = suite.getElementsByTagName("testcase");
        int caseCount = cases.getLength();
        int childFailures = 0;
        int childErrors = 0;
        int childSkipped = 0;
        for (int i = 0; i < caseCount; i++) {
            Element tc = (Element) cases.item(i);
            if (tc.getElementsByTagName("failure").getLength() > 0) {
                childFailures++;
            }
            if (tc.getElementsByTagName("error").getLength() > 0) {
                childErrors++;
            }
            if (tc.getElementsByTagName("skipped").getLength() > 0) {
                childSkipped++;
            }
        }
        boolean attrsMatchChildren =
                attrTests == caseCount
                        && attrFailures == childFailures
                        && attrErrors == childErrors
                        && attrSkipped == childSkipped;
        int passed = caseCount - childFailures - childErrors - childSkipped;
        StringBuilder sb = new StringBuilder();
        sb.append("PARSE_OK=true\n");
        sb.append("xml=").append(xmlPath).append('\n');
        sb.append("suiteName=").append(suiteName).append('\n');
        sb.append("attr_tests=").append(attrTests).append('\n');
        sb.append("attr_failures=").append(attrFailures).append('\n');
        sb.append("attr_errors=").append(attrErrors).append('\n');
        sb.append("attr_skipped=").append(attrSkipped).append('\n');
        sb.append("child_testcase=").append(caseCount).append('\n');
        sb.append("child_failures=").append(childFailures).append('\n');
        sb.append("child_errors=").append(childErrors).append('\n');
        sb.append("child_skipped=").append(childSkipped).append('\n');
        sb.append("attrs_match_children=").append(attrsMatchChildren).append('\n');
        sb.append("EXECUTED=").append(caseCount).append('\n');
        sb.append("PASSED=").append(passed).append('\n');
        sb.append("FAILURES=").append(childFailures).append('\n');
        sb.append("ERRORS=").append(childErrors).append('\n');
        sb.append("SKIPPED=").append(childSkipped).append('\n');
        Files.writeString(outPath, sb.toString(), StandardCharsets.UTF_8);
        System.out.print(sb);
        if (!attrsMatchChildren) {
            System.exit(1);
        }
        if (!"io.topupledger.drills.special.ManualResolutionRegressionTests".equals(suiteName)) {
            System.exit(1);
        }
    }
}
JAVA

javac "$PARSE_JAVA" -d "$OUT"
if [ $? -ne 0 ]; then
  record_counts 0 0 0 0 0
  record_result "RESULT=FAIL (could not compile Surefire XML parser)"
  exit 1
fi

java -cp "$OUT" ParseSurefireXml "$XML_PATH" "$PARSE_OUT"
PARSE_EXIT=$?
if [ "$PARSE_EXIT" -ne 0 ] || [ ! -f "$PARSE_OUT" ]; then
  record_counts 0 0 0 0 0
  record_result "RESULT=FAIL (strict XML parse failed; see xml-parse.txt)"
  [ -f "$PARSE_OUT" ] && cat "$PARSE_OUT"
  exit 1
fi

# shellcheck disable=SC1090
. "$PARSE_OUT"

if [ "${PARSE_OK:-false}" != "true" ] \
  || [ "${attrs_match_children:-false}" != "true" ] \
  || [ "${suiteName:-}" != "io.topupledger.drills.special.ManualResolutionRegressionTests" ]; then
  record_counts "${EXECUTED:-0}" "${PASSED:-0}" "${FAILURES:-0}" "${ERRORS:-0}" "${SKIPPED:-0}"
  record_result "RESULT=FAIL (XML suite/attrs/children mismatch)"
  cat "$PARSE_OUT"
  exit 1
fi

record_counts "$EXECUTED" "$PASSED" "$FAILURES" "$ERRORS" "$SKIPPED"
cp "$XML_PATH" "$COPIED"

if [ "$EXECUTED" -ne "$EXPECTED_EXECUTED" ] \
  || [ "$PASSED" -ne "$EXPECTED_PASSED" ] \
  || [ "$SKIPPED" -ne "$EXPECTED_SKIPPED" ] \
  || [ "$FAILURES" -ne "$EXPECTED_FAILURES" ] \
  || [ "$ERRORS" -ne "$EXPECTED_ERRORS" ]; then
  record_result "RESULT=FAIL (expected EXECUTED=${EXPECTED_EXECUTED} PASSED=${EXPECTED_PASSED} SKIPPED=${EXPECTED_SKIPPED} FAILURES=${EXPECTED_FAILURES} ERRORS=${EXPECTED_ERRORS})"
  exit 1
fi
record_result "RESULT=PASS"
exit 0
