package io.topupledger.drills.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestPlan;

/** Writes drill-results/summary.json and summary.txt once the whole drill run has finished. */
public class DrillSummaryListener implements TestExecutionListener {

    private record Entry(String milestone, String scenario, String title, String injectionPoint, boolean passed,
                         boolean auditPassed, int auditChecks) {}

    private static final List<Entry> ENTRIES = new ArrayList<>();

    static void record(String milestone, String scenario, String title, String injectionPoint, boolean passed,
                       boolean auditPassed, int auditChecks) {
        synchronized (ENTRIES) {
            ENTRIES.add(new Entry(milestone, scenario, title, injectionPoint, passed, auditPassed, auditChecks));
        }
    }

    @Override
    public void testPlanExecutionFinished(TestPlan testPlan) {
        List<Entry> entries;
        synchronized (ENTRIES) {
            entries = new ArrayList<>(ENTRIES);
        }
        if (entries.isEmpty()) {
            return;
        }
        entries.sort(Comparator.comparing(Entry::milestone).thenComparing(Entry::scenario));
        long failed = entries.stream().filter(e -> !e.passed()).count();
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("finishedAt", Instant.now().toString());
        json.put("drills", entries.size());
        json.put("passed", entries.size() - failed);
        json.put("failed", failed);
        json.put("globalAudit", entries.stream().allMatch(Entry::auditPassed) ? "PASS" : "FAIL");
        json.put("result", failed == 0 ? "PASS" : "FAIL");
        List<Map<String, Object>> list = new ArrayList<>();
        StringBuilder text = new StringBuilder();
        for (Entry e : entries) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("milestone", e.milestone());
            m.put("scenario", e.scenario());
            m.put("title", e.title());
            m.put("injectionPoint", e.injectionPoint());
            m.put("result", e.passed() ? "PASS" : "FAIL");
            m.put("audit", e.auditPassed() ? "PASS" : "FAIL");
            m.put("auditChecks", e.auditChecks());
            list.add(m);
            text.append(String.format("[%s] %-3s %-48s audit=%s (%d checks)%n", e.passed() ? "PASS" : "FAIL",
                    e.milestone(), e.scenario(), e.auditPassed() ? "PASS" : "FAIL", e.auditChecks()));
        }
        json.put("scenarios", list);
        text.append(String.format("%nDRILLS: %d  PASSED: %d  FAILED: %d  GLOBAL AUDIT: %s  RESULT: %s%n",
                entries.size(), entries.size() - failed, failed, json.get("globalAudit"), json.get("result")));
        try {
            Path dir = Path.of(DrillConfig.RESULTS_DIR);
            Files.createDirectories(dir);
            Files.writeString(dir.resolve("summary.json"),
                    new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).writeValueAsString(json));
            Files.writeString(dir.resolve("summary.txt"), text.toString());
        } catch (IOException e) {
            throw new IllegalStateException("Cannot write drill summary", e);
        }
    }
}
