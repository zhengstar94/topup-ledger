package io.topupledger.drills.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Collects what one drill did and saw, and writes it as machine-readable JSON plus a text summary. */
public class DrillReport {

    private static final ObjectMapper MAPPER = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    private final String milestone;
    private final String scenario;
    private final String title;
    private final String injectionPoint;
    private final Db db;
    private final Instant startedAt = Instant.now();
    private final List<String> steps = new ArrayList<>();
    private final List<Map<String, Object>> queries = new ArrayList<>();
    private final List<String> faultHits = new ArrayList<>();
    private GlobalLedgerAudit.Result audit;
    private boolean written;

    public DrillReport(Drill drill, Db db) {
        this.milestone = drill.milestone();
        this.scenario = drill.scenario();
        this.title = drill.title();
        this.injectionPoint = drill.injectionPoint();
        this.db = db;
    }

    public void step(String description) {
        steps.add(description);
    }

    /** Runs a query as evidence and records its result rows. */
    public List<Map<String, Object>> query(String name, String sql, Object... args) {
        List<Map<String, Object>> rows = db.rows(sql, args);
        Map<String, Object> q = new LinkedHashMap<>();
        q.put("name", name);
        q.put("sql", sql.strip().replaceAll("\\s+", " "));
        q.put("args", java.util.Arrays.stream(args).map(String::valueOf).toList());
        q.put("rows", Jsonable.rows(rows));
        queries.add(q);
        return rows;
    }

    /** Records a non-SQL observation (HTTP answers, simulator state, ...) as evidence. */
    public void observe(String name, Object value) {
        Map<String, Object> q = new LinkedHashMap<>();
        q.put("name", name);
        q.put("value", value);
        queries.add(q);
    }

    public void faultHit(String description) {
        faultHits.add(description);
    }

    public void audit(GlobalLedgerAudit.Result result) {
        this.audit = result;
    }

    public synchronized void finish(boolean passed, Throwable failure) {
        if (written) {
            return;
        }
        written = true;
        boolean auditPassed = audit != null && audit.passed();
        boolean ok = passed && auditPassed;
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("milestone", milestone);
        json.put("scenario", scenario);
        json.put("title", title);
        json.put("injectionPoint", injectionPoint);
        json.put("result", ok ? "PASS" : "FAIL");
        json.put("startedAt", startedAt.toString());
        json.put("durationMs", Instant.now().toEpochMilli() - startedAt.toEpochMilli());
        json.put("database", db.database());
        json.put("steps", steps);
        json.put("faultInjections", faultHits);
        json.put("evidence", queries);
        json.put("audit", audit == null ? Map.of("passed", false, "checks", List.of(), "note", "audit did not run")
                : audit.toMap());
        if (failure != null) {
            StringWriter sw = new StringWriter();
            failure.printStackTrace(new PrintWriter(sw));
            json.put("failure", sw.toString());
        }

        StringBuilder text = new StringBuilder();
        text.append("[").append(ok ? "PASS" : "FAIL").append("] ").append(milestone).append(" / ").append(scenario)
                .append("\n  ").append(title).append("\n  injection point: ").append(injectionPoint).append("\n");
        text.append("  steps:\n");
        for (int i = 0; i < steps.size(); i++) {
            text.append("    ").append(i + 1).append(". ").append(steps.get(i)).append("\n");
        }
        if (!faultHits.isEmpty()) {
            text.append("  fault injections fired:\n");
            faultHits.forEach(h -> text.append("    - ").append(h).append("\n"));
        }
        text.append("  evidence:\n");
        for (Map<String, Object> q : queries) {
            text.append("    - ").append(q.get("name")).append(": ")
                    .append(q.containsKey("rows") ? q.get("rows") : q.get("value")).append("\n");
        }
        text.append("  global audit: ");
        if (audit == null) {
            text.append("DID NOT RUN\n");
        } else {
            long passedChecks = audit.checks().stream().filter(GlobalLedgerAudit.Check::passed).count();
            text.append(audit.passed() ? "PASS" : "FAIL").append(" (").append(passedChecks).append("/")
                    .append(audit.checks().size()).append(" checks)\n");
            audit.checks().stream().filter(c -> !c.passed()).forEach(c -> text.append("    violated: ")
                    .append(c.name()).append(" -> ").append(c.violations()).append("\n"));
        }
        if (failure != null) {
            text.append("  failure: ").append(failure).append("\n");
        }

        try {
            Path dir = Path.of(DrillConfig.RESULTS_DIR, milestone);
            Files.createDirectories(dir);
            Files.writeString(dir.resolve(scenario + ".json"), MAPPER.writeValueAsString(json));
            Files.writeString(dir.resolve(scenario + ".txt"), text.toString());
        } catch (IOException e) {
            throw new IllegalStateException("Cannot write drill result", e);
        }
        DrillSummaryListener.record(milestone, scenario, title, injectionPoint, ok, auditPassed,
                audit == null ? 0 : audit.checks().size());
    }
}
