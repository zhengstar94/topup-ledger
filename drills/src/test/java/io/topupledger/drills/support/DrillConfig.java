package io.topupledger.drills.support;

/** Connection settings for the real infrastructure the drills run against (see docker-compose.yml). */
public final class DrillConfig {

    private DrillConfig() {}

    public static final String PG_HOST = env("DRILL_PG_HOST", "localhost");
    public static final String PG_PORT = env("DRILL_PG_PORT", "5432");
    public static final String ADMIN_USER = env("DRILL_PG_ADMIN_USER", "postgres");
    public static final String ADMIN_PASSWORD = env("DRILL_PG_ADMIN_PASSWORD", "demo_admin_pw");
    public static final String MIGRATOR_USER = env("LEDGER_DB_MIGRATOR_USER", "ledger_migrator");
    public static final String MIGRATOR_PASSWORD = env("LEDGER_DB_MIGRATOR_PASSWORD", "demo_migrator_pw");
    public static final String APP_USER = env("LEDGER_DB_APP_USER", "ledger_app");
    public static final String APP_PASSWORD = env("LEDGER_DB_APP_PASSWORD", "demo_app_pw");
    public static final String RECON_USER = env("LEDGER_DB_RECON_USER", "ledger_recon_app");
    public static final String RECON_PASSWORD = env("LEDGER_DB_RECON_PASSWORD", "demo_recon_pw");
    public static final String KAFKA_BOOTSTRAP = env("DRILL_KAFKA_BOOTSTRAP", "localhost:9092");
    public static final String KAFKA_CONTAINER = env("DRILL_KAFKA_CONTAINER", "");
    public static final String DOCKER_SOCKET = env("DRILL_DOCKER_SOCKET", "/var/run/docker.sock");
    public static final String RESULTS_DIR = env("DRILL_RESULTS_DIR", "../drill-results");
    public static final String CALLBACK_SIGNATURE_ENABLED = env("LEDGER_CALLBACK_SIGNATURE_ENABLED", "true");
    public static final String CALLBACK_HMAC_SECRET = env(
            "LEDGER_CALLBACK_HMAC_SECRET", "local-demo-callback-hmac-secret-do-not-use-in-prod");
    public static final String CALLBACK_SIGNATURE_MAX_SKEW = env("LEDGER_CALLBACK_SIGNATURE_MAX_SKEW", "300s");
    public static final String OPS_AUTH_ENABLED = env("LEDGER_OPS_AUTH_ENABLED", "true");
    public static final java.util.Map<String, String> OPS_TOKENS = java.util.Map.of(
            "operator-a", env("LEDGER_OPS_TOKEN_OPERATOR_A", "local-demo-ops-token-operator-a-0001"),
            "operator-b", env("LEDGER_OPS_TOKEN_OPERATOR_B", "local-demo-ops-token-operator-b-0002"),
            "operator-c", env("LEDGER_OPS_TOKEN_OPERATOR_C", "local-demo-ops-token-operator-c-0006"),
            "maker-alice", env("LEDGER_OPS_TOKEN_MAKER_ALICE", "local-demo-ops-token-maker-alice-0003"),
            "checker-bob", env("LEDGER_OPS_TOKEN_CHECKER_BOB", "local-demo-ops-token-checker-bob-0004"),
            "checker-carol", env("LEDGER_OPS_TOKEN_CHECKER_CAROL", "local-demo-ops-token-checker-carol-0005"));

    public static String opsBearer(String operatorId) {
        String token = OPS_TOKENS.get(operatorId);
        if (token == null) {
            throw new IllegalArgumentException("No demo ops token configured for operatorId: " + operatorId);
        }
        return "Bearer " + token;
    }

    public static String jdbcUrl(String database) {
        return "jdbc:postgresql://" + PG_HOST + ":" + PG_PORT + "/" + database;
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
