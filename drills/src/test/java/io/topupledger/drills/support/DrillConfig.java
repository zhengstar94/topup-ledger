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

    public static String jdbcUrl(String database) {
        return "jdbc:postgresql://" + PG_HOST + ":" + PG_PORT + "/" + database;
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
