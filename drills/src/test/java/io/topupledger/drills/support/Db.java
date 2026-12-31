package io.topupledger.drills.support;

import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * Direct database access for drills: the table owner (migration account), the transaction runtime
 * account and the reconciliation runtime account.
 */
public class Db {

    private final String database;
    private final JdbcTemplate owner;
    private final JdbcTemplate app;
    private final JdbcTemplate recon;

    public Db(String database) {
        this.database = database;
        this.owner = new JdbcTemplate(new DriverManagerDataSource(DrillConfig.jdbcUrl(database),
                DrillConfig.MIGRATOR_USER, DrillConfig.MIGRATOR_PASSWORD));
        this.app = new JdbcTemplate(new DriverManagerDataSource(DrillConfig.jdbcUrl(database),
                DrillConfig.APP_USER, DrillConfig.APP_PASSWORD));
        this.recon = new JdbcTemplate(new DriverManagerDataSource(DrillConfig.jdbcUrl(database),
                DrillConfig.RECON_USER, DrillConfig.RECON_PASSWORD));
    }

    public String database() {
        return database;
    }

    /** Connection as the migration account (owner of the tables). Drills use it read-only unless stated. */
    public JdbcTemplate owner() {
        return owner;
    }

    /** Connection as the runtime application account. */
    public JdbcTemplate app() {
        return app;
    }

    /** Connection as the reconciliation runtime account (imports, rejudges, case handling). */
    public JdbcTemplate recon() {
        return recon;
    }

    public List<Map<String, Object>> rows(String sql, Object... args) {
        return owner.queryForList(sql, args);
    }

    public long count(String sql, Object... args) {
        Long n = owner.queryForObject(sql, Long.class, args);
        return n == null ? 0 : n;
    }

    public Map<String, Object> row(String sql, Object... args) {
        return owner.queryForMap(sql, args);
    }

    /** Creates a fresh database owned by the migration account. */
    public static Db create(String database) {
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(DrillConfig.jdbcUrl("postgres"),
                DrillConfig.ADMIN_USER, DrillConfig.ADMIN_PASSWORD));
        admin.execute("CREATE DATABASE " + database + " OWNER " + DrillConfig.MIGRATOR_USER);
        admin.execute("REVOKE ALL ON DATABASE " + database + " FROM PUBLIC");
        admin.execute("GRANT CONNECT ON DATABASE " + database + " TO " + DrillConfig.APP_USER);
        admin.execute("GRANT CONNECT ON DATABASE " + database + " TO " + DrillConfig.RECON_USER);
        return new Db(database);
    }
}
