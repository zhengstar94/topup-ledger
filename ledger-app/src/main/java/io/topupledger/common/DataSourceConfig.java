package io.topupledger.common;

import com.zaxxer.hikari.HikariDataSource;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Two runtime database accounts, two connection pools, two transaction managers.
 * <ul>
 *   <li>primary: the transaction role (ledger_app) - top-ups, reversals, transfers, outbox, consumer.</li>
 *   <li>recon: the reconciliation role (ledger_recon_app) - imports, rejudges and case handling. It can
 *       read the ledger but has no privilege to write an entry, a balance or an order.</li>
 * </ul>
 * Code that is not explicitly qualified gets the primary beans, so only the reconciliation module
 * ever touches the recon pool.
 */
@Configuration
public class DataSourceConfig {

    public static final String RECON_JDBC = "reconJdbcTemplate";
    public static final String RECON_TX = "reconTransactionManager";

    @Bean
    @Primary
    @ConfigurationProperties("spring.datasource")
    public DataSourceProperties ledgerDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean
    @Primary
    @ConfigurationProperties("spring.datasource.hikari")
    public HikariDataSource dataSource(DataSourceProperties ledgerDataSourceProperties) {
        HikariDataSource ds = ledgerDataSourceProperties.initializeDataSourceBuilder().type(HikariDataSource.class)
                .build();
        ds.setPoolName("ledger-app-pool");
        return ds;
    }

    @Bean
    @Primary
    public JdbcTemplate jdbcTemplate(DataSource dataSource) {
        return new JdbcTemplate(dataSource);
    }

    @Bean
    @Primary
    public PlatformTransactionManager transactionManager(DataSource dataSource) {
        return new DataSourceTransactionManager(dataSource);
    }

    @Bean
    @ConfigurationProperties("ledger.recon-datasource")
    public DataSourceProperties reconDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean
    @ConfigurationProperties("ledger.recon-datasource.hikari")
    public HikariDataSource reconDataSource(
            @Qualifier("reconDataSourceProperties") DataSourceProperties reconDataSourceProperties) {
        HikariDataSource ds = reconDataSourceProperties.initializeDataSourceBuilder().type(HikariDataSource.class)
                .build();
        ds.setPoolName("ledger-recon-pool");
        // Collapse JDBC batchUpdate inserts into multi-row INSERTs where the driver can.
        ds.addDataSourceProperty("reWriteBatchedInserts", "true");
        return ds;
    }

    @Bean(RECON_JDBC)
    public JdbcTemplate reconJdbcTemplate(@Qualifier("reconDataSource") DataSource reconDataSource) {
        return new JdbcTemplate(reconDataSource);
    }

    @Bean(RECON_TX)
    public PlatformTransactionManager reconTransactionManager(
            @Qualifier("reconDataSource") DataSource reconDataSource) {
        return new DataSourceTransactionManager(reconDataSource);
    }
}
