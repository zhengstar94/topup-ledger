package io.channelsim;

import java.time.Clock;
import java.util.TimeZone;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.annotation.Bean;

/**
 * Simulated payment channel (fictional, synthetic data only). It lives in the same repository as
 * the ledger but runs behind its own HTTP boundary, keeps its own in-memory state and never reads
 * the ledger database. Its package is deliberately outside the ledger's component scan.
 */
@SpringBootApplication(excludeName = {
    // only relevant when the drills put the ledger's libraries on the same classpath
    "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
    "org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration",
    "org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration",
    "org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration",
    "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration"
})
@ConfigurationPropertiesScan
public class ChannelSimApplication {

    public static final String CONFIG_NAME = "channel-sim";

    public static void main(String[] args) {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        String[] withConfigName = new String[args.length + 1];
        withConfigName[0] = "--spring.config.name=" + CONFIG_NAME;
        System.arraycopy(args, 0, withConfigName, 1, args.length);
        builder().run(withConfigName);
    }

    /** The simulator reads channel-sim.yml, never the ledger's application.yml. */
    public static SpringApplicationBuilder builder() {
        return new SpringApplicationBuilder(ChannelSimApplication.class);
    }

    @Bean
    @ConditionalOnMissingBean(Clock.class)
    public Clock simSystemUtcClock() {
        return Clock.systemUTC();
    }
}
