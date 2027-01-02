package io.topupledger.drills.support;

import io.topupledger.LedgerApplication;
import io.channelsim.ChannelSimApplication;
import io.topupledger.common.FaultInjector;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * One isolated drill environment: a fresh database in the real PostgreSQL, the ledger application
 * and the simulated channel as two separate Spring Boot applications on two HTTP ports, and one
 * injected clock. The two applications only talk to each other over HTTP.
 */
public class DrillEnv implements AutoCloseable {

    public static final Instant START = Instant.parse("2030-03-10T10:00:00Z");
    private static final AtomicInteger CHANNEL_SEQ = new AtomicInteger();

    public final MutableClock clock = new MutableClock(START);
    public final Db db;
    public final String runId;
    private final int appPort;
    private final int simPort;
    private final Map<String, Object> extraAppProperties;
    private ConfigurableApplicationContext sim;
    private ConfigurableApplicationContext app;
    public final LedgerApi api;
    public final SimApi simApi;

    private DrillEnv(Map<String, Object> extraAppProperties) {
        this.runId = UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        this.db = Db.create("drill_" + runId);
        this.appPort = freePort();
        this.simPort = freePort();
        this.extraAppProperties = new LinkedHashMap<>(extraAppProperties);
        this.api = new LedgerApi(new Http("http://127.0.0.1:" + appPort));
        this.simApi = new SimApi(new Http("http://127.0.0.1:" + simPort));
    }

    public static DrillEnv start() {
        return start(Map.of());
    }

    public static DrillEnv start(Map<String, Object> extraAppProperties) {
        DrillEnv env = new DrillEnv(extraAppProperties);
        try {
            env.startSim();
            env.startApp();
        } catch (RuntimeException e) {
            env.close();
            throw e;
        }
        return env;
    }

    private void startSim() {
        Map<String, Object> props = new LinkedHashMap<>();
        // "lost" requests/responses are held longer than the ledger's HTTP read timeout below
        sim = ChannelSimApplication.builder()
                .profiles("drill")
                .properties(props)
                .initializers(ctx -> ctx.getBeanFactory().registerSingleton("drillClock", (Clock) clock))
                .run("--spring.config.name=" + ChannelSimApplication.CONFIG_NAME, "--server.port=" + simPort,
                        "--sim.drop-hold=900ms",
                        "--sim.callback-signature.enabled=" + DrillConfig.CALLBACK_SIGNATURE_ENABLED,
                        "--sim.callback-signature.secret=" + DrillConfig.CALLBACK_HMAC_SECRET);
    }

    private void startApp() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("server.port", appPort);
        props.put("spring.datasource.url", DrillConfig.jdbcUrl(db.database()));
        props.put("spring.datasource.username", DrillConfig.APP_USER);
        props.put("spring.datasource.password", DrillConfig.APP_PASSWORD);
        props.put("ledger.recon-datasource.username", DrillConfig.RECON_USER);
        props.put("ledger.recon-datasource.password", DrillConfig.RECON_PASSWORD);
        props.put("spring.flyway.user", DrillConfig.MIGRATOR_USER);
        props.put("spring.flyway.password", DrillConfig.MIGRATOR_PASSWORD);
        props.put("ledger.channel.base-url", "http://127.0.0.1:" + simPort);
        props.put("ledger.channel.read-timeout", "400ms");
        props.put("ledger.callback-url", "http://127.0.0.1:" + appPort + "/api/channel-callbacks/topups");
        props.put("ledger.callback-signature.enabled", DrillConfig.CALLBACK_SIGNATURE_ENABLED);
        props.put("ledger.callback-signature.secret", DrillConfig.CALLBACK_HMAC_SECRET);
        props.put("ledger.callback-signature.max-skew", DrillConfig.CALLBACK_SIGNATURE_MAX_SKEW);
        props.put("ledger.ops-auth.enabled", DrillConfig.OPS_AUTH_ENABLED);
        DrillConfig.OPS_TOKENS.forEach((op, tok) -> props.put("ledger.ops-auth.tokens[" + op + "]", tok));
        // Kafka is off unless the drill class asks for it; M3 drills get their own topic and group.
        props.put("ledger.kafka.enabled", false);
        props.put("spring.kafka.bootstrap-servers", DrillConfig.KAFKA_BOOTSTRAP);
        props.put("ledger.kafka.topic", topic());
        props.put("ledger.kafka.consumer-group", "wallet-activity-" + runId);
        props.putAll(extraAppProperties);
        app = new SpringApplicationBuilder(LedgerApplication.class)
                .profiles("drill")
                .initializers(ctx -> ctx.getBeanFactory().registerSingleton("drillClock", (Clock) clock))
                .run(props.entrySet().stream().map(e -> "--" + e.getKey() + "=" + e.getValue())
                        .toArray(String[]::new));
    }

    /** Stops the ledger application and starts a new instance against the same database. */
    public void restartApp() {
        app.close();
        startApp();
    }

    public void stopApp() {
        app.close();
    }

    public void startAppAgain() {
        startApp();
    }

    /** Changes a property for the next application start (restartApp). */
    public void setAppProperty(String key, Object value) {
        extraAppProperties.put(key, value);
    }

    public String topic() {
        return "wallet-events-" + runId;
    }

    public <T> T bean(Class<T> type) {
        return app.getBean(type);
    }

    public <T> T bean(String name, Class<T> type) {
        return app.getBean(name, type);
    }

    public FaultInjector faults() {
        return app.getBean(FaultInjector.class);
    }

    public int appPort() {
        return appPort;
    }

    /** A fresh fictional channel code, so scenarios never share channel-side state. */
    public String newChannel() {
        return "SIMPAY-" + runId.substring(0, 4).toUpperCase(Locale.ROOT) + "-" + CHANNEL_SEQ.incrementAndGet();
    }

    @Override
    public void close() {
        if (app != null) {
            app.close();
        }
        if (sim != null) {
            sim.close();
        }
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
