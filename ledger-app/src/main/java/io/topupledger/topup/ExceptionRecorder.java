package io.topupledger.topup;

import io.topupledger.common.Json;
import io.topupledger.common.Times;
import java.time.Clock;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Exception (anomaly) records. The same anomaly arriving again is recorded only once. */
@Component
public class ExceptionRecorder {

    public static final String CHANNEL_CONFLICT = "CHANNEL_CONFLICT";
    public static final String REVERSAL_INSUFFICIENT_FUNDS = "REVERSAL_INSUFFICIENT_FUNDS";

    private final JdbcTemplate jdbc;
    private final Clock clock;
    private final Json json;

    public ExceptionRecorder(JdbcTemplate jdbc, Clock clock, Json json) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.json = json;
    }

    /** @return true if a new record was created, false if this exact anomaly was already recorded. */
    public boolean record(String type, String businessId, String channel, String fingerprint,
                          Map<String, Object> detail) {
        return jdbc.update(
                """
                INSERT INTO exception_record (type, business_id, channel, fingerprint, detail, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (type, business_id, fingerprint) DO NOTHING
                """,
                type, businessId, channel, fingerprint, json.write(detail), Times.odt(clock.instant())) == 1;
    }
}
