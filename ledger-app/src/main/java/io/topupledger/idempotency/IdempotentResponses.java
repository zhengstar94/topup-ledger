package io.topupledger.idempotency;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

public final class IdempotentResponses {

    public static final String REPLAY_HEADER = "Idempotent-Replay";

    private IdempotentResponses() {}

    public static ResponseEntity<String> toEntity(IdempotencyService.StoredResponse response) {
        return ResponseEntity.status(response.status())
                .contentType(MediaType.APPLICATION_JSON)
                .header(REPLAY_HEADER, String.valueOf(response.replayed()))
                .body(response.body());
    }
}
