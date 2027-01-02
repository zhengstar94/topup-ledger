package io.channelsim;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "sim")
public record SimProperties(Control control, AutoComplete autoComplete, Duration holdTimeout, Duration dropHold,
                            Duration delay, CallbackSignature callbackSignature) {

    public SimProperties {
        if (callbackSignature == null) {
            throw new IllegalArgumentException("sim.callback-signature must be configured");
        }
    }

    public record Control(boolean enabled) {}

    public record AutoComplete(boolean enabled, Duration delay) {}

    public record CallbackSignature(boolean enabled, String secret) {

        public static final int MIN_SECRET_BYTES = 16;

        public CallbackSignature {
            if (enabled && (secret == null || secret.isBlank()
                    || secret.getBytes(StandardCharsets.UTF_8).length < MIN_SECRET_BYTES)) {
                throw new IllegalArgumentException(
                        "sim.callback-signature.secret must be non-blank and at least "
                                + MIN_SECRET_BYTES
                                + " UTF-8 bytes when callback signing is enabled");
            }
        }
    }
}
