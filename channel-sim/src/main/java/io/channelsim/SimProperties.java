package io.channelsim;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "sim")
public record SimProperties(Control control, AutoComplete autoComplete, Duration holdTimeout, Duration dropHold,
                            Duration delay) {

    public record Control(boolean enabled) {}

    public record AutoComplete(boolean enabled, Duration delay) {}
}
