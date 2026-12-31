package io.topupledger.metrics;

import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Read-only JSON snapshot of the delivery backlog and the open reconciliation cases. */
@RestController
@RequestMapping("/api/ops/metrics")
public class MetricsController {

    private final MetricsService metrics;

    public MetricsController(MetricsService metrics) {
        this.metrics = metrics;
    }

    @GetMapping
    public Map<String, Object> snapshot() {
        return metrics.snapshot();
    }
}
