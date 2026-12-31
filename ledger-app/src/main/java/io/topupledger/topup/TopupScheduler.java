package io.topupledger.topup;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Timer for the inquiry job. Disabled in the drill profile, where drills trigger the job explicitly. */
@Component
@ConditionalOnProperty(name = "ledger.scheduling.enabled", havingValue = "true")
public class TopupScheduler {

    private final TopupInquiryJob job;

    public TopupScheduler(TopupInquiryJob job) {
        this.job = job;
    }

    @Scheduled(fixedDelayString = "${ledger.scheduling.inquiry-delay}", scheduler = "topupTaskScheduler")
    public void inquire() {
        job.runOnce();
    }
}
