package io.topupledger.common;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * Separate single-thread schedulers for outbox drain and top-up inquiry so a long outbox round
 * cannot block due PENDING inquiries (and the reverse). Both beans exist only when
 * {@code ledger.scheduling.enabled=true}.
 */
@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "ledger.scheduling.enabled", havingValue = "true")
public class LedgerSchedulingConfig {

    public static final String OUTBOX_SCHEDULER = "outboxTaskScheduler";
    public static final String TOPUP_SCHEDULER = "topupTaskScheduler";

    @Bean(name = OUTBOX_SCHEDULER)
    public ThreadPoolTaskScheduler outboxTaskScheduler() {
        return singleThreadScheduler("outbox-sched-");
    }

    @Bean(name = TOPUP_SCHEDULER)
    public ThreadPoolTaskScheduler topupTaskScheduler() {
        return singleThreadScheduler("topup-sched-");
    }

    private static ThreadPoolTaskScheduler singleThreadScheduler(String threadNamePrefix) {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix(threadNamePrefix);
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(10);
        return scheduler;
    }
}
