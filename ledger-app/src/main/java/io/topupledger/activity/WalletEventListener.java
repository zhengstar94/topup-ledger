package io.topupledger.activity;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Kafka consumer. Records may arrive duplicated, late or out of order; none of that matters here. */
@Component
public class WalletEventListener {

    private final WalletActivityProjector projector;

    public WalletEventListener(WalletActivityProjector projector) {
        this.projector = projector;
    }

    @KafkaListener(topics = "${ledger.kafka.topic}")
    public void onRecord(ConsumerRecord<String, String> record) {
        projector.apply(record.value(), record.topic(), record.partition(), record.offset());
    }
}
