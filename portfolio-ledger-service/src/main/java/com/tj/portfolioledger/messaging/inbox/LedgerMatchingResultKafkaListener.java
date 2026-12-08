package com.tj.portfolioledger.messaging.inbox;

import com.tj.common.event.MatchingResults;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "tjtrade.matching.inbox.enabled", havingValue = "true", matchIfMissing = true)
public class LedgerMatchingResultKafkaListener {

    private final MatchingResultProcessor processor;

    @KafkaListener(topics = MatchingResults.RESULTS, groupId = MatchingResultInbox.CONSUMER,
            containerFactory = "ledgerMatchingResultContainerFactory")
    public void handle(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        processor.process(record.key(), record.value());

        // Inbox registration, settlement, balance Outbox and APPLIED have committed before acknowledgment.
        acknowledgment.acknowledge();
    }
}
