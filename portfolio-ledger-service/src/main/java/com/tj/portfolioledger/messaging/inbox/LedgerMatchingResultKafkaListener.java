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

    private final MatchingResultInboxService service;

    @KafkaListener(topics = MatchingResults.RESULTS, groupId = MatchingResultInbox.CONSUMER,
            containerFactory = "ledgerMatchingResultContainerFactory")
    public void handle(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        service.receive(record.key(), record.value());

        // The entire result is durable before acknowledging Kafka; RECEIVED is not financially APPLIED.
        acknowledgment.acknowledge();
    }
}
