package com.tj.matchingengine.messaging.outbox;

import com.tj.common.event.MatchingResults;
import com.tj.matchingengine.repository.MatchingResultOutboxRepository;
import com.tj.messaging.MatchingResultMessageCodec;
import com.tj.messaging.CancellationResultMessageCodec;
import com.tj.common.event.TradingMessages;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class MatchingResultOutboxPublisher {

    private final MatchingResultOutboxRepository repository;
    private final MatchingResultPublicationCoordinator coordinator;
    private final MatchingResultProducerFactory producers;
    private final MatchingResultMessageCodec codec = new MatchingResultMessageCodec();
    private final CancellationResultMessageCodec cancellationCodec = new CancellationResultMessageCodec();
    private final int maximumPayloadBytes;

    public MatchingResultOutboxPublisher(MatchingResultOutboxRepository repository,
            MatchingResultPublicationCoordinator coordinator, MatchingResultProducerFactory producers,
            @Value("${tjtrade.matching.outbox.max-payload-bytes:524288}") int maximumPayloadBytes) {
        if (maximumPayloadBytes < 1024 || maximumPayloadBytes > 786432) {
            throw new IllegalArgumentException("Matching result payload limit must be between 1024 and 786432 bytes");
        }

        this.repository = repository;
        this.coordinator = coordinator;
        this.producers = producers;
        this.maximumPayloadBytes = maximumPayloadBytes;
    }

    public boolean publishNext(String symbol) throws Exception {
        var published = new AtomicBoolean();

        coordinator.tryRun(symbol, cursor -> {
            long allocated = repository.lastMatchedSequence(symbol);

            if (allocated < cursor.lastPublishedSequence()) {
                throw new IllegalStateException("Publication cursor exceeds matching history");
            }

            if (allocated == cursor.lastPublishedSequence()) {
                return;
            }

            var producer = producers.open(symbol);
            boolean transactionStarted = false;

            try {
                producer.initTransactions();
                // This query must use the SQL session holding the cursor lock, after Kafka fencing.
                // A dead session cannot resume using state captured before another replica took over.
                long position = repository.currentPosition(symbol);

                if (position != cursor.lastPublishedSequence()) {
                    throw new IllegalStateException("Matching result publication ownership changed");
                }

                long next = Math.addExact(position, 1L);
                var event = repository.findSequence(symbol, next)
                        .orElseThrow(() -> new IllegalStateException("Matching result sequence has a gap"));
                String json = verifiedPayload(event, symbol, next);
                producer.beginTransaction();
                transactionStarted = true;
                producer.send(new ProducerRecord<>(MatchingResults.RESULTS, symbol, json)).get(2, TimeUnit.SECONDS);
                producer.commitTransaction();
                transactionStarted = false;
                repository.markPublished(event.eventId());
                repository.advance(symbol, position);
                published.set(true);
            } catch (Exception failure) {
                if (transactionStarted) {
                    try {
                        producer.abortTransaction();
                    } catch (Exception abortFailure) {
                        failure.addSuppressed(abortFailure);
                    }
                }

                if (failure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }

                throw failure;
            } finally {
                producer.close(Duration.ofSeconds(1));
            }
        });

        return published.get();
    }

    private String verifiedPayload(MatchingResultPublication.Event event, String symbol, long sequence) {
        TradingMessages.Envelope<?> message;
        java.util.UUID commandEventId;
        String json;
        switch (event.eventType()) {
            case MatchingResults.MATCHING_COMPLETED -> {
                var batch = codec.decodeBatch(event.payload());
                commandEventId = batch.commandEventId();
                message = codec.envelope(batch, event.createdAt());
                json = codec.encode(codec.envelope(batch, event.createdAt()));
            }
            case MatchingResults.CANCELLATION_COMPLETED -> {
                var result = cancellationCodec.decodeResult(event.payload());
                commandEventId = result.commandEventId();
                message = cancellationCodec.envelope(result, event.createdAt());
                json = cancellationCodec.encode(cancellationCodec.envelope(result, event.createdAt()));
            }
            default -> throw new IllegalStateException("Unsupported matching result type");
        }

        if (event.publishedAt() != null || event.schemaVersion() != MatchingResults.SCHEMA_VERSION
                || !event.eventId().equals(message.eventId()) || !event.commandEventId().equals(commandEventId)
                || !symbol.equals(event.symbol()) || !symbol.equals(message.aggregateKey())
                || event.sequence() != sequence || message.sequence() != sequence || event.createdAt() == null) {
            throw new IllegalStateException("Matching result integrity check failed");
        }

        if (json.getBytes(StandardCharsets.UTF_8).length > maximumPayloadBytes) {
            throw new IllegalStateException("Matching result exceeds the configured payload size limit");
        }

        return json;
    }
}
