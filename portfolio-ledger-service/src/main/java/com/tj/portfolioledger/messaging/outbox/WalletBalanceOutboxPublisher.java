package com.tj.portfolioledger.messaging.outbox;

import com.tj.common.event.WalletMessages;
import com.tj.portfolioledger.repository.OutboxPublishCursorRepository;
import com.tj.portfolioledger.repository.WalletBalanceOutboxRepository;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
@RequiredArgsConstructor
public class WalletBalanceOutboxPublisher {

    private final WalletBalanceOutboxRepository repository;
    private final OutboxPublishCursorRepository cursorRepository;
    private final OutboxPublicationCoordinator coordinator;
    private final WalletBalanceMessageCodec codec;
    private final FencedCommandProducerFactory producers;

    public boolean publishNext(String walletKey) throws Exception {
        var published = new AtomicBoolean();

        coordinator.tryRun(WalletMessages.BALANCE_EVENTS, walletKey, cursor -> {
            var walletId = java.util.UUID.fromString(walletKey);
            long version = cursor.lastPublishedSequence();

            if (repository.lastVersion(walletId) < version) {
                return;
            }

            // Every attempt initializes a stable transactional ID while holding the SQL lock.
            // Never reuse or recreate a fenced producer outside this transaction boundary.
            var producer = producers.open(cursor.stream(), walletKey);

            boolean transactionStarted = false;

            try {
                producer.initTransactions();

                // Re-read through the pinned SQL session after fencing. A lost session must
                // fail here rather than send using a cursor captured before takeover.
                long position = cursorRepository.currentPosition(cursor.stream(), walletKey);

                if (position != cursor.lastPublishedSequence()) {
                    throw new IllegalStateException("Outbox publication ownership changed");
                }

                var event = repository.findVersion(walletId, version)
                        .orElseThrow(() -> new IllegalStateException("Outbox command sequence has a gap"));
                if (event.getPublishedAt() != null) {
                    throw new IllegalStateException("Wallet event receipt disagrees with publication cursor");
                }

                var message = new WalletMessages.BalanceChanged(
                        event.getEventId(), WalletMessages.BALANCE_CHANGED, event.getSchemaVersion(),
                        event.getWalletId(), event.getUserId(), event.getCurrency(),
                        event.getAvailable().toPlainString(), event.getLocked().toPlainString(),
                        event.getWalletVersion(), event.getOccurredAt().toInstant()
                );
                String payload = codec.encode(message);

                producer.beginTransaction();
                transactionStarted = true;
                producer.send(new ProducerRecord<>(cursor.stream(), walletKey, payload)).get(2, TimeUnit.SECONDS);
                producer.commitTransaction();
                transactionStarted = false;

                repository.markPublished(event.getEventId());
                cursorRepository.advance(cursor.stream(), walletKey, position);
                published.set(true);
            } catch (Exception failure) {
                if (transactionStarted) {
                    try {
                        producer.abortTransaction();
                    } catch (Exception abortFailure) {
                        failure.addSuppressed(abortFailure);
                    }
                }

                throw failure;
            } finally {
                producer.close(Duration.ofSeconds(1));
            }
        });

        return published.get();
    }

}
