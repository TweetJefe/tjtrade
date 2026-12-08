package com.tj.portfolioledger.repository;

import com.tj.common.event.MatchingResults;
import com.tj.common.event.TradingMessages;
import com.tj.portfolioledger.jooq.tables.records.LedgerMatchingInboxRecord;
import com.tj.portfolioledger.jooq.tables.records.OutboxEventRecord;
import com.tj.portfolioledger.messaging.inbox.MatchingResultInbox;
import lombok.RequiredArgsConstructor;
import org.jooq.DSLContext;
import org.jooq.JSONB;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

import static com.tj.portfolioledger.jooq.Tables.LEDGER_MATCHING_INBOX;
import static com.tj.portfolioledger.jooq.Tables.LEDGER_MATCHING_INBOX_CURSOR;
import static com.tj.portfolioledger.jooq.Tables.OUTBOX_EVENT;

@Repository
@RequiredArgsConstructor
@Transactional(propagation = Propagation.MANDATORY)
public class MatchingResultInboxRepository {

    private final DSLContext dsl;

    public long lockMarket(String symbol) {
        dsl.insertInto(LEDGER_MATCHING_INBOX_CURSOR)
                .set(LEDGER_MATCHING_INBOX_CURSOR.CONSUMER, MatchingResultInbox.CONSUMER)
                .set(LEDGER_MATCHING_INBOX_CURSOR.SYMBOL, symbol)
                .set(LEDGER_MATCHING_INBOX_CURSOR.LAST_RECEIVED_SEQUENCE, 0L)
                .onConflict(LEDGER_MATCHING_INBOX_CURSOR.CONSUMER, LEDGER_MATCHING_INBOX_CURSOR.SYMBOL)
                .doNothing()
                .execute();

        return dsl.select(LEDGER_MATCHING_INBOX_CURSOR.LAST_RECEIVED_SEQUENCE)
                .from(LEDGER_MATCHING_INBOX_CURSOR)
                .where(LEDGER_MATCHING_INBOX_CURSOR.CONSUMER.eq(MatchingResultInbox.CONSUMER))
                .and(LEDGER_MATCHING_INBOX_CURSOR.SYMBOL.eq(symbol))
                .forUpdate()
                .fetchSingle(LEDGER_MATCHING_INBOX_CURSOR.LAST_RECEIVED_SEQUENCE);
    }

    public Optional<LedgerMatchingInboxRecord> find(UUID eventId) {
        return dsl.selectFrom(LEDGER_MATCHING_INBOX)
                .where(LEDGER_MATCHING_INBOX.CONSUMER.eq(MatchingResultInbox.CONSUMER))
                .and(LEDGER_MATCHING_INBOX.EVENT_ID.eq(eventId))
                .fetchOptional();
    }

    public Optional<OutboxEventRecord> findCommand(UUID commandEventId) {
        return dsl.selectFrom(OUTBOX_EVENT)
                .where(OUTBOX_EVENT.EVENT_ID.eq(commandEventId))
                .fetchOptional();
    }

    public boolean insertIfAbsent(TradingMessages.Envelope<MatchingResults.Batch> event, String canonical, String hash) {
        return dsl.insertInto(LEDGER_MATCHING_INBOX)
                .set(LEDGER_MATCHING_INBOX.CONSUMER, MatchingResultInbox.CONSUMER)
                .set(LEDGER_MATCHING_INBOX.EVENT_ID, event.eventId())
                .set(LEDGER_MATCHING_INBOX.COMMAND_EVENT_ID, event.payload().commandEventId())
                .set(LEDGER_MATCHING_INBOX.ORDER_ID, event.payload().orderId())
                .set(LEDGER_MATCHING_INBOX.SYMBOL, event.aggregateKey())
                .set(LEDGER_MATCHING_INBOX.SEQUENCE, event.sequence())
                .set(LEDGER_MATCHING_INBOX.SCHEMA_VERSION, event.schemaVersion())
                .set(LEDGER_MATCHING_INBOX.PAYLOAD_HASH, hash)
                .set(LEDGER_MATCHING_INBOX.PAYLOAD, JSONB.jsonb(canonical))
                .set(LEDGER_MATCHING_INBOX.STATUS, "RECEIVED")
                .onConflict(LEDGER_MATCHING_INBOX.CONSUMER, LEDGER_MATCHING_INBOX.EVENT_ID)
                .doNothing()
                .execute() == 1;
    }

    public void advance(String symbol, long previous) {
        int rows = dsl.update(LEDGER_MATCHING_INBOX_CURSOR)
                .set(LEDGER_MATCHING_INBOX_CURSOR.LAST_RECEIVED_SEQUENCE, Math.addExact(previous, 1L))
                .where(LEDGER_MATCHING_INBOX_CURSOR.CONSUMER.eq(MatchingResultInbox.CONSUMER))
                .and(LEDGER_MATCHING_INBOX_CURSOR.SYMBOL.eq(symbol))
                .and(LEDGER_MATCHING_INBOX_CURSOR.LAST_RECEIVED_SEQUENCE.eq(previous))
                .execute();

        if (rows != 1) {
            throw new IllegalStateException("Ledger Inbox receive cursor changed unexpectedly");
        }
    }
}
