package com.tj.portfolioledger.repository;

import com.tj.common.event.WalletMessages;
import com.tj.portfolioledger.jooq.tables.records.WalletBalanceOutboxRecord;
import lombok.RequiredArgsConstructor;
import org.jooq.DSLContext;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.tj.portfolioledger.jooq.Tables.OUTBOX_PUBLISH_CURSOR;
import static com.tj.portfolioledger.jooq.Tables.WALLET_BALANCES;
import static com.tj.portfolioledger.jooq.Tables.WALLET_BALANCE_OUTBOX;

@Repository
@RequiredArgsConstructor
public class WalletBalanceOutboxRepository {

    private final DSLContext dsl;

    public List<String> pendingWallets(int limit) {
        return dsl.select(OUTBOX_PUBLISH_CURSOR.AGGREGATE_KEY)
                .from(OUTBOX_PUBLISH_CURSOR)
                .join(WALLET_BALANCES)
                .on(WALLET_BALANCES.ID.cast(String.class).eq(OUTBOX_PUBLISH_CURSOR.AGGREGATE_KEY))
                .where(OUTBOX_PUBLISH_CURSOR.STREAM.eq(WalletMessages.BALANCE_EVENTS))
                .and(WALLET_BALANCES.WALLET_VERSION.ge(OUTBOX_PUBLISH_CURSOR.LAST_PUBLISHED_SEQUENCE))
                .orderBy(OUTBOX_PUBLISH_CURSOR.AGGREGATE_KEY)
                .limit(limit)
                .fetch(OUTBOX_PUBLISH_CURSOR.AGGREGATE_KEY);
    }

    public long lastVersion(UUID walletId) {
        return dsl.select(WALLET_BALANCES.WALLET_VERSION)
                .from(WALLET_BALANCES)
                .where(WALLET_BALANCES.ID.eq(walletId))
                .fetchSingle(WALLET_BALANCES.WALLET_VERSION);
    }

    public Optional<WalletBalanceOutboxRecord> findVersion(UUID walletId, long version) {
        return dsl.selectFrom(WALLET_BALANCE_OUTBOX)
                .where(WALLET_BALANCE_OUTBOX.WALLET_ID.eq(walletId))
                .and(WALLET_BALANCE_OUTBOX.WALLET_VERSION.eq(version))
                .fetchOptional();
    }

    public void markPublished(UUID eventId) {
        int rows = dsl.update(WALLET_BALANCE_OUTBOX)
                .set(WALLET_BALANCE_OUTBOX.PUBLISHED_AT, OffsetDateTime.now(ZoneOffset.UTC))
                .where(WALLET_BALANCE_OUTBOX.EVENT_ID.eq(eventId))
                .and(WALLET_BALANCE_OUTBOX.PUBLISHED_AT.isNull())
                .execute();

        if (rows != 1) {
            throw new IllegalStateException("Wallet balance publication receipt was not saved");
        }
    }
}
