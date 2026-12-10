package com.tj.matchingengine.repository;

import com.tj.matchingengine.messaging.outbox.MatchingResultPublication;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
@Transactional(propagation = Propagation.MANDATORY)
public class MatchingResultOutboxRepository {

    private final JdbcTemplate jdbc;

    @Transactional(propagation = Propagation.SUPPORTS, readOnly = true)
    public List<String> pendingMarkets(int limit) {
        return jdbc.queryForList("""
                select c.symbol from matching_result_publish_cursor c
                join matching_market m on m.symbol = c.symbol
                where c.last_published_sequence < m.last_sequence
                order by c.symbol limit ?
                """, String.class, limit);
    }

    public Optional<MatchingResultPublication.Cursor> tryLock(String symbol) {
        return jdbc.query("""
                select symbol, last_published_sequence from matching_result_publish_cursor
                where symbol = ? for update skip locked
                """, (result, row) -> new MatchingResultPublication.Cursor(result.getString("symbol"),
                result.getLong("last_published_sequence")), symbol)
                .stream()
                .findFirst();
    }

    public long lastMatchedSequence(String symbol) {
        return jdbc.queryForObject("select last_sequence from matching_market where symbol = ?", Long.class, symbol);
    }

    public long currentPosition(String symbol) {
        return jdbc.queryForObject("select last_published_sequence from matching_result_publish_cursor where symbol = ?", Long.class, symbol);
    }

    public Optional<MatchingResultPublication.Event> findSequence(String symbol, long sequence) {
        return jdbc.query("""
                select event_id, command_event_id, symbol, sequence, schema_version, event_type, payload::text, created_at, published_at
                from matching_result_outbox where symbol = ? and sequence = ?
                """, (result, row) -> {
                    var publishedAt = result.getObject("published_at", OffsetDateTime.class);

                    return new MatchingResultPublication.Event(result.getObject("event_id", UUID.class),
                            result.getObject("command_event_id", UUID.class), result.getString("symbol"),
                            result.getLong("sequence"), result.getInt("schema_version"), result.getString("event_type"), result.getString("payload"),
                            result.getObject("created_at", OffsetDateTime.class).toInstant(),
                            publishedAt == null ? null : publishedAt.toInstant());
                }, symbol, sequence)
                .stream()
                .findFirst();
    }

    public void markPublished(UUID eventId) {
        requireOne(jdbc.update("""
                update matching_result_outbox set published_at = current_timestamp
                where event_id = ? and published_at is null
                """, eventId));
    }

    public void advance(String symbol, long previous) {
        requireOne(jdbc.update("""
                update matching_result_publish_cursor set last_published_sequence = ?
                where symbol = ? and last_published_sequence = ?
                """, Math.addExact(previous, 1L), symbol, previous));
    }

    private void requireOne(int rows) {
        if (rows != 1) {
            throw new IllegalStateException("Matching result publication receipt or cursor changed unexpectedly");
        }
    }
}
