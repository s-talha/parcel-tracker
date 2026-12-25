package dev.parcel.common;

import java.util.concurrent.TimeUnit;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Publishes outbox rows to Kafka. Delivery is at-least-once, so consumers must be idempotent.
 * The advisory lock lets only one instance publish at a time.
 */
@Component
@ConditionalOnProperty("app.outbox.enabled")
public class OutboxRelay {
    private record Row(long id, String topic, String key, String payload) {}

    private final JdbcClient db;
    private final KafkaTemplate<String, String> kafka;

    public OutboxRelay(JdbcClient db, KafkaTemplate<String, String> kafka) {
        this.db = db;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay = 500)
    @Transactional
    public void publish() throws Exception {
        boolean locked = db.sql("select pg_try_advisory_xact_lock(4711)").query(Boolean.class).single();
        if (!locked) {
            return;
        }
        var rows = db.sql("select id, topic, msg_key, payload from outbox order by id limit 100")
                .query((rs, n) -> new Row(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4)))
                .list();
        for (Row row : rows) {
            kafka.send(row.topic(), row.key(), row.payload()).get(10, TimeUnit.SECONDS);
            db.sql("delete from outbox where id = ?").param(row.id()).update();
        }
    }
}
