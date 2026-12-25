package dev.parcel.common;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** Stores an event in the same transaction as the business change. */
@Component
public class Outbox {
    private final JdbcClient db;

    public Outbox(JdbcClient db) {
        this.db = db;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void add(String topic, UUID key, Object event) {
        db.sql("insert into outbox(topic, msg_key, payload) values (?, ?, ?)")
          .params(topic, key.toString(), Json.write(event))
          .update();
    }
}
