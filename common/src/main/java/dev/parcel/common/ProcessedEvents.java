package dev.parcel.common;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Component
public class ProcessedEvents {
    private final JdbcClient db;

    public ProcessedEvents(JdbcClient db) {
        this.db = db;
    }

    /** Returns false if this event was already handled. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean firstTime(UUID eventId) {
        return db.sql("insert into processed_event(event_id) values (?) on conflict do nothing")
                 .param(eventId)
                 .update() == 1;
    }
}
