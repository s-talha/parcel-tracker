package dev.parcel.notification;

import dev.parcel.common.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class NotificationListener {
    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    private final JdbcClient db;
    private final ProcessedEvents processed;

    public NotificationListener(JdbcClient db, ProcessedEvents processed) {
        this.db = db;
        this.processed = processed;
    }

    @KafkaListener(topics = Topics.STATUS)
    @Transactional
    public void onStatus(String message) {
        var e = Json.read(message, StatusChanged.class);
        if (!processed.firstTime(e.eventId())) {
            return;
        }
        String text = "Parcel %s is now %s (%s)".formatted(e.parcelId(), e.status(), e.location());
        db.sql("insert into notification(parcel_id, recipient, message) values (?, ?, ?)")
          .params(e.parcelId(), e.customerEmail(), text)
          .update();
        // Replace with a real email or webhook sender.
        log.info("To {}: {}", e.customerEmail(), text);
    }
}
