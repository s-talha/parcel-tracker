package dev.parcel.order;

import dev.parcel.common.Outbox;
import dev.parcel.common.ShipmentCreated;
import dev.parcel.common.Topics;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {
    private final JdbcClient db;
    private final Outbox outbox;

    public OrderService(JdbcClient db, Outbox outbox) {
        this.db = db;
        this.outbox = outbox;
    }

    @Transactional
    public ShipmentCreated create(String email, String destination, Instant expected) {
        Instant now = Instant.now();
        var event = new ShipmentCreated(UUID.randomUUID(), UUID.randomUUID(), email, destination,
                expected != null ? expected : now.plus(Duration.ofDays(3)), now);
        db.sql("insert into orders values (?, ?, ?, ?, ?)")
          .params(event.parcelId(), email, destination,
                  Timestamp.from(event.expectedDeliveryAt()), Timestamp.from(now))
          .update();
        outbox.add(Topics.SHIPMENTS, event.parcelId(), event);
        return event;
    }
}
