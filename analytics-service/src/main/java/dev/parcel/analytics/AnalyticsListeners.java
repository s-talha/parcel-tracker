package dev.parcel.analytics;

import dev.parcel.common.*;
import java.sql.Timestamp;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Both writes are upserts: safe to repeat, and safe in either order. */
@Component
public class AnalyticsListeners {
    private final JdbcClient db;

    public AnalyticsListeners(JdbcClient db) {
        this.db = db;
    }

    @KafkaListener(topics = Topics.SHIPMENTS)
    public void onShipment(String message) {
        var e = Json.read(message, ShipmentCreated.class);
        db.sql("""
                insert into parcel_summary(parcel_id, expected_delivery_at) values (?, ?)
                on conflict (parcel_id) do update set expected_delivery_at = excluded.expected_delivery_at""")
          .params(e.parcelId(), Timestamp.from(e.expectedDeliveryAt()))
          .update();
    }

    @KafkaListener(topics = Topics.STATUS)
    public void onStatus(String message) {
        var e = Json.read(message, StatusChanged.class);
        if (e.status() != ParcelStatus.DELIVERED) {
            return;
        }
        db.sql("""
                insert into parcel_summary(parcel_id, delivered_at) values (?, ?)
                on conflict (parcel_id) do update set delivered_at = excluded.delivered_at""")
          .params(e.parcelId(), Timestamp.from(e.occurredAt()))
          .update();
    }
}
