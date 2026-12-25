package dev.parcel.tracking;

import dev.parcel.common.*;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class TrackingListeners {
    private record Current(String email, ParcelStatus status, Instant lastScanAt) {}

    private final JdbcClient db;
    private final Outbox outbox;
    private final ProcessedEvents processed;

    public TrackingListeners(JdbcClient db, Outbox outbox, ProcessedEvents processed) {
        this.db = db;
        this.outbox = outbox;
        this.processed = processed;
    }

    @KafkaListener(topics = Topics.SHIPMENTS)
    @Transactional
    public void onShipment(String message) {
        var e = Json.read(message, ShipmentCreated.class);
        if (!processed.firstTime(e.eventId())) {
            return;
        }
        db.sql("insert into parcel(parcel_id, customer_email, status) values (?, ?, ?)")
          .params(e.parcelId(), e.customerEmail(), ParcelStatus.CREATED.name())
          .update();
    }

    @KafkaListener(topics = Topics.SCANS)
    @Transactional
    public void onScan(String message) {
        var scan = Json.read(message, ParcelScanned.class);
        if (!processed.firstTime(scan.eventId())) {
            return;
        }
        // Throws if the shipment has not arrived yet; the error handler then retries.
        Current current = db.sql("""
                select customer_email, status, last_scan_at from parcel
                where parcel_id = ? for update""")
                .param(scan.parcelId())
                .query((rs, n) -> new Current(rs.getString(1), ParcelStatus.valueOf(rs.getString(2)),
                        rs.getTimestamp(3) == null ? null : rs.getTimestamp(3).toInstant()))
                .single();

        db.sql("insert into scan values (?, ?, ?, ?, ?)")
          .params(scan.eventId(), scan.parcelId(), scan.status().name(), scan.location(),
                  Timestamp.from(scan.occurredAt()))
          .update();

        if (!StatusRules.shouldApply(current.status(), current.lastScanAt(), scan.occurredAt())) {
            return;
        }
        db.sql("update parcel set status = ?, last_scan_at = ? where parcel_id = ?")
          .params(scan.status().name(), Timestamp.from(scan.occurredAt()), scan.parcelId())
          .update();
        outbox.add(Topics.STATUS, scan.parcelId(), new StatusChanged(UUID.randomUUID(), scan.parcelId(),
                current.email(), scan.status(), scan.location(), scan.occurredAt()));
    }
}
