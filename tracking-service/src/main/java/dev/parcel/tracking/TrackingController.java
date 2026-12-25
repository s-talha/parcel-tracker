package dev.parcel.tracking;

import dev.parcel.common.*;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
public class TrackingController {
    /** Couriers can send scanId so that a re-sent scan is ignored. */
    public record Scan(UUID scanId, @NotNull UUID parcelId, @NotNull ParcelStatus status,
                       @NotBlank String location, Instant occurredAt) {}
    public record ScanView(String status, String location, Instant occurredAt) {}
    public record ParcelView(UUID parcelId, String status, List<ScanView> history) {}

    private final KafkaTemplate<String, String> kafka;
    private final JdbcClient db;

    public TrackingController(KafkaTemplate<String, String> kafka, JdbcClient db) {
        this.kafka = kafka;
        this.db = db;
    }

    @PostMapping("/scans")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public ParcelScanned scan(@Valid @RequestBody Scan body) throws Exception {
        var event = new ParcelScanned(body.scanId() != null ? body.scanId() : UUID.randomUUID(),
                body.parcelId(), body.status(), body.location(),
                body.occurredAt() != null ? body.occurredAt() : Instant.now());
        kafka.send(Topics.SCANS, event.parcelId().toString(), Json.write(event)).get(10, TimeUnit.SECONDS);
        return event;
    }

    @GetMapping("/parcels/{id}")
    public ResponseEntity<ParcelView> parcel(@PathVariable UUID id) {
        var history = db.sql("select status, location, occurred_at from scan where parcel_id = ? order by occurred_at")
                .param(id)
                .query((rs, n) -> new ScanView(rs.getString(1), rs.getString(2), rs.getTimestamp(3).toInstant()))
                .list();
        return ResponseEntity.of(db.sql("select status from parcel where parcel_id = ?")
                .param(id)
                .query(String.class)
                .optional()
                .map(status -> new ParcelView(id, status, history)));
    }
}
