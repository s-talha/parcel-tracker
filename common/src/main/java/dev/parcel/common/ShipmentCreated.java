package dev.parcel.common;

import java.time.Instant;
import java.util.UUID;

public record ShipmentCreated(UUID eventId, UUID parcelId, String customerEmail,
                              String destination, Instant expectedDeliveryAt, Instant createdAt) {}
