package dev.parcel.common;

import java.time.Instant;
import java.util.UUID;

public record ParcelScanned(UUID eventId, UUID parcelId, ParcelStatus status,
                            String location, Instant occurredAt) {}
