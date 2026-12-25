package dev.parcel.common;

import java.time.Instant;
import java.util.UUID;

public record StatusChanged(UUID eventId, UUID parcelId, String customerEmail,
                            ParcelStatus status, String location, Instant occurredAt) {}
