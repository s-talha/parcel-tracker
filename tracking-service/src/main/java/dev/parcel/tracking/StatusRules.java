package dev.parcel.tracking;

import dev.parcel.common.ParcelStatus;
import java.time.Instant;

final class StatusRules {
    /** A scan changes the status only if it is newer and the parcel is not already delivered. */
    static boolean shouldApply(ParcelStatus current, Instant lastScanAt, Instant scanAt) {
        if (current == ParcelStatus.DELIVERED) {
            return false;
        }
        return lastScanAt == null || scanAt.isAfter(lastScanAt);
    }

    private StatusRules() {}
}
