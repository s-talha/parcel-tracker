package dev.parcel.tracking;

import static dev.parcel.common.ParcelStatus.*;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class StatusRulesTest {
    private final Instant noon = Instant.parse("2026-01-01T12:00:00Z");

    @Test
    void firstScanIsApplied() {
        assertThat(StatusRules.shouldApply(CREATED, null, noon)).isTrue();
    }

    @Test
    void lateScanIsIgnored() {
        assertThat(StatusRules.shouldApply(OUT_FOR_DELIVERY, noon, noon.minusSeconds(60))).isFalse();
    }

    @Test
    void deliveredIsFinal() {
        assertThat(StatusRules.shouldApply(DELIVERED, noon, noon.plusSeconds(60))).isFalse();
    }

    @Test
    void failedDeliveryCanBeRetried() {
        assertThat(StatusRules.shouldApply(DELIVERY_FAILED, noon, noon.plusSeconds(60))).isTrue();
    }
}
