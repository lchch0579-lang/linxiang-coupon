package com.linxiang.coupon.service.impl;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class VoucherServiceTimeZoneTest {

    @Test
    void convertsLocalCampaignTimeWithExplicitBusinessZone() {
        LocalDateTime localTime = LocalDateTime.of(2026, 9, 2, 18, 0);

        long actual = VoucherServiceImpl.toEpochSecond(localTime, "Asia/Shanghai");

        assertEquals(localTime.atZone(ZoneId.of("Asia/Shanghai")).toEpochSecond(), actual);
        assertNotEquals(localTime.atZone(ZoneId.of("UTC")).toEpochSecond(), actual);
    }
}
