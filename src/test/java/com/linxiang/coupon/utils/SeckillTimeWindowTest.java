package com.linxiang.coupon.utils;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SeckillTimeWindowTest {

    @Test
    void mapsLuaTimeWindowCodesToStableStatuses() {
        assertEquals(SeckillMode.QUEUE_FAIL_NOT_STARTED, SeckillMode.statusForLuaResult(3L));
        assertEquals(SeckillMode.QUEUE_FAIL_ENDED, SeckillMode.statusForLuaResult(4L));
        assertEquals(SeckillMode.QUEUE_FAIL_SYSTEM, SeckillMode.statusForLuaResult(5L));
    }

    @Test
    void allReservationScriptsUseRedisServerTime() throws Exception {
        for (String resource : new String[]{"seckill.lua", "seckill-stock-only.lua", "seckill-claim.lua"}) {
            InputStream input = getClass().getClassLoader().getResourceAsStream(resource);
            assertTrue(input != null, resource + " should exist");
            String script = new BufferedReader(new InputStreamReader(input))
                    .lines().collect(Collectors.joining("\n"));
            assertTrue(script.contains("redis.call('TIME')"), resource);
            assertTrue(script.contains("seckill:begin:"), resource);
            assertTrue(script.contains("seckill:end:"), resource);
        }
    }

    @Test
    void modeBRetryFinishesExistingClaimEvenAfterWindowCloses() throws Exception {
        InputStream input = getClass().getClassLoader().getResourceAsStream("seckill-claim.lua");
        assertTrue(input != null);
        String script = new BufferedReader(new InputStreamReader(input))
                .lines().collect(Collectors.joining("\n"));
        assertTrue(script.indexOf("sismember") < script.indexOf("redis.call('TIME')"));
    }

    @Test
    void reservationScriptsPersistOriginalOrderIdForReconciliation() throws Exception {
        for (String resource : new String[]{"seckill.lua", "seckill-claim.lua"}) {
            InputStream input = getClass().getClassLoader().getResourceAsStream(resource);
            assertTrue(input != null, resource + " should exist");
            String script = new BufferedReader(new InputStreamReader(input))
                    .lines().collect(Collectors.joining("\n"));
            assertTrue(script.contains("seckill:claim:order:"), resource);
            assertTrue(script.contains("userId, orderId"), resource);
        }
    }
}
