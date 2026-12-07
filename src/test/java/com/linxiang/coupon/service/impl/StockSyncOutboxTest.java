package com.linxiang.coupon.service.impl;

import com.linxiang.coupon.entity.StockSyncOutbox;
import com.linxiang.coupon.mapper.StockSyncOutboxMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.LocalDateTime;
import java.util.Collections;

import static com.linxiang.coupon.utils.RedisConstants.SECKILL_STOCK_SYNC_TTL_SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** 库存回补 Outbox：幂等完成、有界重试（退避 + 上限后 FAILED 告警）、终态不再自动执行。 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class StockSyncOutboxTest {

    @Mock
    private StockSyncOutboxMapper mapper;
    @Mock
    private StringRedisTemplate redisTemplate;

    private VoucherOrderServiceImpl service;
    private StockSyncOutbox outbox;

    @BeforeEach
    void setUp() {
        service = new VoucherOrderServiceImpl();
        ReflectionTestUtils.setField(service, "stockSyncOutboxMapper", mapper);
        ReflectionTestUtils.setField(service, "stringRedisTemplate", redisTemplate);
        ReflectionTestUtils.setField(service, "outboxMaxRetries", 3);

        outbox = new StockSyncOutbox();
        outbox.setOrderId(1001L);
        outbox.setVoucherId(20L);
        outbox.setDelta(1);
        outbox.setStatus("PENDING");
        outbox.setRetryCount(0);
        when(mapper.selectList(any())).thenReturn(Collections.singletonList(outbox));
        when(mapper.selectById(1001L)).thenReturn(outbox);
        when(mapper.recordFailure(anyLong(), anyInt(), anyInt(), anyString(), any(), anyString())).thenReturn(1);
    }

    @Test
    void marksOutboxDoneAfterIdempotentRedisScript() {
        when(redisTemplate.execute(any(), anyList(), anyString(), anyString())).thenReturn(1L);

        service.retryPendingStockSync(100);

        assertEquals("DONE", outbox.getStatus());
        verify(mapper).updateById(outbox);
        // 第二个参数是幂等标记的 TTL：标记不能永久存在
        verify(redisTemplate).execute(any(), argThat(keys -> keys.size() == 2), eq("1"),
                eq(String.valueOf(SECKILL_STOCK_SYNC_TTL_SECONDS)));
    }

    @Test
    void keepsPendingWithBackoffWhenRedisIsUnavailable() {
        when(redisTemplate.execute(any(), anyList(), anyString(), anyString()))
                .thenThrow(new RuntimeException("redis down"));
        LocalDateTime before = LocalDateTime.now();

        service.retryPendingStockSync(100);

        assertEquals("PENDING", outbox.getStatus());
        assertEquals(1, outbox.getRetryCount());
        // 第一次失败后至少等 60 秒，下一分钟的对账不会再拿它占队头
        assertFalse(outbox.getNextRetryTime().isBefore(before.plusSeconds(60)));
        verify(mapper).recordFailure(eq(1001L), eq(0), eq(1), eq("PENDING"), notNull(), contains("redis down"));
        verify(mapper, never()).updateById(any(StockSyncOutbox.class));
    }

    @Test
    void invalidOrMissingInventoryCountsAsFailure() {
        when(redisTemplate.execute(any(), anyList(), anyString(), anyString())).thenReturn(-1L);
        service.retryPendingStockSync(100);
        assertEquals("PENDING", outbox.getStatus());
        assertEquals(1, outbox.getRetryCount());
    }

    @Test
    void reachingRetryCapMovesToFailedAndStopsAutomaticRetry() {
        when(redisTemplate.execute(any(), anyList(), anyString(), anyString()))
                .thenThrow(new RuntimeException("redis down"));
        outbox.setRetryCount(2);   // 上限 3：这次是第 3 次失败

        service.retryPendingStockSync(100);

        assertEquals("FAILED", outbox.getStatus());
        assertEquals(3, outbox.getRetryCount());
        assertNull(outbox.getNextRetryTime());
        verify(mapper).recordFailure(eq(1001L), eq(2), eq(3), eq("FAILED"), isNull(), anyString());

        // FAILED 之后无论是对账重试还是关单后的立即同步，都不再执行 Redis 脚本
        service.syncStockOutbox(1001L);
        verify(redisTemplate, times(1)).execute(any(), anyList(), anyString(), anyString());
    }

    @Test
    void doneAndFailedRecordsAreNeverExecutedAgain() {
        for (String terminal : new String[]{"DONE", "FAILED"}) {
            outbox.setStatus(terminal);
            service.syncStockOutbox(1001L);
        }
        verify(redisTemplate, never()).execute(any(), anyList(), any(), any());
    }

    @Test
    void concurrentWinnerIsNotOverwrittenByLoser() {
        // 条件更新返回 0：另一个线程已把记录改成 DONE 或已记过这次失败，本线程不改实体、不告警
        when(mapper.recordFailure(anyLong(), anyInt(), anyInt(), anyString(), any(), anyString())).thenReturn(0);
        when(redisTemplate.execute(any(), anyList(), anyString(), anyString()))
                .thenThrow(new RuntimeException("timeout"));
        service.retryPendingStockSync(100);
        assertEquals("PENDING", outbox.getStatus());
        assertEquals(0, outbox.getRetryCount());
    }

    @Test
    void backoffDoublesAndIsCapped() {
        assertEquals(60, VoucherOrderServiceImpl.outboxBackoffSeconds(1));
        assertEquals(120, VoucherOrderServiceImpl.outboxBackoffSeconds(2));
        assertEquals(960, VoucherOrderServiceImpl.outboxBackoffSeconds(5));
        assertEquals(1800, VoucherOrderServiceImpl.outboxBackoffSeconds(6));
        assertEquals(1800, VoucherOrderServiceImpl.outboxBackoffSeconds(100));
        // 默认 10 次：前 9 次失败后的等待总和就是自动重试窗口，约 2.5 小时，远小于标记 TTL 7 天
        long window = 0;
        for (int i = 1; i <= 9; i++) window += VoucherOrderServiceImpl.outboxBackoffSeconds(i);
        assertEquals(9060, window);
        assertTrue(window * 10 < SECKILL_STOCK_SYNC_TTL_SECONDS);
    }
}
