package com.linxiang.coupon.utils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SlidingWindowRateLimiterTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    private SlidingWindowRateLimiter limiter;

    @BeforeEach
    void setUp() {
        limiter = new SlidingWindowRateLimiter();
        ReflectionTestUtils.setField(limiter, "stringRedisTemplate", redisTemplate);
    }

    @Test
    void allowsWhenLuaReturnsOne() {
        when(redisTemplate.execute(any(), anyList(), any(), any(), any())).thenReturn(1L);
        assertTrue(limiter.tryAcquire("rate:user:1", 1000, 5));
    }

    @Test
    void rejectsWhenWindowIsFullOrRedisReturnsNull() {
        when(redisTemplate.execute(any(), anyList(), any(), any(), any()))
                .thenReturn(0L)
                .thenReturn(null);
        assertFalse(limiter.tryAcquire("rate:user:1", 1000, 5));
        assertFalse(limiter.tryAcquire("rate:user:1", 1000, 5));
    }
}
