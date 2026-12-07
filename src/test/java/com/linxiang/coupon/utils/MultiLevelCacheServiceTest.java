package com.linxiang.coupon.utils;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import com.linxiang.coupon.entity.Shop;
import cn.hutool.json.JSONUtil;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@org.mockito.junit.jupiter.MockitoSettings(strictness = org.mockito.quality.Strictness.LENIENT)
class MultiLevelCacheServiceTest {

    @Mock
    private StringRedisTemplate redisTemplate;
    @Mock
    private ValueOperations<String, String> valueOperations;

    private MultiLevelCacheService cacheService;

    @BeforeEach
    void setUp() {
        Cache<String, Object> localCache = Caffeine.newBuilder().build();
        cacheService = new MultiLevelCacheService();
        ReflectionTestUtils.setField(cacheService, "stringRedisTemplate", redisTemplate);
        ReflectionTestUtils.setField(cacheService, "shopLocalCache", localCache);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
    }

    @Test
    void onlyTheLockOwnerMayReleaseMutex() {
        when(valueOperations.get("cache:test:1")).thenReturn(null);
        // 第一次未拿到锁，递归重试后第二次拿到。旧实现会在两层 finally 中删两次锁。
        when(valueOperations.setIfAbsent(
                eq("lock:shop:1"), anyString(), eq(RedisConstants.LOCK_SHOP_TTL), eq(TimeUnit.SECONDS)))
                .thenReturn(false, true);

        String result = cacheService.queryWithMultiLevel(
                "cache:test:", 1L, String.class, ignored -> "value", 10L, TimeUnit.MINUTES);

        assertEquals("value", result);
        verify(redisTemplate, times(1)).execute(
                any(org.springframework.data.redis.core.script.RedisScript.class),
                eq(Collections.singletonList("lock:shop:1")),
                anyString());
    }

    @Test
    void rebuildPoolIsBoundedNamedAndRejectsExplicitly() throws Exception {
        ThreadPoolExecutor pool = MultiLevelCacheService.newRebuildExecutor();
        try {
            assertEquals(200, pool.getQueue().remainingCapacity(), "队列必须有界");
            assertEquals(10, pool.getMaximumPoolSize());
            assertTrue(pool.getRejectedExecutionHandler() instanceof ThreadPoolExecutor.AbortPolicy);
            String[] name = new String[1];
            pool.submit(() -> name[0] = Thread.currentThread().getName()).get(5, TimeUnit.SECONDS);
            assertTrue(name[0].startsWith("cache-rebuild-"), name[0]);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void rejectedRebuildReturnsStaleDataAndReleasesLock() {
        // 一个已经满载的线程池：1 个线程被占住、队列容量 1 也被占住
        ThreadPoolExecutor full = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy());
        java.util.concurrent.CountDownLatch block = new java.util.concurrent.CountDownLatch(1);
        full.execute(() -> { try { block.await(); } catch (InterruptedException ignored) { } });
        full.execute(() -> { });
        ReflectionTestUtils.setField(cacheService, "rebuildExecutor", full);
        try {
            RedisData expired = new RedisData();
            expired.setData(new Shop().setId(1L).setName("old"));
            expired.setExpireTime(LocalDateTime.now().minusMinutes(1));
            when(valueOperations.get("cache:shop:1")).thenReturn(JSONUtil.toJsonStr(expired));
            when(valueOperations.setIfAbsent(eq("lock:shop:1"), anyString(), anyLong(), any())).thenReturn(true);

            Shop shop = cacheService.queryWithMultiLevel(
                    "cache:shop:", 1L, Shop.class, id -> new Shop().setId(id).setName("new"), 30L, TimeUnit.MINUTES);

            assertEquals("old", shop.getName(), "被拒绝时照常返回旧数据，不能让用户请求失败");
            // 锁立即释放，下一次读到过期数据可以重新提交
            verify(redisTemplate, times(1)).execute(
                    any(org.springframework.data.redis.core.script.RedisScript.class),
                    eq(Collections.singletonList("lock:shop:1")), anyString());
        } finally {
            block.countDown();
            full.shutdownNow();
        }
    }
}
