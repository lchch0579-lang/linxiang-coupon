package com.linxiang.coupon.utils;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** 真 Redis：滑动窗口用 Redis TIME 计时，限流语义不变。只操作随机 key。 */
@Tag("redis-audit")
@EnabledIfSystemProperty(named = "audit.redis.port", matches = "\\d+")
class SlidingWindowRedisAuditTest {

    LettuceConnectionFactory factory;
    StringRedisTemplate redis;
    String key;

    @BeforeEach
    void setup() {
        factory = new LettuceConnectionFactory("127.0.0.1", Integer.parseInt(System.getProperty("audit.redis.port")));
        factory.afterPropertiesSet();
        redis = new StringRedisTemplate(factory);
        key = "rate:audit:" + UUID.randomUUID();
    }

    @AfterEach
    void cleanup() {
        redis.delete(key);
        factory.destroy();
    }

    @Test
    void limitsWithinWindowAndRecoversAfterItSlides() throws Exception {
        SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter();
        ReflectionTestUtils.setField(limiter, "stringRedisTemplate", redis);
        for (int i = 0; i < 3; i++) assertTrue(limiter.tryAcquire(key, 300, 3));
        assertFalse(limiter.tryAcquire(key, 300, 3));
        Thread.sleep(400);
        assertTrue(limiter.tryAcquire(key, 300, 3), "窗口滑过后恢复");
    }

    @Test
    void scoresComeFromRedisClockNotTheCaller() {
        SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter();
        ReflectionTestUtils.setField(limiter, "stringRedisTemplate", redis);
        assertTrue(limiter.tryAcquire(key, 60_000, 5));
        // 应用侧不再传时间：分数必须等于 Redis TIME 的毫秒
        java.util.List<Object> time = redis.execute((org.springframework.data.redis.core.RedisCallback<java.util.List<Object>>) c ->
                java.util.Collections.singletonList(c.serverCommands().time()));
        long redisNow = (Long) time.get(0);
        Set<ZSetOperations.TypedTuple<String>> all = redis.opsForZSet().rangeWithScores(key, 0, -1);
        assertEquals(1, all.size());
        double score = all.iterator().next().getScore();
        assertTrue(score <= redisNow && redisNow - score < 2_000, "score=" + score + " redisNow=" + redisNow);
    }
}
