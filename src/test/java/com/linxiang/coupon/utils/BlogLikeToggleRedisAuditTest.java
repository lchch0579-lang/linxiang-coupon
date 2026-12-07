package com.linxiang.coupon.utils;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 在独立的测试 Redis 上验证 blog_like_toggle.lua：点赞 / 取消点赞的切换是原子的。
 * 只操作本测试生成的随机 key；没有 -Daudit.redis.port 时整组跳过。
 */
@Tag("redis-audit")
@EnabledIfSystemProperty(named = "audit.redis.port", matches = "\\d+")
class BlogLikeToggleRedisAuditTest {

    LettuceConnectionFactory factory;
    StringRedisTemplate redis;
    DefaultRedisScript<Long> script;
    String key;

    @BeforeEach
    void setup() {
        int port = Integer.parseInt(System.getProperty("audit.redis.port"));
        factory = new LettuceConnectionFactory("127.0.0.1", port);
        factory.afterPropertiesSet();
        redis = new StringRedisTemplate(factory);
        script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("blog_like_toggle.lua"));
        script.setResultType(Long.class);
        key = RedisConstants.BLOG_LIKED_KEY + "audit-" + UUID.randomUUID();
    }

    @AfterEach
    void cleanup() {
        redis.delete(key);
        factory.destroy();
    }

    long toggle(String userId) {
        return redis.execute(script, Collections.singletonList(key), userId,
                String.valueOf(System.currentTimeMillis()));
    }

    @Test
    void togglesBetweenLikeAndUnlike() {
        assertEquals(1L, toggle("7"));
        assertNotNull(redis.opsForZSet().score(key, "7"));
        assertEquals(-1L, toggle("7"));
        assertNull(redis.opsForZSet().score(key, "7"));
        assertEquals(1L, toggle("7"));
    }

    @Test
    void sameUserDoubleClickCountsOncePerDirection() throws Exception {
        // 同一个用户并发点两下：旧代码两次都看到「没点过」，会 +2；脚本保证一次 +1、一次 -1
        for (int round = 0; round < 50; round++) {
            redis.delete(key);
            ExecutorService pool = Executors.newFixedThreadPool(2);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Long>> fs = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                fs.add(pool.submit(() -> { start.await(); return toggle("42"); }));
            }
            start.countDown();
            long sum = 0;
            for (Future<Long> f : fs) sum += f.get(5, TimeUnit.SECONDS);
            pool.shutdown();
            assertEquals(0L, sum, "两次切换必须一次点赞、一次取消");
            assertNull(redis.opsForZSet().score(key, "42"));
        }
    }

    @Test
    void manyUsersLikeConcurrentlyNoLostUpdate() throws Exception {
        int users = 100;
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> fs = new ArrayList<>();
        for (int u = 0; u < users; u++) {
            String id = String.valueOf(1000 + u);
            fs.add(pool.submit(() -> { start.await(); return toggle(id); }));
        }
        start.countDown();
        long likes = 0;
        for (Future<Long> f : fs) likes += f.get(5, TimeUnit.SECONDS);
        pool.shutdown();
        assertEquals(users, likes);
        assertEquals(Long.valueOf(users), redis.opsForZSet().zCard(key));
    }
}
