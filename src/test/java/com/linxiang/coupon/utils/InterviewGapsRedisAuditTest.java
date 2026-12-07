package com.linxiang.coupon.utils;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.linxiang.coupon.utils.RedisConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * 在独立的测试 Redis 上验证本轮新增的 Lua 脚本、Redisson 布隆过滤器和 HyperLogLog。
 * 只操作本测试生成的随机 key，不 FLUSHDB；没有 -Daudit.redis.port 时整组跳过。
 */
@Tag("redis-audit")
@EnabledIfSystemProperty(named = "audit.redis.port", matches = "\\d+")
class InterviewGapsRedisAuditTest {

    LettuceConnectionFactory factory;
    StringRedisTemplate redis;
    RedissonClient redisson;
    String phone;
    final List<String> keys = new ArrayList<>();

    @BeforeEach
    void setup() {
        int port = Integer.parseInt(System.getProperty("audit.redis.port"));
        factory = new LettuceConnectionFactory("127.0.0.1", port);
        factory.afterPropertiesSet();
        redis = new StringRedisTemplate(factory);
        Config config = new Config();
        config.useSingleServer().setAddress("redis://127.0.0.1:" + port);
        redisson = Redisson.create(config);
        phone = "139" + String.format("%08d", new Random().nextInt(100_000_000));
        String tag = "{" + phone + "}";
        keys.addAll(Arrays.asList(SMS_RATE_SHORT_KEY + tag, SMS_RATE_LONG_KEY + tag,
                LOGIN_CODE_KEY + phone, LOGIN_CODE_FAIL_KEY + phone));
    }

    @AfterEach
    void cleanup() {
        redis.delete(keys);
        redisson.shutdown();
        factory.destroy();
    }

    // ---------- 验证码两级限流 ----------

    SmsCodeRateLimiter limiter(long shortMs, int shortMax, long longMs, int longMax) {
        SmsCodeRateLimiter l = new SmsCodeRateLimiter();
        ReflectionTestUtils.setField(l, "stringRedisTemplate", redis);
        ReflectionTestUtils.setField(l, "shortWindowMs", shortMs);
        ReflectionTestUtils.setField(l, "shortMax", shortMax);
        ReflectionTestUtils.setField(l, "longWindowMs", longMs);
        ReflectionTestUtils.setField(l, "longMax", longMax);
        return l;
    }

    @Test
    void secondRequestInsideShortWindowIsRejected() {
        SmsCodeRateLimiter l = limiter(60_000, 1, 86_400_000, 10);
        assertEquals(SmsCodeRateLimiter.Decision.ALLOWED, l.tryAcquire(phone));
        assertEquals(SmsCodeRateLimiter.Decision.SHORT_WINDOW_LIMITED, l.tryAcquire(phone));
    }

    @Test
    void requestsRejectedByShortWindowDoNotConsumeDailyQuota() throws Exception {
        // 一级窗口 300ms 1 条，二级窗口 1 天 2 条
        SmsCodeRateLimiter l = limiter(300, 1, 86_400_000, 2);
        assertEquals(SmsCodeRateLimiter.Decision.ALLOWED, l.tryAcquire(phone));
        for (int i = 0; i < 5; i++) {   // 连发 5 次，全部被一级拦下
            assertEquals(SmsCodeRateLimiter.Decision.SHORT_WINDOW_LIMITED, l.tryAcquire(phone));
        }
        Thread.sleep(400);
        // 被一级拒绝的 5 次没有占用日额度，所以第 2 条仍然能发
        assertEquals(SmsCodeRateLimiter.Decision.ALLOWED, l.tryAcquire(phone));
        Thread.sleep(400);
        assertEquals(SmsCodeRateLimiter.Decision.LONG_WINDOW_LIMITED, l.tryAcquire(phone));
        assertEquals(2L, redis.opsForZSet().zCard(SMS_RATE_LONG_KEY + "{" + phone + "}"));
    }

    // ---------- 验证码校验与消费 ----------

    long verify(String input) {
        DefaultRedisScript<Long> s = new DefaultRedisScript<>();
        s.setLocation(new ClassPathResource("verify_login_code.lua"));
        s.setResultType(Long.class);
        return redis.execute(s, Arrays.asList(LOGIN_CODE_KEY + phone, LOGIN_CODE_FAIL_KEY + phone),
                input, String.valueOf(LOGIN_CODE_MAX_FAILS));
    }

    void issue(String code) {
        redis.opsForValue().set(LOGIN_CODE_KEY + phone, code, LOGIN_CODE_TTL, TimeUnit.MINUTES);
        redis.delete(LOGIN_CODE_FAIL_KEY + phone);
    }

    @Test
    void correctCodeWorksOnceAndIsThenConsumed() {
        issue("123456");
        assertEquals(1L, verify("123456"));
        assertEquals(-1L, verify("123456"), "同一个验证码不能登录第二次");
    }

    @Test
    void fiveWrongAttemptsInvalidateTheCode() {
        issue("123456");
        for (int i = 0; i < LOGIN_CODE_MAX_FAILS - 1; i++) {
            assertEquals(0L, verify("000000"));
        }
        assertTrue(redis.getExpire(LOGIN_CODE_FAIL_KEY + phone) > 0, "错误计数必须跟随验证码过期");
        assertEquals(-2L, verify("000000"));
        assertEquals(-1L, verify("123456"), "作废后即使输对也不能登录");
        assertFalse(redis.hasKey(LOGIN_CODE_FAIL_KEY + phone));
    }

    @Test
    void fourWrongAttemptsThenCorrectStillSucceeds() {
        issue("123456");
        for (int i = 0; i < LOGIN_CODE_MAX_FAILS - 1; i++) {
            verify("000000");
        }
        assertEquals(1L, verify("123456"));
        assertFalse(redis.hasKey(LOGIN_CODE_FAIL_KEY + phone));
    }

    @Test
    void concurrentLoginsWithSameCodeOnlyOneSucceeds() throws Exception {
        issue("654321");
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger ok = new AtomicInteger();
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < 32; i++) {
            fs.add(pool.submit(() -> {
                start.await();
                if (verify("654321") == 1L) ok.incrementAndGet();
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : fs) f.get(10, TimeUnit.SECONDS);
        pool.shutdown();
        assertEquals(1, ok.get());
    }

    // ---------- Redisson 布隆过滤器 ----------

    @Test
    void rebuiltBloomFilterHasNoFalseNegativesAndLowFalsePositives() {
        String name = "bf:audit:" + UUID.randomUUID();
        String ready = name + ":ready";
        String lock = "lock:" + name;
        keys.add(ready);
        ShopBloomFilter bloom = new ShopBloomFilter();
        ReflectionTestUtils.setField(bloom, "redissonClient", new RenamingRedisson(redisson, name, lock).proxy());
        ReflectionTestUtils.setField(bloom, "stringRedisTemplate", new ReadyKeyRenamingTemplate(factory, ready));
        ReflectionTestUtils.setField(bloom, "minExpectedInsertions", 10_000L);

        List<Long> present = LongStream.rangeClosed(1, 3000).boxed().collect(Collectors.toList());
        assertTrue(bloom.mightContain(5_000_000L), "未构建前必须放行");
        assertTrue(bloom.rebuild(new ShopBloomFilter.ShopIdSource() {
            public long count() { return present.size(); }
            public Collection<Long> nextBatch(Long afterId, int limit) {
                return present.stream().filter(id -> id > afterId).limit(limit).collect(Collectors.toList());
            }
        }, true));

        for (Long id : present) {
            assertTrue(bloom.mightContain(id), "存在的 ID 绝不能被拦：" + id);
        }
        int falsePositives = 0;
        for (long id = 1_000_000; id < 1_010_000; id++) {
            if (bloom.mightContain(id)) falsePositives++;
        }
        // 配置误判率 1%，1 万个不存在的 ID 里误判应在 1% 量级，留 3 倍余量
        assertTrue(falsePositives < 300, "误判数 " + falsePositives);
        redisson.getBloomFilter(name).delete();
    }

    // ---------- HyperLogLog UV ----------

    @Test
    void hyperLogLogDedupsWithinDayAndAcrossDays() {
        String d1 = "uv:audit:" + UUID.randomUUID() + ":1", d2 = d1.replace(":1", ":2");
        keys.addAll(Arrays.asList(d1, d2));
        for (int i = 0; i < 1000; i++) redis.opsForHyperLogLog().add(d1, "u:" + i);
        for (int i = 0; i < 1000; i++) redis.opsForHyperLogLog().add(d1, "u:" + i);   // 重复访问
        for (int i = 500; i < 1500; i++) redis.opsForHyperLogLog().add(d2, "u:" + i);
        long day1 = redis.opsForHyperLogLog().size(d1);
        long union = redis.opsForHyperLogLog().size(d1, d2);
        assertTrue(Math.abs(day1 - 1000) <= 20, "单日 " + day1);
        assertTrue(Math.abs(union - 1500) <= 30, "两天去重 " + union);   // 不是 1000 + 1000
    }

    /** 让被测对象使用随机名字的布隆过滤器和锁，避免碰到真实的 bf:shop */
    static class RenamingRedisson implements java.lang.reflect.InvocationHandler {
        final RedissonClient target; final String bloom; final String lock;
        RenamingRedisson(RedissonClient target, String bloom, String lock) { this.target = target; this.bloom = bloom; this.lock = lock; }
        RedissonClient proxy() {
            return (RedissonClient) java.lang.reflect.Proxy.newProxyInstance(
                    RedissonClient.class.getClassLoader(), new Class[]{RedissonClient.class}, this);
        }
        public Object invoke(Object p, java.lang.reflect.Method m, Object[] a) throws Throwable {
            if (m.getName().equals("getBloomFilter") && a != null && a.length == 1) return target.getBloomFilter(bloom);
            if (m.getName().equals("getLock") && a != null && a.length == 1) return target.getLock(lock);
            return m.invoke(target, a);
        }
    }

    /** 把 ready 标记重定向到随机 key */
    static class ReadyKeyRenamingTemplate extends StringRedisTemplate {
        final String ready;
        ReadyKeyRenamingTemplate(LettuceConnectionFactory f, String ready) { super(f); this.ready = ready; }
        private String map(Object k) { return SHOP_BLOOM_READY_KEY.equals(k) ? ready : (String) k; }
        @Override public Boolean hasKey(String key) { return super.hasKey(map(key)); }
        @Override public Boolean delete(String key) { return super.delete(map(key)); }
        @Override public org.springframework.data.redis.core.ValueOperations<String, String> opsForValue() {
            org.springframework.data.redis.core.ValueOperations<String, String> real = super.opsForValue();
            return (org.springframework.data.redis.core.ValueOperations<String, String>) java.lang.reflect.Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class[]{org.springframework.data.redis.core.ValueOperations.class},
                    (p, m, a) -> {
                        if (a != null && a.length > 0 && a[0] instanceof String) a[0] = map(a[0]);
                        return m.invoke(real, a);
                    });
        }
    }
}
