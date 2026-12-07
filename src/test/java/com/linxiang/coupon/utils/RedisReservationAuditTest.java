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

/** Dedicated test Redis only. No FLUSHDB; per-test keys never touch application data. */
@Tag("redis-audit")
@EnabledIfSystemProperty(named="audit.redis.port", matches="\\d+")
class RedisReservationAuditTest {
    LettuceConnectionFactory factory;
    StringRedisTemplate redis;
    String voucher, stock, users, orders, marker;
    List<String> keys;
    @BeforeEach void setup() {
        factory = new LettuceConnectionFactory("127.0.0.1", Integer.parseInt(System.getProperty("audit.redis.port")));
        factory.afterPropertiesSet(); redis = new StringRedisTemplate(factory);
        voucher = "audit-" + UUID.randomUUID();
        stock = "seckill:stock:" + voucher; users = "seckill:order:" + voucher;
        orders = "seckill:claim:order:" + voucher; marker = "audit:marker:" + voucher;
        keys = Arrays.asList(stock, users, orders, marker, "seckill:begin:"+voucher, "seckill:end:"+voucher);
    }
    @AfterEach void cleanup() { if(redis != null) redis.delete(keys); if(factory != null) factory.destroy(); }
    long script(String name, List<String> keys, String... args) {
        DefaultRedisScript<Long> s = new DefaultRedisScript<>();
        s.setLocation(new ClassPathResource(name)); s.setResultType(Long.class);
        return redis.execute(s, keys, (Object[]) args);
    }
    void reserve() {
        redis.opsForValue().set(stock,"4"); redis.opsForSet().add(users,"u1"); redis.opsForHash().put(orders,"u1","o1");
    }
    @Test void claimCannotStealAnotherOrderAndExactReplayWorks() {
        reserve();
        assertEquals(0, script("seckill-claim.lua", Collections.emptyList(), voucher,"u1","o1"));
        assertEquals(2, script("seckill-claim.lua", Collections.emptyList(), voucher,"u1","o2"));
        assertEquals("o1",redis.opsForHash().get(orders,"u1")); assertEquals("4",redis.opsForValue().get(stock));
    }
    @Test void releaseIsIdempotent() {
        reserve();
        assertEquals(1, script("release-claim.lua",keys.subList(0,4),"u1","o1"));
        assertEquals(0, script("release-claim.lua",keys.subList(0,4),"u1","o1"));
        assertEquals("5",redis.opsForValue().get(stock)); assertFalse(redis.opsForSet().isMember(users,"u1"));
        assertFalse(redis.opsForHash().hasKey(orders,"u1"));
    }
    @Test void anotherOrderCannotReleaseReservation() {
        reserve(); assertEquals(0,script("release-claim.lua",keys.subList(0,4),"u1","o2"));
        assertEquals("4",redis.opsForValue().get(stock)); assertFalse(redis.hasKey(marker));
    }
    @Test void missingStockDoesNotPartiallyRelease() {
        reserve(); redis.delete(stock);
        assertEquals(-1,script("release-claim.lua",keys.subList(0,4),"u1","o1"));
        assertTrue(redis.opsForSet().isMember(users,"u1")); assertFalse(redis.hasKey(marker));
    }
    @Test void compensationOnlyIncrementsOnce() {
        reserve();
        assertEquals(1,script("stock-compensate.lua",Arrays.asList(stock,marker),"1","604800"));
        assertEquals(0,script("stock-compensate.lua",Arrays.asList(stock,marker),"1","604800"));
        assertEquals("5",redis.opsForValue().get(stock));
    }
    @Test void compensationMarkerHasTtlAndMissingTtlWritesNothing() {
        reserve();
        assertEquals(-1,script("stock-compensate.lua",Arrays.asList(stock,marker),"1"));
        assertEquals("4",redis.opsForValue().get(stock)); assertFalse(redis.hasKey(marker));
        assertEquals(1,script("stock-compensate.lua",Arrays.asList(stock,marker),"1","604800"));
        long ttl = redis.getExpire(marker);
        assertTrue(ttl > 604000 && ttl <= 604800, "marker TTL " + ttl);
    }
    @Test void invalidStockDoesNotPoisonIdempotencyMarker() {
        redis.opsForValue().set(stock,"broken");
        assertEquals(-1,script("stock-compensate.lua",Arrays.asList(stock,marker),"1","604800"));
        assertFalse(redis.hasKey(marker));
        redis.opsForValue().set(stock,"4");
        assertEquals(1,script("stock-compensate.lua",Arrays.asList(stock,marker),"1","604800"));
        assertEquals("5",redis.opsForValue().get(stock));
    }
    @Test void missingStockCannotBecomeAnInventedInventoryOfOne() {
        assertEquals(-1,script("stock-compensate.lua",Arrays.asList(stock,marker),"1","604800"));
        assertFalse(redis.hasKey(stock)); assertFalse(redis.hasKey(marker));
    }
    @Test void twentyConcurrentReleasesOnlyCompensateOnce() throws Exception {
        reserve(); ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Callable<Long>> calls = new ArrayList<>();
            for(int i=0;i<20;i++) calls.add(() -> script("release-claim.lua",keys.subList(0,4),"u1","o1"));
            long sum=0; for(Future<Long> f: pool.invokeAll(calls,10,TimeUnit.SECONDS)) sum+=f.get();
            assertEquals(1,sum); assertEquals("5",redis.opsForValue().get(stock));
        } finally { pool.shutdownNow(); }
    }
    @Test void activeCampaignMissingStockStaysClosed() {
        assertEquals(-1,script("seckill-cache-repair.lua", Arrays.asList(stock,keys.get(4),keys.get(5)),"10","1","4102444800"));
        assertFalse(redis.hasKey(stock));
    }
    @Test void futureCampaignCanBeRepairedWithoutOverwritingExistingStock() {
        List<String> campaign = Arrays.asList(stock,keys.get(4),keys.get(5));
        assertEquals(1,script("seckill-cache-repair.lua", campaign,"10","4102444800","4102444900"));
        redis.opsForValue().set(stock,"7");
        assertEquals(0,script("seckill-cache-repair.lua", campaign,"10","4102444800","4102444900"));
        assertEquals("7",redis.opsForValue().get(stock));
    }
    @Test void invalidClaimSetDoesNotPartiallyIncrementStock() {
        reserve(); redis.delete(users); redis.opsForValue().set(users,"corrupt");
        assertEquals(-1,script("release-claim.lua",keys.subList(0,4),"u1","o1"));
        assertEquals("4",redis.opsForValue().get(stock)); assertFalse(redis.hasKey(marker));
    }
}
