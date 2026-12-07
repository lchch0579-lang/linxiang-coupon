package com.linxiang.coupon.utils;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.*;
import java.util.concurrent.TimeUnit;

import static com.linxiang.coupon.utils.RedisConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * 真 Redis 上验证：登录原子写入、续期阈值、续期不会复活已删除的 token。
 * 只操作随机 key，不 FLUSHDB；没有 -Daudit.redis.port 时整组跳过。
 */
@Tag("redis-audit")
@EnabledIfSystemProperty(named = "audit.redis.port", matches = "\\d+")
class LoginTokenRedisAuditTest {

    LettuceConnectionFactory factory;
    StringRedisTemplate redis;
    String token;
    String key;

    @BeforeEach
    void setup() {
        factory = new LettuceConnectionFactory("127.0.0.1", Integer.parseInt(System.getProperty("audit.redis.port")));
        factory.afterPropertiesSet();
        redis = new StringRedisTemplate(factory);
        token = "audit-" + UUID.randomUUID();
        key = LOGIN_USER_KEY + token;
    }

    @AfterEach
    void cleanup() {
        redis.delete(key);
        UserHolder.removeUser();
        factory.destroy();
    }

    private Map<String, Object> user() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", "42");
        m.put("nickName", "audit");
        m.put("icon", "");
        return m;
    }

    private void hit() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader("authorization", token);
        new RefreshTokenInterceptor(redis).preHandle(req, new MockHttpServletResponse(), new Object());
    }

    @Test
    void loginWritesFieldsTimestampAndTtlInOneScript() {
        long before = System.currentTimeMillis();
        Long expireAt = LoginTokens.write(redis, token, user());
        Map<Object, Object> hash = redis.opsForHash().entries(key);
        assertEquals("42", hash.get("id"));
        assertEquals("audit", hash.get("nickName"));
        assertEquals("", hash.get("icon"));
        assertEquals(String.valueOf(expireAt), hash.get(LOGIN_USER_EXPIRE_AT_FIELD));
        long ttl = redis.getExpire(key, TimeUnit.MILLISECONDS);
        assertTrue(ttl > LoginTokens.TTL_MS - 5_000 && ttl <= LoginTokens.TTL_MS, "TTL " + ttl);
        // 时间戳按 Redis TIME 算，与本机时钟相差应在几秒内（同一台机器上的容器）
        assertTrue(Math.abs(expireAt - (before + LoginTokens.TTL_MS)) < 5_000, "expireAt " + expireAt);
    }

    @Test
    void freshTokenIsNotRenewedButHalfExpiredOneIs() throws Exception {
        LoginTokens.write(redis, token, user());
        // 人为把 TTL 缩到 100 秒，时间戳字段仍是“刚登录”：拦截器只看字段，应当不续期
        redis.expire(key, 100, TimeUnit.SECONDS);
        hit();
        assertEquals(42L, UserHolder.getUser().getId());
        assertTrue(redis.getExpire(key) <= 100, "剩余超过一半，不应该续期");

        // 把字段改成“只剩 10 分钟”：不足一半，应该续回 30 分钟并刷新字段
        long tenMinutesLeft = System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(10);
        redis.opsForHash().put(key, LOGIN_USER_EXPIRE_AT_FIELD, String.valueOf(tenMinutesLeft));
        hit();
        assertTrue(redis.getExpire(key) > 1790, "应续期到 30 分钟");
        long newExpireAt = Long.parseLong((String) redis.opsForHash().get(key, LOGIN_USER_EXPIRE_AT_FIELD));
        assertTrue(newExpireAt > tenMinutesLeft + TimeUnit.MINUTES.toMillis(19));
    }

    @Test
    void renewalDoesNotResurrectLoggedOutToken() {
        LoginTokens.write(redis, token, user());
        redis.delete(key);   // 登出 / 刚好过期
        assertEquals(0L, LoginTokens.renew(redis, token));
        assertFalse(redis.hasKey(key), "续期不能新建一个只有时间戳、没有用户的 hash");
    }

    @Test
    void legacyTokenGetsTimestampOnFirstRequest() throws Exception {
        redis.opsForHash().put(key, "id", "42");
        redis.expire(key, 60, TimeUnit.SECONDS);
        hit();
        assertNotNull(redis.opsForHash().get(key, LOGIN_USER_EXPIRE_AT_FIELD));
        assertTrue(redis.getExpire(key) > 1790);
    }
}
