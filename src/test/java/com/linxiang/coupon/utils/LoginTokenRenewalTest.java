package com.linxiang.coupon.utils;

import com.linxiang.coupon.dto.UserDTO;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.linxiang.coupon.utils.RedisConstants.LOGIN_USER_EXPIRE_AT_FIELD;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** token 续期：剩余有效期不足一半才续，且续期只用一条脚本；大多数请求只有 HGETALL。 */
class LoginTokenRenewalTest {

    private static final long TTL = TimeUnit.MINUTES.toMillis(30);
    private StringRedisTemplate redis;
    private HashOperations<String, Object, Object> hashes;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        hashes = mock(HashOperations.class);
        when(redis.opsForHash()).thenReturn(hashes);
    }

    @AfterEach
    void cleanup() {
        UserHolder.removeUser();
    }

    @Test
    void renewalThreshold() {
        long now = 1_000_000_000L;
        assertFalse(LoginTokens.needsRenewal(String.valueOf(now + TTL), now, TTL), "刚登录/刚续期");
        assertFalse(LoginTokens.needsRenewal(String.valueOf(now + TTL / 2), now, TTL), "正好剩一半：还不续");
        assertTrue(LoginTokens.needsRenewal(String.valueOf(now + TTL / 2 - 1), now, TTL), "不足一半：续");
        assertTrue(LoginTokens.needsRenewal(String.valueOf(now - 1), now, TTL), "时间戳已过（时钟偏差）：续");
        assertTrue(LoginTokens.needsRenewal(null, now, TTL), "升级前的老 token 没有字段：续，并补上字段");
        assertTrue(LoginTokens.needsRenewal("garbage", now, TTL));
    }

    private boolean request(Map<Object, Object> hash) throws Exception {
        when(hashes.entries("login:token:t1")).thenReturn(hash);
        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader("authorization", "t1");
        return new RefreshTokenInterceptor(redis).preHandle(req, new MockHttpServletResponse(), new Object());
    }

    private static Map<Object, Object> hash(Object expireAt) {
        Map<Object, Object> m = new HashMap<>();
        m.put("id", "42");
        m.put("nickName", "n");
        if (expireAt != null) m.put(LOGIN_USER_EXPIRE_AT_FIELD, expireAt.toString());
        return m;
    }

    @Test
    void freshTokenCostsOnlyOneHgetall() throws Exception {
        assertTrue(request(hash(System.currentTimeMillis() + TTL - 1000)));
        UserDTO user = UserHolder.getUser();
        assertEquals(42L, user.getId());
        verify(redis, never()).expire(anyString(), anyLong(), any());
        verify(redis, never()).execute(any(), anyList(), any(), any());
    }

    @Test
    void tokenPastHalfLifeIsRenewedWithOneScriptCall() throws Exception {
        request(hash(System.currentTimeMillis() + TTL / 2 - 60_000));
        verify(redis, times(1)).execute(any(), eq(java.util.Collections.singletonList("login:token:t1")),
                eq(String.valueOf(TTL)), eq(LOGIN_USER_EXPIRE_AT_FIELD));
        verify(redis, never()).expire(anyString(), anyLong(), any());
        assertEquals(42L, UserHolder.getUser().getId());
    }

    @Test
    void legacyTokenWithoutTimestampIsRenewed() throws Exception {
        request(hash(null));
        verify(redis, times(1)).execute(any(), anyList(), any(), any());
        assertNotNull(UserHolder.getUser());
    }

    @Test
    void hashWithoutUserIdIsNotALogin() throws Exception {
        Map<Object, Object> broken = new HashMap<>();
        broken.put(LOGIN_USER_EXPIRE_AT_FIELD, String.valueOf(System.currentTimeMillis() + TTL));
        request(broken);
        assertNull(UserHolder.getUser());
    }
}
