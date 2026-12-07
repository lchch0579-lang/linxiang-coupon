package com.linxiang.coupon.utils;

import com.linxiang.coupon.dto.UserDTO;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RequestIdentityAuditTest {
    @AfterEach void cleanup() { UserHolder.removeUser(); }
    @Test void anonymousRequestCannotReusePreviousThreadIdentity() throws Exception {
        UserDTO previous = new UserDTO(); previous.setId(99L); UserHolder.saveUser(previous);
        new RefreshTokenInterceptor(mock(StringRedisTemplate.class)).preHandle(
                new MockHttpServletRequest(),new MockHttpServletResponse(),new Object());
        assertNull(UserHolder.getUser());
    }
    @Test void redisRefreshFailureDoesNotPublishIdentity() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        HashOperations<String,Object,Object> hashes = mock(HashOperations.class);
        when(redis.opsForHash()).thenReturn(hashes);
        when(hashes.entries(anyString())).thenReturn(Collections.<Object,Object>singletonMap("id","99"));
        // 老 token 没有过期时间戳字段 → 需要续期；续期脚本失败时不能发布身份
        when(redis.execute(any(),anyList(),any(),any())).thenThrow(new IllegalStateException("offline"));
        MockHttpServletRequest request = new MockHttpServletRequest(); request.addHeader("authorization","test-token");
        assertThrows(IllegalStateException.class,() -> new RefreshTokenInterceptor(redis).preHandle(
                request,new MockHttpServletResponse(),new Object()));
        assertNull(UserHolder.getUser());
    }
}
