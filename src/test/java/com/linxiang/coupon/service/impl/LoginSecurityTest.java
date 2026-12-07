package com.linxiang.coupon.service.impl;

import com.linxiang.coupon.dto.LoginFormDTO;
import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.entity.User;
import com.linxiang.coupon.mapper.UserMapper;
import org.mockito.invocation.Invocation;
import com.linxiang.coupon.utils.SmsCodeRateLimiter;
import com.linxiang.coupon.utils.SmsCodeRateLimiter.Decision;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.linxiang.coupon.utils.RedisConstants.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** 登录安全：验证码两级限流、防爆破、登出。Lua 脚本本身的行为见 InterviewGapsRedisAuditTest（真 Redis）。 */
class LoginSecurityTest {

    private static final String PHONE = "13800138000";

    private UserServiceImpl service;
    private StringRedisTemplate redis;
    private ValueOperations<String, String> values;
    private SmsCodeRateLimiter limiter;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        service = new UserServiceImpl();
        redis = mock(StringRedisTemplate.class);
        values = mock(ValueOperations.class);
        limiter = mock(SmsCodeRateLimiter.class);
        when(redis.opsForValue()).thenReturn(values);
        ReflectionTestUtils.setField(service, "stringRedisTemplate", redis);
        ReflectionTestUtils.setField(service, "smsCodeRateLimiter", limiter);
    }

    @Test
    void sendCodeStoresSixDigitCodeAndResetsFailCounterWhenAllowed() {
        when(limiter.tryAcquire(PHONE)).thenReturn(Decision.ALLOWED);

        assertTrue(service.sendCode(PHONE, null).getSuccess());

        verify(values).set(eq(LOGIN_CODE_KEY + PHONE), matches("\\d{6}"), eq(LOGIN_CODE_TTL), eq(TimeUnit.MINUTES));
        verify(redis).delete(LOGIN_CODE_FAIL_KEY + PHONE);
    }

    @Test
    void sendCodeDoesNotIssueCodeWhenRateLimited() {
        for (Decision d : new Decision[]{Decision.SHORT_WINDOW_LIMITED, Decision.LONG_WINDOW_LIMITED, Decision.UNAVAILABLE}) {
            when(limiter.tryAcquire(PHONE)).thenReturn(d);
            Result r = service.sendCode(PHONE, null);
            assertFalse(r.getSuccess(), d.name());
        }
        verify(values, never()).set(anyString(), anyString(), anyLong(), any());
    }

    @Test
    void invalidPhoneIsRejectedBeforeConsumingRateLimit() {
        assertFalse(service.sendCode("123", null).getSuccess());
        verify(limiter, never()).tryAcquire(anyString());
    }

    @Test
    void loginMapsVerifyScriptResults() {
        assertEquals("验证码错误", login(0L).getErrorMsg());
        assertEquals("验证码不存在或已过期，请重新获取", login(-1L).getErrorMsg());
        assertEquals("验证码错误次数过多，请重新获取", login(-2L).getErrorMsg());
        assertEquals("验证码错误", login(null).getErrorMsg());
    }

    @Test
    void blankCodeIsRejectedWithoutCountingAsAFailedAttempt() {
        LoginFormDTO form = new LoginFormDTO();
        form.setPhone(PHONE);
        form.setCode(" ");
        assertFalse(service.login(form, null).getSuccess());
        verify(redis, never()).execute(any(), anyList(), any(), any());
    }

    @Test
    void successfulLoginWritesTokenWithOneAtomicScriptCall() {
        UserMapper userMapper = mock(UserMapper.class);
        User user = new User();
        user.setId(42L);
        user.setNickName("n");
        user.setIcon("");
        when(userMapper.selectOne(any())).thenReturn(user);
        ReflectionTestUtils.setField(service, "baseMapper", userMapper);

        Result r = login(1L);

        assertTrue(r.getSuccess());
        String token = (String) r.getData();
        // 只有一次针对 token key 的脚本调用；不再有 putAll + expire 两条命令
        List<Invocation> tokenWrites = mockingDetails(redis).getInvocations().stream()
                .filter(i -> i.getMethod().getName().equals("execute") && i.getArguments().length > 2)
                .filter(i -> i.getArguments()[1].equals(java.util.Collections.singletonList(LOGIN_USER_KEY + token)))
                .collect(Collectors.toList());
        assertEquals(1, tokenWrites.size());
        Object[] raw = tokenWrites.get(0).getRawArguments();
        List<Object> args = Arrays.asList((Object[]) raw[2]);
        assertEquals(String.valueOf(TimeUnit.MINUTES.toMillis(LOGIN_USER_TTL)), args.get(0));
        assertEquals(LOGIN_USER_EXPIRE_AT_FIELD, args.get(1));
        assertTrue(args.containsAll(Arrays.asList("id", "42", "nickName", "n")), args.toString());
        verify(redis, never()).opsForHash();
        verify(redis, never()).expire(anyString(), anyLong(), any());
    }

    @Test
    void logoutDeletesServerSideTokenSoItStopsWorkingImmediately() {
        assertTrue(service.logout("tok-1").getSuccess());
        verify(redis).delete(LOGIN_USER_KEY + "tok-1");
    }

    @Test
    void logoutWithoutTokenIsHarmless() {
        assertTrue(service.logout(null).getSuccess());
        verify(redis, never()).delete(anyString());
    }

    private Result login(Long scriptResult) {
        when(redis.execute(any(), anyList(), any(), any())).thenReturn(scriptResult);
        LoginFormDTO form = new LoginFormDTO();
        form.setPhone(PHONE);
        form.setCode("123456");
        return service.login(form, null);
    }
}
