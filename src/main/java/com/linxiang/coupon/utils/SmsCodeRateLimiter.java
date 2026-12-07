package com.linxiang.coupon.utils;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.util.Arrays;
import java.util.UUID;

import static com.linxiang.coupon.utils.RedisConstants.SMS_RATE_LONG_KEY;
import static com.linxiang.coupon.utils.RedisConstants.SMS_RATE_SHORT_KEY;

/**
 * 短信验证码两级限流：一级短窗口防连发，二级长窗口防慢速刷量。
 * 两级判断在同一个 Lua 脚本里完成，见 sms_code_rate_limit.lua。
 */
@Component
public class SmsCodeRateLimiter {

    public enum Decision {
        ALLOWED,
        /** 一级：短时间内重复发送 */
        SHORT_WINDOW_LIMITED,
        /** 二级：当天发送次数用完 */
        LONG_WINDOW_LIMITED,
        /** Redis 不可用。短信有真实成本，这里选择拒绝（fail-closed） */
        UNAVAILABLE
    }

    private static final DefaultRedisScript<Long> SCRIPT;

    static {
        SCRIPT = new DefaultRedisScript<>();
        SCRIPT.setLocation(new ClassPathResource("sms_code_rate_limit.lua"));
        SCRIPT.setResultType(Long.class);
    }

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Value("${sms.rate-limit.short-window-ms:60000}")
    private long shortWindowMs = 60_000L;
    @Value("${sms.rate-limit.short-max:1}")
    private int shortMax = 1;
    @Value("${sms.rate-limit.long-window-ms:86400000}")
    private long longWindowMs = 86_400_000L;
    @Value("${sms.rate-limit.long-max:10}")
    private int longMax = 10;

    public Decision tryAcquire(String phone) {
        String tag = "{" + phone + "}";
        Long r;
        try {
            r = stringRedisTemplate.execute(
                    SCRIPT,
                    Arrays.asList(SMS_RATE_SHORT_KEY + tag, SMS_RATE_LONG_KEY + tag),
                    String.valueOf(shortWindowMs), String.valueOf(shortMax),
                    String.valueOf(longWindowMs), String.valueOf(longMax),
                    UUID.randomUUID().toString());
        } catch (RuntimeException e) {
            return Decision.UNAVAILABLE;
        }
        if (r == null) {
            return Decision.UNAVAILABLE;
        }
        if (r == 1L) {
            return Decision.ALLOWED;
        }
        return r == -1L ? Decision.SHORT_WINDOW_LIMITED : Decision.LONG_WINDOW_LIMITED;
    }
}
