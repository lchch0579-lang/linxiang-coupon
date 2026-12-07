package com.linxiang.coupon.utils;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.linxiang.coupon.utils.RedisConstants.*;

/**
 * 登录 token 的 Redis 读写规则（登录写入、拦截器续期共用）。
 * <p>
 * hash 结构：login:token:{token} = {id, nickName, icon, tokenExpireAt}，key TTL 30 分钟。
 * tokenExpireAt 是 key 的过期时间戳（毫秒，按 Redis TIME 算），和 TTL 一起写、一起续。
 */
public final class LoginTokens {

    private LoginTokens() {
    }

    public static final long TTL_MS = TimeUnit.MINUTES.toMillis(LOGIN_USER_TTL);

    private static final DefaultRedisScript<Long> WRITE_SCRIPT = script("login_token_write.lua");
    private static final DefaultRedisScript<Long> RENEW_SCRIPT = script("login_token_renew.lua");

    private static DefaultRedisScript<Long> script(String name) {
        DefaultRedisScript<Long> s = new DefaultRedisScript<>();
        s.setLocation(new ClassPathResource(name));
        s.setResultType(Long.class);
        return s;
    }

    /**
     * 剩余有效期不足一半才续期。缺字段/格式不对（升级前登录的老 token）一律续期，
     * 续期脚本会把字段补上，下一次请求就走“不续期”的快路径。
     * <p>
     * 这里用应用机器时钟和 Redis 时钟写的时间戳比较：多台机器有几秒偏差只会让续期早一点或晚一点，
     * 和 15 分钟的阈值相比可以忽略；前提是机器做了 NTP 同步。
     */
    public static boolean needsRenewal(Object expireAtField, long nowMs, long ttlMs) {
        if (expireAtField == null) {
            return true;
        }
        long expireAt;
        try {
            expireAt = Long.parseLong(expireAtField.toString());
        } catch (NumberFormatException e) {
            return true;
        }
        return expireAt - nowMs < ttlMs / 2;
    }

    /** 登录：一条 Lua 原子写入用户字段 + 过期时间戳 + TTL，返回过期时间戳。 */
    public static Long write(StringRedisTemplate redis, String token, Map<String, Object> fields) {
        List<Object> args = new ArrayList<>(2 + fields.size() * 2);
        args.add(String.valueOf(TTL_MS));
        args.add(LOGIN_USER_EXPIRE_AT_FIELD);
        for (Map.Entry<String, Object> e : fields.entrySet()) {
            if (LOGIN_USER_EXPIRE_AT_FIELD.equals(e.getKey()) || e.getValue() == null) {
                continue;
            }
            args.add(e.getKey());
            args.add(e.getValue().toString());
        }
        return redis.execute(WRITE_SCRIPT, Collections.singletonList(LOGIN_USER_KEY + token), args.toArray());
    }

    /** 续期：key 已不存在（过期/登出）时什么都不写，返回 0。 */
    public static Long renew(StringRedisTemplate redis, String token) {
        return redis.execute(RENEW_SCRIPT, Collections.singletonList(LOGIN_USER_KEY + token),
                String.valueOf(TTL_MS), LOGIN_USER_EXPIRE_AT_FIELD);
    }
}
