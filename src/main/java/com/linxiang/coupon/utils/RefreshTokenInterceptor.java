package com.linxiang.coupon.utils;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import com.linxiang.coupon.dto.UserDTO;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.servlet.HandlerInterceptor;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.util.Map;

import static com.linxiang.coupon.utils.RedisConstants.LOGIN_USER_EXPIRE_AT_FIELD;
import static com.linxiang.coupon.utils.RedisConstants.LOGIN_USER_KEY;

public class RefreshTokenInterceptor implements HandlerInterceptor {

    private StringRedisTemplate stringRedisTemplate;

    public RefreshTokenInterceptor(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        UserHolder.removeUser();
        // 1.获取请求头中的token
        String token = request.getHeader("authorization");
        if (StrUtil.isBlank(token)) {
            return true;
        }
        // 2.基于TOKEN获取redis中的用户（HGETALL 同时带回过期时间戳字段）
        String key  = LOGIN_USER_KEY + token;
        Map<Object, Object> userMap = stringRedisTemplate.opsForHash().entries(key);
        // 3.判断用户是否存在
        if (userMap.isEmpty()) {
            return true;
        }
        Object expireAt = userMap.remove(LOGIN_USER_EXPIRE_AT_FIELD);
        // 5.将查询到的hash数据转为UserDTO
        UserDTO userDTO = BeanUtil.fillBeanWithMap(userMap, new UserDTO(), false);
        if (userDTO.getId() == null) {
            // 残缺的 hash 不能当成登录态
            return true;
        }
        // 7.剩余有效期不足一半才续期（一条 Lua：HSET 时间戳 + PEXPIRE）。
        //   以前每个请求都 EXPIRE，现在 30 分钟的 token 每 15 分钟最多续一次，
        //   代价是“闲置 30 分钟失效”变成“最后一次续期后 30 分钟失效”，即闲置 15~30 分钟失效。
        if (LoginTokens.needsRenewal(expireAt, System.currentTimeMillis(), LoginTokens.TTL_MS)) {
            LoginTokens.renew(stringRedisTemplate, token);
        }
        // Only publish request identity after all fallible Redis operations succeed.
        UserHolder.saveUser(userDTO);
        // 8.放行
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) throws Exception {
        // 移除用户
        UserHolder.removeUser();
    }
}
