package com.linxiang.coupon.config;

import com.linxiang.coupon.utils.LoginInterceptor;
import com.linxiang.coupon.utils.AdminInterceptor;
import com.linxiang.coupon.utils.RefreshTokenInterceptor;
import com.linxiang.coupon.utils.SlidingWindowInterceptor;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import javax.annotation.Resource;

@Configuration
public class MvcConfig implements WebMvcConfigurer {

    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private SlidingWindowInterceptor slidingWindowInterceptor;
    @Resource
    private AdminInterceptor adminInterceptor;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new RefreshTokenInterceptor(stringRedisTemplate)).addPathPatterns("/**").order(0);
        registry.addInterceptor(new LoginInterceptor())
                .addPathPatterns("/**").order(1);
        registry.addInterceptor(adminInterceptor).addPathPatterns("/**").order(2);
        registry.addInterceptor(slidingWindowInterceptor)
                .addPathPatterns("/voucher-order/seckill/**")
                .order(3);
    }
}
