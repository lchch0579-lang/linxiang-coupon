package com.linxiang.coupon.utils;

import org.springframework.web.servlet.HandlerInterceptor;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.springframework.util.AntPathMatcher;

public class LoginInterceptor implements HandlerInterceptor {

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        String path = request.getServletPath();
        if (path == null || path.isEmpty()) path = request.getRequestURI().substring(request.getContextPath().length());
        String method = request.getMethod();
        if ("OPTIONS".equals(method)) return true;
        if ("POST".equals(method) && ("/user/code".equals(path) || "/user/login".equals(path))) return true;
        if ("GET".equals(method) || "HEAD".equals(method)) {
            AntPathMatcher matcher = new AntPathMatcher();
            if (!path.startsWith("/shop/benchmark/") && (
                    matcher.match("/shop/**", path) || matcher.match("/shop-type/**", path)
                    || matcher.match("/voucher/list/*", path) || "/blog/hot".equals(path))) return true;
        }
        // 1.判断是否需要拦截（ThreadLocal中是否有用户）
        if (UserHolder.getUser() == null) {
            // 没有，需要拦截，设置状态码
            response.setStatus(401);
            // 拦截
            return false;
        }
        // 有用户，则放行
        return true;
    }
}
