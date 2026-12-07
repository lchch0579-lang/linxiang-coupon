package com.linxiang.coupon.utils;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.util.Arrays;

/** Management writes are disabled unless a server-side operator allowlist is configured. */
@Component
public class AdminInterceptor implements HandlerInterceptor {
    @Value("${security.admin-user-ids:}")
    private String adminUserIds = "";

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (!(handler instanceof HandlerMethod)
                || !((HandlerMethod) handler).hasMethodAnnotation(AdminOnly.class)) return true;
        if (UserHolder.getUser() == null) { response.setStatus(401); return false; }
        String id = String.valueOf(UserHolder.getUser().getId());
        if (Arrays.stream(adminUserIds.split(",")).map(String::trim).anyMatch(id::equals)) return true;
        response.setStatus(403);
        return false;
    }
}
