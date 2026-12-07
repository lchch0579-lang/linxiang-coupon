package com.linxiang.coupon.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.linxiang.coupon.dto.LoginFormDTO;
import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.entity.User;

import javax.servlet.http.HttpSession;

/**
 * <p>
 *  服务类
 * </p>
 */
public interface IUserService extends IService<User> {

    Result sendCode(String phone, HttpSession session);

    Result login(LoginFormDTO loginForm, HttpSession session);

    Result logout(String token);

    Result sign();

    Result signCount();

}
