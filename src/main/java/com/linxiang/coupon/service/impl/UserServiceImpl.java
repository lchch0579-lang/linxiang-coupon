package com.linxiang.coupon.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.bean.copier.CopyOptions;
import cn.hutool.core.lang.UUID;
import cn.hutool.core.util.RandomUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.linxiang.coupon.dto.LoginFormDTO;
import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.dto.UserDTO;
import com.linxiang.coupon.entity.User;
import com.linxiang.coupon.mapper.UserMapper;
import com.linxiang.coupon.service.IUserService;
import cn.hutool.core.util.StrUtil;
import com.linxiang.coupon.utils.LoginTokens;
import com.linxiang.coupon.utils.RegexUtils;
import com.linxiang.coupon.utils.SmsCodeRateLimiter;
import com.linxiang.coupon.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.BitFieldSubCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import javax.servlet.http.HttpSession;
import java.security.SecureRandom;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.linxiang.coupon.utils.RedisConstants.*;
import static com.linxiang.coupon.utils.SystemConstants.USER_NICK_NAME_PREFIX;

/**
 * <p>
 * 服务实现类
 * </p>
 */
@Slf4j
@Service
public class UserServiceImpl extends ServiceImpl<UserMapper, User> implements IUserService {

    private static final DefaultRedisScript<Long> VERIFY_CODE_SCRIPT;

    static {
        VERIFY_CODE_SCRIPT = new DefaultRedisScript<>();
        VERIFY_CODE_SCRIPT.setLocation(new ClassPathResource("verify_login_code.lua"));
        VERIFY_CODE_SCRIPT.setResultType(Long.class);
    }

    /** 验证码是安全凭证，用 SecureRandom 生成，不用普通伪随机数 */
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private SmsCodeRateLimiter smsCodeRateLimiter;

    @Override
    public Result sendCode(String phone, HttpSession session) {
        // 1.校验手机号
        if (RegexUtils.isPhoneInvalid(phone)) {
            // 2.如果不符合，返回错误信息
            return Result.fail("手机号格式错误！");
        }
        // 3.两级限流：一级 60 秒 1 条，二级 24 小时 10 条（同一手机号）
        switch (smsCodeRateLimiter.tryAcquire(phone)) {
            case SHORT_WINDOW_LIMITED:
                return Result.fail("发送太频繁，请 60 秒后再试");
            case LONG_WINDOW_LIMITED:
                return Result.fail("今日验证码发送次数已达上限");
            case UNAVAILABLE:
                return Result.fail("系统繁忙，请稍后再试");
            default:
                break;
        }
        // 4.生成验证码
        String code = String.format("%06d", SECURE_RANDOM.nextInt(1_000_000));

        // 5.保存验证码到 Redis；新验证码下发后，旧验证码的错误计数清零
        stringRedisTemplate.opsForValue().set(LOGIN_CODE_KEY + phone, code, LOGIN_CODE_TTL, TimeUnit.MINUTES);
        stringRedisTemplate.delete(LOGIN_CODE_FAIL_KEY + phone);

        // 6.发送验证码（本地环境不真实发短信，看控制台/日志拿验证码；生产环境日志里不能打印验证码）
        log.info("发送短信验证码成功，验证码：{}", code);
        return Result.ok();
    }

    @Override
    public Result login(LoginFormDTO loginForm, HttpSession session) {
        // 1.校验手机号
        String phone = loginForm.getPhone();
        if (RegexUtils.isPhoneInvalid(phone)) {
            // 2.如果不符合，返回错误信息
            return Result.fail("手机号格式错误！");
        }
        String code = loginForm.getCode();
        if (StrUtil.isBlank(code)) {
            return Result.fail("验证码不能为空");
        }
        // 3.校验并原子消费验证码：成功即删除（不能重复使用），错 5 次作废（防穷举）
        Long verify = stringRedisTemplate.execute(
                VERIFY_CODE_SCRIPT,
                Arrays.asList(LOGIN_CODE_KEY + phone, LOGIN_CODE_FAIL_KEY + phone),
                code, String.valueOf(LOGIN_CODE_MAX_FAILS));
        if (verify == null || verify != 1L) {
            if (verify != null && verify == -1L) {
                return Result.fail("验证码不存在或已过期，请重新获取");
            }
            if (verify != null && verify == -2L) {
                return Result.fail("验证码错误次数过多，请重新获取");
            }
            return Result.fail("验证码错误");
        }

        // 4.一致，根据手机号查询用户 select * from tb_user where phone = ?
        User user = query().eq("phone", phone).one();

        // 5.判断用户是否存在
        if (user == null) {
            // 6.不存在，创建新用户并保存
            user = createUserWithPhone(phone);
        }

        // 7.保存用户信息到 redis中
        // 7.1.随机生成token，作为登录令牌
        String token = UUID.randomUUID().toString(true);
        // 7.2.将User对象转为HashMap存储
        UserDTO userDTO = BeanUtil.copyProperties(user, UserDTO.class);
        Map<String, Object> userMap = BeanUtil.beanToMap(userDTO, new HashMap<>(),
                CopyOptions.create()
                        .setIgnoreNullValue(true)
                        .setFieldValueEditor((fieldName, fieldValue) -> fieldValue.toString()));
        // 7.3.存储 + 设置有效期：一条 Lua 原子完成（HSET 字段 + 过期时间戳 + PEXPIRE）。
        // 以前 putAll 和 expire 是两条命令，中间崩溃会留下永不过期的 token。
        LoginTokens.write(stringRedisTemplate, token, userMap);

        // 8.返回token
        return Result.ok(token);
    }

    @Override
    public Result logout(String token) {
        // 服务端 token 方案的优势：删掉 Redis 里的登录态，这个 token 立即失效（JWT 做不到这一点）
        if (StrUtil.isNotBlank(token)) {
            stringRedisTemplate.delete(LOGIN_USER_KEY + token);
        }
        UserHolder.removeUser();
        return Result.ok();
    }

    @Override
    public Result sign() {
        // 1.获取当前登录用户
        Long userId = UserHolder.getUser().getId();
        // 2.获取日期
        LocalDateTime now = LocalDateTime.now();
        // 3.拼接key
        String keySuffix = now.format(DateTimeFormatter.ofPattern(":yyyyMM"));
        String key = USER_SIGN_KEY + userId + keySuffix;
        // 4.获取今天是本月的第几天
        int dayOfMonth = now.getDayOfMonth();
        // 5.写入Redis SETBIT key offset 1
        stringRedisTemplate.opsForValue().setBit(key, dayOfMonth - 1, true);
        return Result.ok();
    }

    @Override
    public Result signCount() {
        // 1.获取当前登录用户
        Long userId = UserHolder.getUser().getId();
        // 2.获取日期
        LocalDateTime now = LocalDateTime.now();
        // 3.拼接key
        String keySuffix = now.format(DateTimeFormatter.ofPattern(":yyyyMM"));
        String key = USER_SIGN_KEY + userId + keySuffix;
        // 4.获取今天是本月的第几天
        int dayOfMonth = now.getDayOfMonth();
        // 5.获取本月截止今天为止的所有的签到记录，返回的是一个十进制的数字 BITFIELD sign:5:202203 GET u14 0
        List<Long> result = stringRedisTemplate.opsForValue().bitField(
                key,
                BitFieldSubCommands.create()
                        .get(BitFieldSubCommands.BitFieldType.unsigned(dayOfMonth)).valueAt(0)
        );
        if (result == null || result.isEmpty()) {
            // 没有任何签到结果
            return Result.ok(0);
        }
        Long num = result.get(0);
        if (num == null || num == 0) {
            return Result.ok(0);
        }
        // 6.循环遍历
        int count = 0;
        while (true) {
            // 6.1.让这个数字与1做与运算，得到数字的最后一个bit位  // 判断这个bit位是否为0
            if ((num & 1) == 0) {
                // 如果为0，说明未签到，结束
                break;
            }else {
                // 如果不为0，说明已签到，计数器+1
                count++;
            }
            // 把数字右移一位，抛弃最后一个bit位，继续下一个bit位
            num >>>= 1;
        }
        return Result.ok(count);
    }

    private User createUserWithPhone(String phone) {
        // 1.创建用户
        User user = new User();
        user.setPhone(phone);
        user.setNickName(USER_NICK_NAME_PREFIX + RandomUtil.randomString(10));
        // 2.保存用户
        save(user);
        return user;
    }
}
