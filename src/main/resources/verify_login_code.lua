-- 校验登录验证码，并在同一个脚本里原子地「消费」它
--   * 校验成功立即删除验证码：同一个验证码不能登录第二次，并发的两个请求也只有一个能成功
--   * 校验失败累加错误次数：达到上限就作废验证码，防止 6 位数字被穷举
--
-- KEYS[1] = 验证码 key；KEYS[2] = 错误次数 key
-- ARGV[1] = 用户提交的验证码；ARGV[2] = 允许的最大错误次数
-- 返回：1 正确（验证码和错误计数一起删除）
--       0 错误（还有剩余次数）
--      -1 验证码不存在或已过期
--      -2 错误次数用尽（验证码已作废，需要重新获取）
local code = redis.call('GET', KEYS[1])
if not code then
    return -1
end

if code == ARGV[1] then
    redis.call('DEL', KEYS[1], KEYS[2])
    return 1
end

local fails = redis.call('INCR', KEYS[2])
if fails == 1 then
    -- 错误计数和验证码同生共死：验证码过期后计数也随之过期
    local ttl = redis.call('PTTL', KEYS[1])
    if ttl <= 0 then
        ttl = 120000
    end
    redis.call('PEXPIRE', KEYS[2], ttl)
end

if fails >= tonumber(ARGV[2]) then
    redis.call('DEL', KEYS[1], KEYS[2])
    return -2
end
return 0
