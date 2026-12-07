-- 短信验证码两级限流（同一手机号）：ZSET 滑动窗口
--   一级：短窗口（默认 60 秒最多 1 条），挡住连点和脚本连发
--   二级：长窗口（默认 24 小时最多 10 条），挡住慢速持续刷单个号码
-- 两级必须在同一个脚本里原子判断：只有两级都放行才各记一次。
-- 如果分两次调用，被一级拒绝的请求也会占掉二级的日额度。
-- 时间取 Redis TIME，多实例部署时不受各台机器时钟偏差影响。
--
-- KEYS[1] = 一级窗口 ZSET；KEYS[2] = 二级窗口 ZSET
-- ARGV[1] = 一级窗口毫秒；ARGV[2] = 一级上限
-- ARGV[3] = 二级窗口毫秒；ARGV[4] = 二级上限
-- ARGV[5] = 本次请求唯一标识（ZSET member）
-- 返回：1 放行；-1 一级限流；-2 二级限流
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local shortWindow = tonumber(ARGV[1])
local shortMax = tonumber(ARGV[2])
local longWindow = tonumber(ARGV[3])
local longMax = tonumber(ARGV[4])

redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - shortWindow)
redis.call('ZREMRANGEBYSCORE', KEYS[2], 0, now - longWindow)

if redis.call('ZCARD', KEYS[1]) >= shortMax then
    return -1
end
if redis.call('ZCARD', KEYS[2]) >= longMax then
    return -2
end

redis.call('ZADD', KEYS[1], now, ARGV[5])
redis.call('ZADD', KEYS[2], now, ARGV[5])
redis.call('PEXPIRE', KEYS[1], shortWindow)
redis.call('PEXPIRE', KEYS[2], longWindow)
return 1
