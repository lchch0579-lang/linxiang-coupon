-- 滑动窗口限流：ZSET 存请求时间戳，窗口外淘汰后计数
-- 时间取 Redis TIME（毫秒）：多台应用服务器时钟有偏差时，仍然按同一个时钟判断窗口。
-- 以前用应用传入的本机时间，A 机器快 1 秒就会把 B 机器刚写入的记录当成过期删掉。
-- KEYS[1] = rate:sw:{biz}:{userId}
-- ARGV[1] = windowMs
-- ARGV[2] = maxRequests
-- ARGV[3] = member（唯一请求标识）
-- 返回：1 放行；0 限流
local key = KEYS[1]
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local window = tonumber(ARGV[1])
local maxReq = tonumber(ARGV[2])
local member = ARGV[3]
local minScore = now - window

redis.call('ZREMRANGEBYSCORE', key, 0, minScore)
local count = redis.call('ZCARD', key)
if count >= maxReq then
    return 0
end
redis.call('ZADD', key, now, member)
redis.call('PEXPIRE', key, window)
return 1
