-- token 续期：只在剩余有效期不足一半时由拦截器调用（大多数请求只有一次 HGETALL）。
-- KEYS[1] = login:token:{token}；ARGV[1] = TTL 毫秒；ARGV[2] = 过期时间戳字段名
-- 必须先判断 key 还在：如果刚好过期或被登出删除，HSET 会新建一个只有时间戳、没有用户 id 的 hash。
-- 返回新的过期时间戳（毫秒）；key 不存在返回 0。
if redis.call('EXISTS', KEYS[1]) == 0 then
    return 0
end
local ttl = tonumber(ARGV[1])
local t = redis.call('TIME')
local expireAt = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000) + ttl
redis.call('HSET', KEYS[1], ARGV[2], tostring(expireAt))
redis.call('PEXPIRE', KEYS[1], ttl)
return expireAt
