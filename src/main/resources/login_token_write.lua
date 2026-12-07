-- 登录写 token：HSET 用户字段 + 过期时间戳字段 + PEXPIRE，一条脚本原子完成。
-- 以前是 putAll 和 expire 两条命令，进程在中间崩溃会留下一个永不过期的 token。
-- KEYS[1] = login:token:{token}
-- ARGV[1] = TTL 毫秒；ARGV[2] = 过期时间戳字段名；ARGV[3..] = field, value, field, value ...
-- 过期时间戳用 Redis TIME 计算，和 key 真正的 TTL 同一个时钟。返回过期时间戳（毫秒）。
local ttl = tonumber(ARGV[1])
if ttl == nil or ttl <= 0 or #ARGV < 4 or (#ARGV - 2) % 2 ~= 0 then
    return redis.error_reply('invalid login token arguments')
end
local t = redis.call('TIME')
local expireAt = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000) + ttl
for i = 3, #ARGV, 2 do
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
end
redis.call('HSET', KEYS[1], ARGV[2], tostring(expireAt))
redis.call('PEXPIRE', KEYS[1], ttl)
return expireAt
