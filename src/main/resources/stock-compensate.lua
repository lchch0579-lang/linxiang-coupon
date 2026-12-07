-- 库存回补 Outbox 的幂等执行：同一 orderId 最多增加一次 Redis 库存。
-- KEYS[1] stock key, KEYS[2] operation marker; ARGV[1] delta, ARGV[2] marker TTL（秒）
-- 标记带 TTL（默认 7 天，远大于 Outbox 自动重试窗口），不会随关单数量无限堆积。
if redis.call('exists', KEYS[2]) == 1 then return 0 end
-- Script errors do not roll back earlier writes. Validate BEFORE writing a marker.
local stock = tonumber(redis.call('get', KEYS[1]))
local delta = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
if stock == nil or stock < 0 or stock ~= math.floor(stock)
    or delta == nil or delta <= 0 or delta ~= math.floor(delta)
    or ttl == nil or ttl <= 0 then return -1 end
redis.call('INCRBY', KEYS[1], delta)
redis.call('SET', KEYS[2], '1', 'EX', ttl)
return 1
