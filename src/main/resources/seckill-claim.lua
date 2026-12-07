-- 方案 B 消费者：Redis 库存 + 一人一单（幂等：已 claim 则返回 0，便于 MQ 重试续跑落库）
-- ARGV: voucherId, userId, orderId
-- 返回: 0 可落库；1 库存不足；3 未开始；4 已结束；5 时间配置缺失
local voucherId = ARGV[1]
local userId = ARGV[2]
local orderId = ARGV[3]

local stockKey = 'seckill:stock:' .. voucherId
local orderKey = 'seckill:order:' .. voucherId
local claimOrderKey = 'seckill:claim:order:' .. voucherId

-- 已 claim：说明上次可能扣了 Redis 但 SQL 未成功。即使此刻刚过结束时间，
-- 也必须允许同一消息继续落库，否则会留下“库存已扣、订单永远缺失”。
if redis.call('sismember', orderKey, userId) == 1 then
    -- Another request by the same buyer must not steal the first reservation.
    if redis.call('hget', claimOrderKey, userId) == orderId then return 0 end
    return 2
end

local beginAt = tonumber(redis.call('get', 'seckill:begin:' .. voucherId))
local endAt = tonumber(redis.call('get', 'seckill:end:' .. voucherId))

if beginAt == nil or endAt == nil then
    return 5
end
local now = tonumber(redis.call('TIME')[1])
if now < beginAt then
    return 3
end
if now > endAt then
    return 4
end

local stock = tonumber(redis.call('get', stockKey))
if stock == nil or stock <= 0 then
    return 1
end

redis.call('incrby', stockKey, -1)
redis.call('sadd', orderKey, userId)
redis.call('hset', claimOrderKey, userId, orderId)
return 0
