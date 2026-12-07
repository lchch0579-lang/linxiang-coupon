-- 1.参数列表
-- 1.1.优惠券id
local voucherId = ARGV[1]
-- 1.2.用户id
local userId = ARGV[2]
-- 1.3.订单id
local orderId = ARGV[3]

-- 2.数据key
-- 2.1.库存key
local stockKey = 'seckill:stock:' .. voucherId
local beginKey = 'seckill:begin:' .. voucherId
local endKey = 'seckill:end:' .. voucherId
-- 2.2.订单key
local orderKey = 'seckill:order:' .. voucherId
local claimOrderKey = 'seckill:claim:order:' .. voucherId

-- 3.脚本业务
-- 3.1.判断库存是否充足 get stockKey（key 不存在视为无库存，避免 tonumber(nil) 报错）
local beginAt = tonumber(redis.call('get', beginKey))
local endAt = tonumber(redis.call('get', endKey))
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
    -- 3.2.库存不足，返回1
    return 1
end
-- 3.2.判断用户是否下单 SISMEMBER orderKey userId
if(redis.call('sismember', orderKey, userId) == 1) then
    -- 3.3.存在，说明是重复下单，返回2
    return 2
end
-- 3.4.扣库存 incrby stockKey -1
redis.call('incrby', stockKey, -1)
-- 3.5.下单（保存用户）sadd orderKey userId
redis.call('sadd', orderKey, userId)
-- 3.6.记录这次资格对应的原始订单号；对账补单必须复用它，客户端才能继续查询同一个 orderId
redis.call('hset', claimOrderKey, userId, orderId)
-- 3.7.写事务标记：与扣库存同脚本原子；供 RocketMQ 事务回查（TTL 1 小时）
redis.call('set', 'seckill:txn:' .. orderId, '1', 'EX', 3600)
-- 3.8.返回0：校验通过，由事务消息 COMMIT 后投递，异步落库
return 0
