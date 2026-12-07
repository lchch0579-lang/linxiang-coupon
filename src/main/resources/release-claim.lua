-- KEYS: stock, claimed-users, user-order-map, terminal-release-marker
-- ARGV: userId, orderId. Release only this reservation, at most once.
if redis.call('exists', KEYS[4]) == 1 then return 0 end
if redis.call('hget', KEYS[3], ARGV[1]) ~= ARGV[2] then return 0 end
local usersType = redis.call('type', KEYS[2]).ok
if usersType ~= 'none' and usersType ~= 'set' then return -1 end
local stock = tonumber(redis.call('get', KEYS[1]))
if stock == nil or stock < 0 or stock ~= math.floor(stock) then return -1 end
redis.call('incrby', KEYS[1], 1)
redis.call('srem', KEYS[2], ARGV[1])
redis.call('hdel', KEYS[3], ARGV[1])
redis.call('set', KEYS[4], '1')
return 1
