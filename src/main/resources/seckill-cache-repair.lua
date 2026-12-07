-- 只补缺失字段：滚动发布时不能用数据库库存覆盖 Redis 中已经发生的预扣。
local repaired = 0
if redis.call('EXISTS', KEYS[1]) == 0 then
  -- An active campaign may have uncommitted reservations and pending Outbox deltas.
  -- DB stock alone cannot reconstruct that state safely: keep admission closed.
  local now = tonumber(redis.call('TIME')[1])
  if now >= tonumber(ARGV[2]) then return -1 end
  redis.call('SET', KEYS[1], ARGV[1])
  repaired = 1
end
if redis.call('EXISTS', KEYS[2]) == 0 then
  redis.call('SET', KEYS[2], ARGV[2])
  repaired = 1
end
if redis.call('EXISTS', KEYS[3]) == 0 then
  redis.call('SET', KEYS[3], ARGV[3])
  repaired = 1
end
return repaired
