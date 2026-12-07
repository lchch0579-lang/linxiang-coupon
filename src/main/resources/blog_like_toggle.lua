-- 点赞 / 取消点赞的原子切换。
-- KEYS[1] blog:liked:{blogId}（ZSet，member = userId，score = 点赞时间）
-- ARGV[1] userId，ARGV[2] 当前毫秒时间戳
-- 返回 1 = 这次是点赞，-1 = 这次是取消点赞。
-- 判断和修改在同一个脚本里，同一个用户并发点两下，也只会一次 +1、一次 -1，不会重复计数。
if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
    redis.call('ZREM', KEYS[1], ARGV[1])
    return -1
end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
return 1
