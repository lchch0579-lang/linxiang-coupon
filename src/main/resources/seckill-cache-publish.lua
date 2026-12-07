-- 原子发布一场秒杀活动的库存和时间窗口，避免三个 SET 只完成一部分。
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SET', KEYS[2], ARGV[2])
redis.call('SET', KEYS[3], ARGV[3])
return 1
