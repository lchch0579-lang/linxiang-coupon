package com.linxiang.coupon.utils;

import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.github.benmanes.caffeine.cache.Cache;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.Arrays;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static com.linxiang.coupon.utils.RedisConstants.*;

/**
 * 多级缓存服务：Caffeine（一级）→ Redis（二级）→ MySQL（三级）
 *
 * <pre>
 *   命中率递减、速度递减、成本递减
 *   Caffeine 纳秒级（JVM 内存）
 *   → Redis 毫秒级（网络 IO）
 *   → MySQL 毫秒~秒级（磁盘 IO）
 * </pre>
 */
@Slf4j
@Component
public class MultiLevelCacheService {

    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT;

    static {
        UNLOCK_SCRIPT = new DefaultRedisScript<>();
        UNLOCK_SCRIPT.setLocation(new ClassPathResource("unlock.lua"));
        UNLOCK_SCRIPT.setResultType(Long.class);
    }

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private Cache<String, Object> shopLocalCache;

    /**
     * 逻辑过期异步重建线程池：有界队列 + 命名线程 + 明确的拒绝策略。
     * 以前用 Executors.newFixedThreadPool，队列无界：DB 变慢时重建任务会无限堆积，占内存且全是过时任务。
     * <p>
     * 拒绝时直接丢弃（AbortPolicy 抛异常，在 rebuildAsync 里捕获后释放锁、记日志）：
     * 重建本来就是尽力而为，调用方已经拿到旧数据返回；同一个 key 有互斥锁，最多一个任务在排队；
     * 丢掉后锁立即释放，下一次读到过期数据会再提交。不用 CallerRunsPolicy，因为那会让用户请求线程去查库，
     * 正好在 DB 慢的时候把请求延迟放大。
     */
    private ThreadPoolExecutor rebuildExecutor = newRebuildExecutor();

    static ThreadPoolExecutor newRebuildExecutor() {
        AtomicInteger seq = new AtomicInteger();
        return new ThreadPoolExecutor(
                10, 10, 60, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(200),
                r -> {
                    Thread t = new Thread(r, "cache-rebuild-" + seq.incrementAndGet());
                    t.setDaemon(true);
                    return t;
                },
                new ThreadPoolExecutor.AbortPolicy());
    }

    @PreDestroy
    public void shutdown() {
        rebuildExecutor.shutdown();
    }

    /** 随机 TTL 因子，避免缓存雪崩 */
    private static final Random RANDOM = new Random();

    // ==================== 公开 API ====================

    /**
     * 多级缓存查询（穿透保护 + 逻辑过期防击穿）
     *
     * @param keyPrefix Redis key 前缀
     * @param id        业务 ID
     * @param type      返回类型
     * @param dbFallback 查库函数
     * @param ttl       缓存时间
     * @param unit      时间单位
     */
    @SuppressWarnings("unchecked")
    public <R, ID> R queryWithMultiLevel(
            String keyPrefix, ID id, Class<R> type,
            Function<ID, R> dbFallback, Long ttl, TimeUnit unit) {

        String cacheKey = keyPrefix + id;

        // ── 第一层：Caffeine 本地缓存 ──
        R local = (R) shopLocalCache.getIfPresent(cacheKey);
        if (local != null) {
            log.debug("[多级缓存] L1 Caffeine 命中: {}", cacheKey);
            return local;
        }

        // ── 第二层：Redis ──
        String json = stringRedisTemplate.opsForValue().get(cacheKey);
        if (StrUtil.isNotBlank(json)) {
            // 检查逻辑过期
            RedisData redisData = JSONUtil.toBean(json, RedisData.class);
            R data = JSONUtil.toBean((cn.hutool.json.JSONObject) redisData.getData(), type);
            LocalDateTime expireTime = redisData.getExpireTime();

            if (expireTime.isAfter(LocalDateTime.now())) {
                // 未过期 → 写回 Caffeine，返回
                shopLocalCache.put(cacheKey, data);
                log.debug("[多级缓存] L2 Redis 命中: {}", cacheKey);
                return data;
            }

            // 逻辑过期 → 异步重建
            rebuildAsync(keyPrefix, id, dbFallback, ttl, unit);
            // 返回旧数据
            // Do not give logically expired data a fresh ten-minute L1 lifetime.
            return data;
        }

        // 空值防穿透
        if (json != null) {
            return null;
        }

        // ── 第三层：查 MySQL（互斥锁防击穿）──
        R result = queryWithMutexLock(keyPrefix, id, type, dbFallback, ttl, unit);
        if (result != null) {
            shopLocalCache.put(cacheKey, result);
        }
        return result;
    }

    /**
     * 只查一级本地缓存，不访问 Redis。本地缓存只存放查到过的真实数据（不存空值），
     * 所以命中即说明数据一定存在，调用方可以据此跳过布隆过滤器。
     */
    @SuppressWarnings("unchecked")
    public <R> R peekLocal(String keyPrefix, Object id) {
        return (R) shopLocalCache.getIfPresent(keyPrefix + id);
    }

    /**
     * 删除所有级别的缓存（写操作时调用）
     */
    public void evict(String keyPrefix, Object id) {
        String key = keyPrefix + id;
        shopLocalCache.invalidate(key);
        if (CACHE_SHOP_KEY.equals(keyPrefix)) {
            stringRedisTemplate.delete(Arrays.asList(key, CACHE_SHOP_BASELINE_KEY + id));
        } else {
            stringRedisTemplate.delete(key);
        }
        log.debug("[多级缓存] 已清除: {}", key);
    }

    // ==================== 内部实现 ====================

    /**
     * SETNX 互斥锁查库
     */
    private <R, ID> R queryWithMutexLock(
            String keyPrefix, ID id, Class<R> type,
            Function<ID, R> dbFallback, Long ttl, TimeUnit unit) {

        String key = keyPrefix + id;
        String lockKey = LOCK_SHOP_KEY + id;
        // 有界等待，避免 Redis 锁长期占用时递归不断加深调用栈。
        for (int attempt = 0; attempt < 20; attempt++) {
            String lockToken = tryLock(lockKey);
            if (lockToken == null) {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return dbFallback.apply(id);
                }
                String refreshed = stringRedisTemplate.opsForValue().get(key);
                if (StrUtil.isNotBlank(refreshed)) {
                    RedisData redisData = JSONUtil.toBean(refreshed, RedisData.class);
                    return JSONUtil.toBean((cn.hutool.json.JSONObject) redisData.getData(), type);
                }
                if (refreshed != null) {
                    return null;
                }
                continue;
            }

            try {
                // 双重检查：获取锁后再次查 Redis
                String json = stringRedisTemplate.opsForValue().get(key);
                if (StrUtil.isNotBlank(json)) {
                    RedisData redisData = JSONUtil.toBean(json, RedisData.class);
                    return JSONUtil.toBean((cn.hutool.json.JSONObject) redisData.getData(), type);
                }

                R result = dbFallback.apply(id);
                if (result == null) {
                    long randomTtl = CACHE_NULL_TTL + RANDOM.nextInt(3);
                    stringRedisTemplate.opsForValue().set(key, "", randomTtl, TimeUnit.MINUTES);
                    return null;
                }
                writeWithLogicalExpire(key, result, ttl, unit);
                return result;
            } finally {
                unlock(lockKey, lockToken);
            }
        }

        // 最多等待约 1 秒仍未拿到锁时绕过缓存，保护请求线程不被无限拖住。
        log.warn("缓存重建锁等待超时，绕过缓存查库: {}", key);
        return dbFallback.apply(id);
    }

    /**
     * 异步重建过期缓存
     */
    private <R, ID> void rebuildAsync(
            String keyPrefix, ID id, Function<ID, R> dbFallback, Long ttl, TimeUnit unit) {

        String lockKey = LOCK_SHOP_KEY + id;
        String lockToken = tryLock(lockKey);
        if (lockToken == null) return; // 已经有别的线程在重建

        try {
            rebuildExecutor.execute(() -> {
                try {
                    R data = dbFallback.apply(id);
                    if (data != null) {
                        writeWithLogicalExpire(keyPrefix + id, data, ttl, unit);
                        shopLocalCache.invalidate(keyPrefix + id);
                    } else {
                        stringRedisTemplate.opsForValue().set(keyPrefix + id, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
                        shopLocalCache.invalidate(keyPrefix + id);
                    }
                } catch (RuntimeException e) {
                    // 重建失败只影响新鲜度：旧数据还在，下次读到过期数据会再提交
                    log.warn("缓存异步重建失败: {}{}", keyPrefix, id, e);
                } finally {
                    unlock(lockKey, lockToken);
                }
            });
        } catch (RejectedExecutionException e) {
            // 队列满：丢弃本次重建（见线程池注释），释放锁让后续请求再试，本次照常返回旧数据
            unlock(lockKey, lockToken);
            log.warn("缓存重建队列已满，丢弃本次重建，继续返回旧数据: {}{}", keyPrefix, id);
        } catch (RuntimeException e) {
            unlock(lockKey, lockToken);
            throw e;
        }
    }

    /**
     * 写入 Redis，带逻辑过期时间戳
     */
    private void writeWithLogicalExpire(String key, Object value, Long ttl, TimeUnit unit) {
        RedisData redisData = new RedisData();
        redisData.setData(value);
        // 随机延长 0~20% 的逻辑过期时间（只加不减），让同一批写入的 key 错开过期，避免雪崩
        long baseSec = unit.toSeconds(ttl);
        long jitter = (long) (baseSec * 0.2 * RANDOM.nextDouble());
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(baseSec + jitter));
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(redisData));
    }

    private String tryLock(String key) {
        String token = UUID.randomUUID().toString();
        Boolean ok = stringRedisTemplate.opsForValue()
                .setIfAbsent(key, token, LOCK_SHOP_TTL, TimeUnit.SECONDS);
        return BooleanUtil.isTrue(ok) ? token : null;
    }

    private void unlock(String key, String token) {
        stringRedisTemplate.execute(
                UNLOCK_SCRIPT,
                Collections.singletonList(key),
                token
        );
    }
}
