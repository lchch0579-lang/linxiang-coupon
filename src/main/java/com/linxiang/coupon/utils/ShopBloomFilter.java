package com.linxiang.coupon.utils;

import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.util.Collection;
import java.util.concurrent.TimeUnit;

import static com.linxiang.coupon.utils.RedisConstants.*;

/**
 * 商铺 ID 布隆过滤器：在查缓存之前拦掉「肯定不存在」的 ID，防缓存穿透。
 *
 * <p>和空值缓存配合使用：
 * <ul>
 *   <li>空值缓存只能挡住「重复查同一个不存在的 ID」，攻击者每次换一个随机 ID 就失效了；</li>
 *   <li>布隆过滤器能挡住随机 ID，但有误判（判断「可能存在」的其实不存在），漏网的那部分再由空值缓存兜住。</li>
 * </ul>
 *
 * <p>布隆过滤器绝不能出现「把存在的 ID 判为不存在」，否则真实商铺会被拦掉。所以这里所有不确定的情况都选择放行（fail-open）：
 * <ul>
 *   <li>还没完整构建好（没有 ready 标记）：放行，交给空值缓存；</li>
 *   <li>Redis 出错：放行；</li>
 *   <li>新增商铺后加入过滤器失败：删掉 ready 标记，让过滤器整体失效，直到下次重建。</li>
 * </ul>
 * 布隆过滤器不支持删除；商铺下线后它仍会判断「可能存在」，由空值缓存兜底，数据累积后定期重建即可。
 */
@Slf4j
@Component
public class ShopBloomFilter {

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Value("${bloom.shop.enabled:true}")
    private boolean enabled = true;

    /** 预期容量下限；实际按 max(下限, 当前商铺数 × 2) 初始化，给新增商铺留余量 */
    @Value("${bloom.shop.min-expected-insertions:100000}")
    private long minExpectedInsertions = 100_000L;

    @Value("${bloom.shop.false-probability:0.01}")
    private double falseProbability = 0.01;

    /** @return false 表示「肯定不存在」，可以直接拒绝；true 表示「可能存在」或无法判断 */
    public boolean mightContain(Long shopId) {
        if (!enabled || shopId == null) {
            return true;
        }
        try {
            if (!Boolean.TRUE.equals(stringRedisTemplate.hasKey(SHOP_BLOOM_READY_KEY))) {
                return true;
            }
            return filter().contains(shopId);
        } catch (RuntimeException e) {
            log.warn("布隆过滤器不可用，放行交给空值缓存兜底, shopId={}", shopId, e);
            return true;
        }
    }

    /** 新增商铺（事务提交后）调用。失败时让过滤器整体失效，宁可少拦，不能误拦。 */
    public void add(Long shopId) {
        if (!enabled || shopId == null) {
            return;
        }
        try {
            filter().add(shopId);
        } catch (RuntimeException e) {
            log.error("商铺加入布隆过滤器失败，标记过滤器失效等待重建, shopId={}", shopId, e);
            markStale();
        }
    }

    public void markStale() {
        try {
            stringRedisTemplate.delete(SHOP_BLOOM_READY_KEY);
        } catch (RuntimeException e) {
            // Redis 整体不可用时 mightContain 本来就会放行
            log.error("删除布隆过滤器 ready 标记失败", e);
        }
    }

    /**
     * 用全量商铺 ID 重建。多实例同时启动时用分布式锁保证只有一个实例在建；
     * 重建期间 ready 标记不存在，所有查询放行，不会误拦。
     *
     * @param force false 时如果已经是 ready 状态就跳过（实例重启不必每次重建）
     * @return true 表示本次完成了重建
     */
    public boolean rebuild(ShopIdSource source, boolean force) {
        if (!enabled) {
            return false;
        }
        if (!force && Boolean.TRUE.equals(stringRedisTemplate.hasKey(SHOP_BLOOM_READY_KEY))) {
            return false;
        }
        RLock lock = redissonClient.getLock(SHOP_BLOOM_REBUILD_LOCK);
        boolean locked = false;
        try {
            locked = lock.tryLock(0, 5, TimeUnit.MINUTES);
            if (!locked) {
                log.info("其他实例正在重建商铺布隆过滤器，跳过");
                return false;
            }
            stringRedisTemplate.delete(SHOP_BLOOM_READY_KEY);
            RBloomFilter<Long> filter = filter();
            filter.delete();
            long total = source.count();
            long expected = Math.max(minExpectedInsertions, total * 2);
            filter.tryInit(expected, falseProbability);

            long added = 0;
            Long lastId = 0L;
            while (true) {
                Collection<Long> batch = source.nextBatch(lastId, 1000);
                if (batch.isEmpty()) {
                    break;
                }
                for (Long id : batch) {
                    filter.add(id);
                    lastId = Math.max(lastId, id);
                    added++;
                }
            }
            stringRedisTemplate.opsForValue().set(SHOP_BLOOM_READY_KEY, "1");
            log.info("商铺布隆过滤器重建完成: {} 个 ID, 预期容量 {}, 误判率 {}", added, expected, falseProbability);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private RBloomFilter<Long> filter() {
        return redissonClient.getBloomFilter(SHOP_BLOOM_KEY);
    }

    /** 按 ID 升序分批读取全量商铺 ID，避免一次性把大表读进内存 */
    public interface ShopIdSource {
        long count();

        Collection<Long> nextBatch(Long afterId, int limit);
    }
}
