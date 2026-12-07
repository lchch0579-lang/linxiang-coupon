package com.linxiang.coupon.service.impl;

import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.entity.Shop;
import com.linxiang.coupon.mapper.ShopMapper;
import com.linxiang.coupon.service.IShopService;
import com.linxiang.coupon.utils.CacheClient;
import com.linxiang.coupon.utils.MultiLevelCacheService;
import com.linxiang.coupon.utils.ShopBloomFilter;
import com.linxiang.coupon.utils.SystemConstants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.annotation.Resource;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static com.linxiang.coupon.utils.RedisConstants.*;

/**
 * <p>
 *  服务实现类
 * </p>
 */
@Service
@Slf4j
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {


    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private CacheClient cacheClient;

    @Resource
    private MultiLevelCacheService multiLevelCache;

    @Resource
    private ShopBloomFilter shopBloomFilter;

    /** UV 按业务日切分，固定时区，避免服务器时区不同导致同一天被切成两段 */
    private static final ZoneId UV_ZONE = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter UV_DAY = DateTimeFormatter.BASIC_ISO_DATE;

    @Override
    public Result queryById(Long id) {
        // 0.本地缓存命中说明商铺一定存在，直接返回，不再走布隆过滤器。
        //   压测发现：布隆过滤器放在最前面时，即使命中 Caffeine，每个请求仍要多次访问 Redis
        //   （ready 标记、过滤器配置、位检查脚本），读接口 QPS 被 Redis 往返卡住。
        Shop local = multiLevelCache.peekLocal(CACHE_SHOP_KEY, id);
        if (local != null) {
            return Result.ok(local);
        }
        // 1.布隆过滤器：肯定不存在的 ID 直接返回，不再访问 Redis 和数据库（防随机 ID 穿透）
        if (!shopBloomFilter.mightContain(id)) {
            return Result.fail("店铺不存在！");
        }
        // 2.多级缓存：Caffeine(L1 JVM) → Redis逻辑过期(L2) → MySQL(L3)
        Shop shop = multiLevelCache
                .queryWithMultiLevel(CACHE_SHOP_KEY, id, Shop.class, this::getById, CACHE_SHOP_TTL, TimeUnit.MINUTES);

        if (shop == null) {
            return Result.fail("店铺不存在！");
        }
        return Result.ok(shop);
    }

    @Override
    @Transactional
    public Result saveShop(Shop shop) {
        save(shop);
        Long id = shop.getId();
        // 事务提交后再加入布隆过滤器：如果事务回滚，过滤器里不会留下不存在的 ID。
        // 加入失败时 ShopBloomFilter 会让过滤器整体失效，宁可少拦，也不能把新商铺误拦掉。
        runAfterCommit(() -> shopBloomFilter.add(id));
        return Result.ok(id);
    }

    @Override
    public void recordUv(Long shopId, String visitorId) {
        if (shopId == null || StrUtil.isBlank(visitorId)) {
            return;
        }
        String key = SHOP_UV_KEY + shopId + ":" + LocalDate.now(UV_ZONE).format(UV_DAY);
        try {
            // HyperLogLog：每个 key 最多约 12KB，统计误差约 0.81%，同一访客重复访问只计一次
            Long changed = stringRedisTemplate.opsForHyperLogLog().add(key, visitorId);
            if (changed != null && changed == 1L) {
                stringRedisTemplate.expire(key, SHOP_UV_TTL_DAYS, TimeUnit.DAYS);
            }
        } catch (RuntimeException e) {
            // 统计是旁路功能，失败不能影响商铺详情的正常返回
            log.warn("记录商铺 UV 失败, shopId={}", shopId, e);
        }
    }

    @Override
    public Result queryUv(Long shopId, int days) {
        if (shopId == null || days < 1 || days > 31) {
            return Result.fail("days 取值范围 1~31");
        }
        LocalDate today = LocalDate.now(UV_ZONE);
        Map<String, Long> daily = new LinkedHashMap<>();
        String[] keys = new String[days];
        for (int i = days - 1; i >= 0; i--) {
            String day = today.minusDays(i).format(UV_DAY);
            String key = SHOP_UV_KEY + shopId + ":" + day;
            keys[days - 1 - i] = key;
            daily.put(day, stringRedisTemplate.opsForHyperLogLog().size(key));
        }
        // 多个 HyperLogLog 合并计数（PFCOUNT 多 key）：得到这几天去重后的总访客数，
        // 不是每天 UV 的简单相加，同一个人连续几天来只算一次
        Long unique = stringRedisTemplate.opsForHyperLogLog().size(keys);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("daily", daily);
        body.put("uniqueVisitors", unique);
        return Result.ok(body);
    }

    /**
     * 基线读路径对照：仅 Redis → MySQL（无 Caffeine / 无网关 L1）
     */
    @Override
    public Result queryByIdBaselineRedis(Long id) {
        Shop shop = cacheClient
                .queryWithPassThrough(CACHE_SHOP_BASELINE_KEY, id, Shop.class, this::getById, CACHE_SHOP_TTL, TimeUnit.MINUTES);
        if (shop == null) {
            return Result.fail("店铺不存在！");
        }
        return Result.ok(shop);
    }

    @Override
    @Transactional
    public Result update(Shop shop) {
        Long id = shop.getId();
        if (id == null) {
            return Result.fail("店铺id不能为空");
        }
        // 1.更新数据库。不存在时不能伪装成成功，也不需要驱逐缓存。
        if (!updateById(shop)) {
            return Result.fail("店铺不存在或更新失败");
        }
        // 2.必须等事务真正提交后再删缓存。若在提交前删除，并发读可能读到旧 DB 值
        // 再写回缓存，形成长期脏数据。
        runAfterCommit(() -> {
            try {
                multiLevelCache.evict(CACHE_SHOP_KEY, id);
            } catch (Exception e) {
                // 数据库已经提交，缓存失败不能回滚数据库；依赖 TTL/Canal 最终收敛并记录告警。
                log.error("店铺已更新但缓存驱逐失败, shopId={}", id, e);
            }
        });
        return Result.ok();
    }

    void runAfterCommit(Runnable action) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            action.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }

    @Override
    public Result queryShopByType(Integer typeId, Integer current, Double x, Double y) {
        // 1.判断是否需要根据坐标查询
        if (x == null || y == null) {
            // 不需要坐标查询，按数据库查询
            Page<Shop> page = query()
                    .eq("type_id", typeId)
                    .page(new Page<>(current, SystemConstants.DEFAULT_PAGE_SIZE));
            // 返回数据
            return Result.ok(page.getRecords());
        }

        // 2.计算分页参数
        int from = (current - 1) * SystemConstants.DEFAULT_PAGE_SIZE;
        int end = current * SystemConstants.DEFAULT_PAGE_SIZE;

        // 3.查询redis、按照距离排序、分页。结果：shopId、distance
        String key = SHOP_GEO_KEY + typeId;
        GeoResults<RedisGeoCommands.GeoLocation<String>> results = stringRedisTemplate.opsForGeo() // GEOSEARCH key BYLONLAT x y BYRADIUS 10 WITHDISTANCE
                .search(
                        key,
                        GeoReference.fromCoordinate(x, y),
                        new Distance(5000),
                        RedisGeoCommands.GeoSearchCommandArgs.newGeoSearchArgs().includeDistance().limit(end)
                );
        // 4.解析出id
        if (results == null) {
            return Result.ok(Collections.emptyList());
        }
        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> list = results.getContent();
        if (list.size() <= from) {
            // 没有下一页了，结束
            return Result.ok(Collections.emptyList());
        }
        // 4.1.截取 from ~ end的部分
        List<Long> ids = new ArrayList<>(list.size());
        Map<String, Distance> distanceMap = new HashMap<>(list.size());
        list.stream().skip(from).forEach(result -> {
            // 4.2.获取店铺id
            String shopIdStr = result.getContent().getName();
            ids.add(Long.valueOf(shopIdStr));
            // 4.3.获取距离
            Distance distance = result.getDistance();
            distanceMap.put(shopIdStr, distance);
        });
        // 5.根据id查询Shop
        String idStr = StrUtil.join(",", ids);
        List<Shop> shops = query().in("id", ids).last("ORDER BY FIELD(id," + idStr + ")").list();
        for (Shop shop : shops) {
            shop.setDistance(distanceMap.get(shop.getId().toString()).getValue());
        }
        // 6.返回
        return Result.ok(shops);
    }
}
