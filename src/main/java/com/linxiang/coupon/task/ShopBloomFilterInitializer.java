package com.linxiang.coupon.task;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.linxiang.coupon.entity.Shop;
import com.linxiang.coupon.mapper.ShopMapper;
import com.linxiang.coupon.utils.ShopBloomFilter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.util.Collection;
import java.util.stream.Collectors;

/**
 * 商铺布隆过滤器的构建与自愈：
 * <ul>
 *   <li>应用启动时：如果过滤器还没有 ready，就用全量商铺 ID 构建一次；</li>
 *   <li>每 10 分钟检查一次：如果因为 Redis 数据丢失、新增商铺写入失败等原因被标记为失效，就自动重建。</li>
 * </ul>
 * 失败只记日志，不阻断启动：过滤器没 ready 时查询全部放行，由空值缓存兜底。
 */
@Slf4j
@Component
public class ShopBloomFilterInitializer implements ApplicationRunner {

    @Resource
    private ShopBloomFilter shopBloomFilter;

    @Resource
    private ShopMapper shopMapper;

    @Override
    public void run(ApplicationArguments args) {
        rebuildIfNeeded();
    }

    @Scheduled(initialDelay = 600_000, fixedDelay = 600_000)
    public void rebuildIfNeeded() {
        try {
            shopBloomFilter.rebuild(idSource(), false);
        } catch (RuntimeException e) {
            log.error("商铺布隆过滤器构建失败，查询将放行并由空值缓存兜底", e);
        }
    }

    /** 管理接口调用：商铺批量下线后强制重建，清掉已经不存在的 ID */
    public boolean forceRebuild() {
        return shopBloomFilter.rebuild(idSource(), true);
    }

    ShopBloomFilter.ShopIdSource idSource() {
        return new ShopBloomFilter.ShopIdSource() {
            @Override
            public long count() {
                Integer n = shopMapper.selectCount(null);
                return n == null ? 0 : n;
            }

            @Override
            public Collection<Long> nextBatch(Long afterId, int limit) {
                return shopMapper.selectList(Wrappers.lambdaQuery(Shop.class)
                                .select(Shop::getId)
                                .gt(Shop::getId, afterId)
                                .orderByAsc(Shop::getId)
                                .last("limit " + limit))
                        .stream().map(Shop::getId).collect(Collectors.toList());
            }
        };
    }
}
