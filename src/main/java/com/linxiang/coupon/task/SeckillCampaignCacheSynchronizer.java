package com.linxiang.coupon.task;

import com.linxiang.coupon.entity.SeckillVoucher;
import com.linxiang.coupon.service.ISeckillVoucherService;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;

import static com.linxiang.coupon.utils.RedisConstants.SECKILL_BEGIN_KEY;
import static com.linxiang.coupon.utils.RedisConstants.SECKILL_END_KEY;
import static com.linxiang.coupon.utils.RedisConstants.SECKILL_STOCK_KEY;

/**
 * 秒杀活动 Redis 配置发布与修复。
 *
 * DB 是活动配置的持久化来源；正常新增在事务提交后原子发布，Redis 重启或部分 key
 * 丢失时由定时任务补缺失配置。库存仅允许在活动开始前补建；活动中缺库存会告警并
 * 保持拒绝下单，不能把含有在途预扣/待补偿的状态直接恢复成 DB 值。
 */
@Slf4j
@Component
public class SeckillCampaignCacheSynchronizer {

    private static final DefaultRedisScript<Long> PUBLISH_SCRIPT = script("seckill-cache-publish.lua");
    private static final DefaultRedisScript<Long> REPAIR_SCRIPT = script("seckill-cache-repair.lua");

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private RedissonClient redissonClient;
    @Value("${seckill.zone-id:Asia/Shanghai}")
    private String seckillZoneId;

    private static DefaultRedisScript<Long> script(String location) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource(location));
        script.setResultType(Long.class);
        return script;
    }

    public void publish(SeckillVoucher voucher) {
        execute(PUBLISH_SCRIPT, voucher);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void repairOnStartup() {
        repairActiveCampaigns();
    }

    @Scheduled(
            initialDelayString = "${seckill.cache-repair-initial-ms:5000}",
            fixedDelayString = "${seckill.cache-repair-ms:30000}")
    public void repairActiveCampaigns() {
        RLock lock = null;
        try {
            lock = redissonClient.getLock("lock:seckill:cache-repair");
            if (!lock.tryLock()) {
                return;
            }
            LocalDateTime now = LocalDateTime.now(ZoneId.of(seckillZoneId));
            List<SeckillVoucher> active = seckillVoucherService.lambdaQuery()
                    .gt(SeckillVoucher::getEndTime, now)
                    .list();
            int repaired = 0;
            for (SeckillVoucher voucher : active) {
                Long result = execute(REPAIR_SCRIPT, voucher);
                if (result != null && result == 1L) {
                    repaired++;
                } else if (result != null && result == -1L) {
                    log.error("活动 {} 已开始但 Redis 库存缺失；保持停止接单，需要核对在途订单和 Outbox 后恢复", voucher.getVoucherId());
                }
            }
            if (repaired > 0) {
                log.warn("修复 {} 场秒杀活动的 Redis 缺失配置", repaired);
            }
        } catch (Exception e) {
            // Redis 故障时入口 Lua 会 fail-closed；这里等待下一轮修复，不能让定时线程退出。
            log.error("秒杀活动 Redis 配置修复失败", e);
        } finally {
            if (lock != null) {
                try {
                    if (lock.isHeldByCurrentThread()) {
                        lock.unlock();
                    }
                } catch (Exception e) {
                    log.warn("释放秒杀配置修复锁失败", e);
                }
            }
        }
    }

    private Long execute(DefaultRedisScript<Long> script, SeckillVoucher voucher) {
        return stringRedisTemplate.execute(
                script,
                Arrays.asList(
                        SECKILL_STOCK_KEY + voucher.getVoucherId(),
                        SECKILL_BEGIN_KEY + voucher.getVoucherId(),
                        SECKILL_END_KEY + voucher.getVoucherId()),
                String.valueOf(voucher.getStock()),
                String.valueOf(toEpochSecond(voucher.getBeginTime())),
                String.valueOf(toEpochSecond(voucher.getEndTime())));
    }

    private long toEpochSecond(LocalDateTime value) {
        return value.atZone(ZoneId.of(seckillZoneId)).toEpochSecond();
    }
}
