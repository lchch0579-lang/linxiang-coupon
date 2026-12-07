package com.linxiang.coupon.task;

import cn.hutool.json.JSONUtil;
import com.linxiang.coupon.entity.MqDeadLetter;
import com.linxiang.coupon.entity.SeckillVoucher;
import com.linxiang.coupon.entity.VoucherOrder;
import com.linxiang.coupon.mq.DeadLetterRecorder;
import com.linxiang.coupon.mq.RocketMQProducer;
import com.linxiang.coupon.service.ISeckillVoucherService;
import com.linxiang.coupon.service.IVoucherOrderService;
import com.linxiang.coupon.utils.RedisIdWorker;
import com.linxiang.coupon.utils.RedisConstants;
import com.linxiang.coupon.utils.RocketMQConstants;
import com.linxiang.coupon.utils.SeckillMode;

import static com.linxiang.coupon.utils.RedisConstants.SECKILL_STOCK_KEY;

import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * 秒杀对账任务：兜底 MQ 消息丢失与库存漂移
 * <p>
 * 核心思想：Redis/DB 库存都不是真相，订单表才是唯一账本，库存是派生值。
 * 每轮按 ①关单兜底 → ②补单 → ③库存差异检查 顺序执行。
 * 活动结束不代表消费者已排空，差异仅告警，不直接覆盖实时库存。
 */
@Slf4j
@Component
public class SeckillReconcileTask {

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private IVoucherOrderService voucherOrderService;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private RocketMQProducer rocketMQProducer;
    @Resource
    private RedisIdWorker redisIdWorker;
    @Resource
    private DeadLetterRecorder deadLetterRecorder;

    /**
     * 同一 (voucherId, userId) 最多补发几次 CREATE。对账每分钟一轮，补发后消费者幂等落库；
     * 连续 5 轮仍没落库，说明不是“消息丢了”而是消费端一直失败，继续补发没有意义：
     * 告警 + 写入 tb_mq_dead_letter 转人工，之后不再补发。
     */
    @Value("${seckill.reconcile.max-resend:5}")
    private int maxResend = 5;

    /** 两次补发之间至少间隔多久（分钟）。要大于 MQ 消费重试进死信的时间（约 21 分钟），默认 30。 */
    @Value("${seckill.reconcile.resend-interval-minutes:30}")
    private long resendIntervalMinutes = 30;

    /** 超时关单阈值：与延迟消息第 15 档一致（broker.conf 配成 15 分钟） */
    private static final int ORDER_TIMEOUT_MINUTES = RocketMQConstants.ORDER_TIMEOUT_MINUTES;
    /** 秒杀结束多久后检查库存；该等待不能证明消费队列已排空。 */
    private static final int RECONCILE_AFTER_END_MINUTES = 2;

    /**
     * 每分钟执行：关单兜底 → 补单 → 库存差异检查。
     * 多实例部署时用分布式锁保证同一时刻只有一个实例在对账；任务本身幂等，重复执行无副作用。
     */
    @Scheduled(fixedDelay = 60_000)
    public void reconcile() {
        RLock lock = redissonClient.getLock("lock:seckill:reconcile");
        if (!lock.tryLock()) {
            return; // 其他实例正在对账
        }
        try {
            voucherOrderService.retryPendingStockSync(100);
            closeTimeoutOrders();
            supplementMissingOrders();
            reconcileFinishedStocks();
        } catch (Exception e) {
            log.error("秒杀对账任务执行异常", e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * ① 关单兜底：兜 TIMEOUT 延迟消息丢失。
     * 复用 cancelTimeoutOrder（CAS: WHERE status=未支付），与延迟消息并发执行也不重复回补库存。
     */
    private void closeTimeoutOrders() {
        List<VoucherOrder> expired = voucherOrderService.lambdaQuery()
                .eq(VoucherOrder::getStatus, RedisConstants.ORDER_STATUS_UNPAID)
                .lt(VoucherOrder::getCreateTime, LocalDateTime.now().minusMinutes(ORDER_TIMEOUT_MINUTES))
                .list();
        for (VoucherOrder order : expired) {
            voucherOrderService.cancelTimeoutOrder(order.getId());
        }
        if (!expired.isEmpty()) {
            // expired.size() 是扫描数，CAS 会跳过已支付/已取消的，实际关闭数 ≤ 扫描数
            log.warn("对账关单兜底：扫描到 {} 笔超时未支付订单（CAS 幂等，已处理过的自动跳过）", expired.size());
        }
    }

    /**
     * ② 补单：兜 CREATE 消息丢失（Redis 已扣库存、订单表缺失）。
     * 只对已结束的券执行——进行中的秒杀，claim 后消费者存在秒级落库延迟，
     * 对账过早跑差集会误判丢单（白打 MQ、日志误报）。
     * seckill:order:{voucherId}（Lua claim 用户）与订单表已落库用户的差集 = 丢单；
     * 重新发号补发 CREATE 消息，消费者幂等链（锁→count→唯一索引）保证不重复建单。
     */
    private void supplementMissingOrders() {
        List<SeckillVoucher> vouchers = seckillVoucherService.lambdaQuery()
                .lt(SeckillVoucher::getEndTime, LocalDateTime.now())
                .list();
        for (SeckillVoucher voucher : vouchers) {
            Long voucherId = voucher.getVoucherId();
            Set<String> claimed = stringRedisTemplate.opsForSet()
                    .members(RedisConstants.SECKILL_ORDER_KEY + voucherId);
            if (claimed == null || claimed.isEmpty()) {
                continue;
            }
            List<VoucherOrder> created = voucherOrderService.lambdaQuery()
                    .select(VoucherOrder::getUserId)
                    .eq(VoucherOrder::getVoucherId, voucherId)
                    .list();
            Set<String> createdSet = created.stream()
                    .map(o -> String.valueOf(o.getUserId()))
                    .collect(Collectors.toSet());

            for (String userId : claimed) {
                if (createdSet.contains(userId)) {
                    continue;
                }
                Object claimedOrderId = stringRedisTemplate.opsForHash()
                        .get(RedisConstants.SECKILL_CLAIM_ORDER_KEY + voucherId, userId);
                long repairOrderId;
                if (claimedOrderId == null) {
                    // 兼容升级前的历史 claim；新链路一定有映射。历史数据只能生成补偿单号并告警。
                    repairOrderId = redisIdWorker.nextId("order");
                    log.error("对账发现历史资格缺少原始订单号，使用补偿单号：voucherId={}, userId={}, orderId={}",
                            voucherId, userId, repairOrderId);
                } else {
                    repairOrderId = Long.parseLong(claimedOrderId.toString());
                }
                resendCreate(voucherId, userId, repairOrderId);
            }
        }
    }

    /**
     * 补发一条 CREATE，但有上限。计数按 (voucherId, userId) 记在 Redis：一人一单下它唯一确定一笔资格，
     * 历史数据每轮生成的补偿单号不同，按单号计数会永远数不满。每次补发都续期 7 天，
     * 只要还在被对账扫到计数就不会过期；落库后不再被扫到，7 天后自然清理。
     */
    void resendCreate(Long voucherId, String userId, long repairOrderId) {
        // 补发间隔：上一条补发的 CREATE 可能还在 MQ 的消费重试里（8 次重试约 21 分钟才进死信），
        // 间隔内再发只会重复、还会把次数很快耗光、误报"补发失败"。所以间隔内本轮直接跳过、不计次数。
        String gapKey = RedisConstants.SECKILL_RESEND_KEY + "gap:" + voucherId + ":" + userId;
        Boolean due = stringRedisTemplate.opsForValue()
                .setIfAbsent(gapKey, "1", resendIntervalMinutes, TimeUnit.MINUTES);
        if (!Boolean.TRUE.equals(due)) {
            return;
        }
        String counterKey = RedisConstants.SECKILL_RESEND_KEY + voucherId + ":" + userId;
        Long attempts = stringRedisTemplate.opsForValue().increment(counterKey);
        stringRedisTemplate.expire(counterKey, RedisConstants.SECKILL_RESEND_TTL_DAYS, TimeUnit.DAYS);
        if (attempts == null) {
            return; // 拿不到计数时宁可本轮不发，下轮再试，不能变回无上限补发
        }
        VoucherOrder order = new VoucherOrder();
        order.setId(repairOrderId);
        order.setUserId(Long.valueOf(userId));
        order.setVoucherId(voucherId);
        // 补单场景：入口已扣 Redis（claim 已在集合中），消费者走方案 A 路径直接落库，不再 claim
        order.setSeckillMode(SeckillMode.A);
        if (attempts > maxResend) {
            // 只在刚超过上限那一轮告警并落表，之后每轮直接跳过
            if (attempts == maxResend + 1) {
                giveUpResend(counterKey, order, attempts - 1);
            }
            return;
        }
        try {
            rocketMQProducer.sendOrderCreate(order);
            log.warn("对账补单（第 {}/{} 次）：voucherId={}, userId={}, 复用订单号={}",
                    attempts, maxResend, voucherId, userId, order.getId());
        } catch (Exception e) {
            // 发送失败也计入次数；下轮对账再试，消费者幂等，重复补发安全
            log.error("对账补单发送失败（第 {}/{} 次），voucherId={}, userId={}",
                    attempts, maxResend, voucherId, userId, e);
        }
    }

    private void giveUpResend(String counterKey, VoucherOrder order, long sent) {
        MqDeadLetter letter = new MqDeadLetter()
                .setMsgId("RECONCILE:" + order.getVoucherId() + ":" + order.getUserId())
                .setTopic(RocketMQConstants.ORDER_TOPIC)
                .setTags(RocketMQConstants.ORDER_TAG_CREATE)
                .setMsgKeys(String.valueOf(order.getId()))
                .setBody(JSONUtil.toJsonStr(order))
                .setReason("对账补发 CREATE " + sent + " 次后订单仍未落库，停止补发转人工")
                .setReconsumeTimes((int) sent);
        try {
            deadLetterRecorder.record(letter);
        } catch (Exception e) {
            // 落表失败：把计数退回去，下一轮再走一次“刚超过上限”的分支重新落表
            stringRedisTemplate.opsForValue().decrement(counterKey);
            log.error("对账放弃补发但写人工处理表失败，下轮重试落表, voucherId={}, userId={}",
                    order.getVoucherId(), order.getUserId(), e);
            return;
        }
        log.error("[ALERT][RECONCILE] 对账补发 CREATE {} 次后订单仍未落库，已停止补发并写入 tb_mq_dead_letter，需人工处理, voucherId={}, userId={}, orderId={}",
                sent, order.getVoucherId(), order.getUserId(), order.getId());
    }

    /**
     * ③ 库存差异检查（只告警，不改库存）：只对结束超过 2 分钟的券。
     * expected = initial_stock − 有效订单数(未支付+已支付)，与 Redis、DB 库存比较，不一致就打日志告警。
     * 不自动改写：结束 2 分钟不能证明在途消息、关单、Outbox 都已处理完，拿这一刻的快照覆盖
     * 实时库存可能把正确的值改错；需要人工停写核对后再处理。
     */
    private void reconcileFinishedStocks() {
        List<SeckillVoucher> finished = seckillVoucherService.lambdaQuery()
                .lt(SeckillVoucher::getEndTime, LocalDateTime.now().minusMinutes(RECONCILE_AFTER_END_MINUTES))
                .list();
        for (SeckillVoucher voucher : finished) {
            Long voucherId = voucher.getVoucherId();
            int initial = voucher.getInitialStock() == null ? 0 : voucher.getInitialStock();
            if (initial <= 0) {
                // 无账本基准（存量数据未回填/发布时未赋值），跳过重算避免误刷库存
                log.warn("对账库存重算跳过：voucherId={} 缺少 initialStock，请确认是否执行回填 SQL", voucherId);
                continue;
            }
            long valid = voucherOrderService.lambdaQuery()
                    .eq(VoucherOrder::getVoucherId, voucherId)
                    .in(VoucherOrder::getStatus,
                            RedisConstants.ORDER_STATUS_UNPAID, RedisConstants.ORDER_STATUS_PAID)
                    .count();
            int expected = Math.max(0, initial - (int) valid);

            boolean dbOk = voucher.getStock() != null && voucher.getStock() == expected;
            String redisStock = stringRedisTemplate.opsForValue().get(SECKILL_STOCK_KEY + voucherId);
            boolean redisOk = String.valueOf(expected).equals(redisStock);
            if (dbOk && redisOk) {
                continue; // 两边已一致，跳过写库
            }
            log.warn("对账库存差异：voucherId={}, db={}, redis={}，expected={}（初始库存={}, 有效订单={}）",
                    voucherId, voucher.getStock(), redisStock, expected, initial, valid);
            // A two-minute delay does NOT prove the queue is drained. A concurrent
            // consumer/close/outbox could commit after our count. Never overwrite
            // live inventory from that snapshot; repair through idempotent operations.
            log.error("库存差异仅告警，不自动覆盖；需停写并核对在途消息及 Outbox 后处理，voucherId={}", voucherId);
        }
    }
}
