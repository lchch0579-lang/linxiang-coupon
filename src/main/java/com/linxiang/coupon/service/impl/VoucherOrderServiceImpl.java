package com.linxiang.coupon.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.entity.StockSyncOutbox;
import com.linxiang.coupon.entity.VoucherOrder;
import com.linxiang.coupon.mapper.StockSyncOutboxMapper;
import com.linxiang.coupon.mapper.VoucherOrderMapper;
import com.linxiang.coupon.mq.RocketMQProducer;
import com.linxiang.coupon.mq.SeckillTxContext;
import com.linxiang.coupon.service.ISeckillVoucherService;
import com.linxiang.coupon.service.IVoucherOrderService;
import com.linxiang.coupon.utils.RedisIdWorker;
import com.linxiang.coupon.utils.SeckillMode;
import com.linxiang.coupon.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.annotation.Resource;
import java.util.concurrent.ConcurrentHashMap;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.linxiang.coupon.utils.RedisConstants.*;

/**
 * <p>
 * 服务实现类
 * </p>
 */
@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RedisIdWorker redisIdWorker;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private RocketMQProducer rocketMQProducer;
    @Resource
    private StockSyncOutboxMapper stockSyncOutboxMapper;

    /** 秒杀方案：A=入口预扣+事务消息；B=限流入队+消费者校验 */
    @Value("${seckill.mode:A}")
    private String seckillMode;

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;
    /** 对比测试：只扣库存、不做 Lua 一人一单 */
    private static final DefaultRedisScript<Long> SECKILL_STOCK_ONLY_SCRIPT;
    /** 方案 B 消费者：Redis claim 库存+一人一单 */
    private static final DefaultRedisScript<Long> SECKILL_CLAIM_SCRIPT;
    /** DB 事务提交后幂等回补 Redis 库存 */
    private static final DefaultRedisScript<Long> STOCK_COMPENSATE_SCRIPT;
    private static final DefaultRedisScript<Long> RELEASE_CLAIM_SCRIPT;
    static final String OUTBOX_PENDING = "PENDING";
    static final String OUTBOX_DONE = "DONE";
    /** 超过重试上限：不再自动重试，打 [ALERT][OUTBOX] 告警，等人工修复 Redis 后重放 */
    static final String OUTBOX_FAILED = "FAILED";
    /** 退避：第 n 次失败后等 60s·2^(n-1)，最多 30 分钟 */
    static final long OUTBOX_BACKOFF_BASE_SECONDS = 60L;
    static final long OUTBOX_BACKOFF_MAX_SECONDS = 30 * 60L;

    /**
     * Outbox 最多失败几次（含关单后立即同步的那一次）。默认 10 次，按上面的退避，
     * 从第一次失败到判定 FAILED 约 2.5 小时；Redis 幂等标记 TTL（7 天）远大于这个窗口。
     */
    @Value("${seckill.outbox.max-retries:10}")
    private int outboxMaxRetries = 10;

    /** Redis 开关：seckill:test:protection = FULL|BASELINE|EARLY（默认 FULL） */
    public static final String ONE_ORDER_PROTECTION_KEY = "seckill:test:protection";

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);

        SECKILL_STOCK_ONLY_SCRIPT = new DefaultRedisScript<>();
        SECKILL_STOCK_ONLY_SCRIPT.setLocation(new ClassPathResource("seckill-stock-only.lua"));
        SECKILL_STOCK_ONLY_SCRIPT.setResultType(Long.class);

        SECKILL_CLAIM_SCRIPT = new DefaultRedisScript<>();
        SECKILL_CLAIM_SCRIPT.setLocation(new ClassPathResource("seckill-claim.lua"));
        SECKILL_CLAIM_SCRIPT.setResultType(Long.class);

        STOCK_COMPENSATE_SCRIPT = new DefaultRedisScript<>();
        STOCK_COMPENSATE_SCRIPT.setLocation(new ClassPathResource("stock-compensate.lua"));
        STOCK_COMPENSATE_SCRIPT.setResultType(Long.class);
        RELEASE_CLAIM_SCRIPT = new DefaultRedisScript<>();
        RELEASE_CLAIM_SCRIPT.setLocation(new ClassPathResource("release-claim.lua"));
        RELEASE_CLAIM_SCRIPT.setResultType(Long.class);
    }

    private String oneOrderProtection() {
        String mode = stringRedisTemplate.opsForValue().get(ONE_ORDER_PROTECTION_KEY);
        return mode == null || mode.isEmpty() ? "FULL" : mode.trim().toUpperCase();
    }

    /**
     * 取消超时订单：仅当订单仍处于未支付状态时回补库存
     * 由 RocketMQ 延迟消息触发；通过状态乐观更新保证幂等
     */
    @Transactional(rollbackFor = Exception.class)
    public void cancelTimeoutOrder(Long orderId) {
        VoucherOrder order = getById(orderId);
        if (order == null || order.getStatus() == null || order.getStatus() != ORDER_STATUS_UNPAID) {
            return;
        }

        // 状态置为已取消
        boolean updated = update()
                .set("status", ORDER_STATUS_CANCELLED)
                .eq("id", orderId)
                .eq("status", ORDER_STATUS_UNPAID)
                .update();
        if (!updated) {
            // 并发下已支付，无需处理
            return;
        }

        // 状态更新与 DB 库存回补处于同一事务；Redis 只在事务提交后回补，
        // 避免 DB 回滚但 Redis 已经增加造成库存超卖。
        boolean stockRestored = seckillVoucherService.update()
                .setSql("stock = stock + 1")
                .eq("voucher_id", order.getVoucherId())
                .update();
        if (!stockRestored) {
            throw new IllegalStateException("订单已取消但 DB 库存回补失败, orderId=" + orderId);
        }
        StockSyncOutbox outbox = new StockSyncOutbox();
        outbox.setOrderId(orderId);
        outbox.setVoucherId(order.getVoucherId());
        outbox.setDelta(1);
        outbox.setStatus(OUTBOX_PENDING);
        outbox.setRetryCount(0);
        stockSyncOutboxMapper.insert(outbox);
        // Outbox 与订单取消、DB 库存回补同事务提交。Redis 短暂故障时记录不会丢；
        // Lua 再以 orderId 去重，覆盖“Redis 成功、标记 DONE 前进程崩溃”的窗口。
        runAfterCommit(() -> syncStockOutbox(orderId));
        log.info("订单 {} 超时未支付，已取消并回补库存，券 {}", orderId, order.getVoucherId());
    }

    @Override
    public Result payOrder(Long orderId) {
        Long userId = UserHolder.getUser().getId();
        VoucherOrder ownedOrder = getById(orderId);
        if (ownedOrder == null || !userId.equals(ownedOrder.getUserId())) {
            // 不区分“订单不存在”和“属于其他用户”，避免通过返回信息枚举订单。
            return Result.fail("订单不存在或无权操作");
        }
        // 模拟支付：仅当订单未支付时改为已支付
        boolean updated = update()
                .set("status", ORDER_STATUS_PAID)
                .set("pay_time", LocalDateTime.now())
                .eq("id", orderId)
                .eq("user_id", userId)
                .eq("status", ORDER_STATUS_UNPAID)
                .update();
        if (!updated) {
            return Result.fail("订单不存在或状态不允许支付");
        }
        // 延迟关单消息不可撤销，到点后 cancelTimeoutOrder 通过状态乐观更新自动跳过已支付订单，无需额外处理
        return Result.ok("支付成功");
    }

    /**
     * MQ 消费者异步落库入口：幂等创建订单
     * 方案 A：入口已扣 Redis，此处落库 + DB 二次扣库存
     * 方案 B：此处先 claim Redis，再落库，并回写排队终态
     */
    @Transactional(rollbackFor = Exception.class)
    public void createOrderFromMQ(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        Long orderId = voucherOrder.getId();
        if (userId == null || voucherId == null || orderId == null) {
            throw new IllegalArgumentException("订单消息缺少 userId/voucherId/orderId");
        }
        boolean modeB = SeckillMode.B.equalsIgnoreCase(voucherOrder.getSeckillMode());
        String protection = oneOrderProtection();
        // EARLY=仅靠事后 count（本分支直接不加锁、不预查，制造并发窗口）
        // BASELINE=Lua + Redisson + count（不含唯一索引兜底语义）
        // FULL=三级：Lua + Redisson + count + 唯一索引捕获
        boolean early = "EARLY".equals(protection);
        RLock redisLock = redissonClient.getLock("lock:order:" + userId);
        boolean locked = false;
        if (!early) {
            locked = redisLock.tryLock();
            if (!locked) {
                // 锁冲突不等于重复订单，必须让 MQ 重试，不能确认消费后静默丢单。
                throw new RuntimeException("获取下单锁失败，等待重试, orderId=" + orderId);
            }
        }

        try {
            if (!early) {
                VoucherOrder existing = query()
                        .eq("user_id", userId)
                        .eq("voucher_id", voucherId)
                        .last("LIMIT 1")
                        .one();
                if (existing != null) {
                    String finalStatus = orderId.equals(existing.getId())
                            ? SeckillMode.QUEUE_SUCCESS
                            : SeckillMode.QUEUE_FAIL_REPEAT;
                    runAfterCommit(() -> markSeckillStatus(orderId, finalStatus));
                    return;
                }
            }

            if (Boolean.TRUE.equals(stringRedisTemplate.hasKey(SECKILL_RELEASE_KEY + orderId))) {
                markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_STOCK);
                return;
            }
            if (modeB) {
                Long claim = stringRedisTemplate.execute(
                        SECKILL_CLAIM_SCRIPT,
                        Collections.emptyList(),
                        voucherId.toString(), userId.toString(), orderId.toString()
                );
                if (claim == null) throw new IllegalStateException("Redis claim 无返回值，等待重试");
                if (claim != 0L) {
                    String finalStatus = SeckillMode.statusForLuaResult(claim);
                    markSeckillStatus(orderId, finalStatus);
                    log.warn("方案B资格校验失败, result={}, orderId={}, userId={}, voucherId={}",
                            claim, orderId, userId, voucherId);
                    return;
                }
            }

            boolean success = seckillVoucherService.update()
                    .setSql("stock = stock - 1")
                    .eq("voucher_id", voucherId).gt("stock", 0)
                    .update();
            if (!success) {
                // Redis 已 claim、DB 却无库存时补偿资格，避免用户永久被占位。
                Long released = stringRedisTemplate.execute(RELEASE_CLAIM_SCRIPT,
                        Arrays.asList(SECKILL_STOCK_KEY + voucherId, SECKILL_ORDER_KEY + voucherId,
                                SECKILL_CLAIM_ORDER_KEY + voucherId, SECKILL_RELEASE_KEY + orderId),
                        userId.toString(), orderId.toString());
                if (released == null || released < 0) throw new IllegalStateException("释放资格失败，等待重试");
                markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_STOCK);
                log.error("库存不足！orderId={}", orderId);
                return;
            }

            voucherOrder.setStatus(ORDER_STATUS_UNPAID);
            try {
                if (!save(voucherOrder)) {
                    throw new IllegalStateException("订单保存失败, orderId=" + orderId);
                }
            } catch (DuplicateKeyException e) {
                seckillVoucherService.update()
                        .setSql("stock = stock + 1")
                        .eq("voucher_id", voucherId)
                        .update();
                // 同一消息重投时 orderId 相同，可视为成功；另一次请求撞唯一约束则是重复下单。
                VoucherOrder existing = query()
                        .eq("user_id", userId)
                        .eq("voucher_id", voucherId)
                        .last("LIMIT 1")
                        .one();
                String finalStatus = existing != null && orderId.equals(existing.getId())
                        ? SeckillMode.QUEUE_SUCCESS
                        : SeckillMode.QUEUE_FAIL_REPEAT;
                runAfterCommit(() -> markSeckillStatus(orderId, finalStatus));
                log.warn("重复订单消息，唯一索引拦截并回补DB库存, userId={}, voucherId={}", userId, voucherId);
                return;
            }
            // 订单事务提交后再发送延迟关单，避免消息先于订单对消费者可见。
            runAfterCommit(() -> {
                markSeckillStatus(orderId, SeckillMode.QUEUE_SUCCESS);
                sendTimeoutMessage(voucherOrder.getId());
            });
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            log.error("MQ 异步落库失败，等待重试, orderId={}", orderId, e);
            throw new RuntimeException(e);
        } finally {
            if (locked) {
                unlockAfterCompletion(redisLock);
            }
        }
    }

    /**
     * 事务消息本地事务：Lua 库存 + 一人一单 + 写 seckill:txn 标记
     */
    @Override
    public long executeSeckillLocalTransaction(Long voucherId, Long userId, Long orderId) {
        String protection = oneOrderProtection();
        DefaultRedisScript<Long> script = "EARLY".equals(protection) ? SECKILL_STOCK_ONLY_SCRIPT : SECKILL_SCRIPT;
        Long result = stringRedisTemplate.execute(
                script,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        return result == null ? 5L : result;
    }

    @Override
    public boolean hasSeckillTxnMarker(Long orderId) {
        Boolean exists = stringRedisTemplate.hasKey(SECKILL_TXN_KEY + orderId);
        return Boolean.TRUE.equals(exists);
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        if (SeckillMode.B.equalsIgnoreCase(seckillMode)) {
            return seckillVoucherModeB(voucherId);
        }
        return seckillVoucherModeA(voucherId);
    }

    /**
     * 本机「已售罄」提示：Lua 返回库存不足后记下截止时间，有效期内同一张券的请求直接失败。
     * 它只是提示，不是事实：过期后会放行请求重新走 Lua，以 Lua 结果为准；
     * 关单回补库存后，最多 soldOutHintMs 毫秒内仍可能被误拒，可以接受。
     */
    private final ConcurrentHashMap<Long, Long> soldOutUntil = new ConcurrentHashMap<>();

    @Value("${seckill.sold-out-hint-ms:1000}")
    private long soldOutHintMs = 1000;

    boolean isSoldOutHinted(Long voucherId) {
        Long until = soldOutUntil.get(voucherId);
        if (until == null) {
            return false;
        }
        if (until > System.currentTimeMillis()) {
            return true;
        }
        soldOutUntil.remove(voucherId, until);
        return false;
    }

    /**
     * 方案 A：事务消息 + 入口 Lua（库存/一人一单），同步返回成败
     */
    private Result seckillVoucherModeA(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        // 售罄快速失败：本机刚确认过这张券卖完了，就直接拒绝，不再生成订单号、写 Redis、发事务半消息。
        if (isSoldOutHinted(voucherId)) {
            return Result.fail("库存不足");
        }
        long orderId = redisIdWorker.nextId("order");
        VoucherOrder order = new VoucherOrder();
        order.setId(orderId);
        order.setUserId(userId);
        order.setVoucherId(voucherId);
        order.setSeckillMode(SeckillMode.A);
        markSeckillOwner(orderId, userId);
        markSeckillStatus(orderId, SeckillMode.QUEUE_WAITING);

        SeckillTxContext ctx = new SeckillTxContext(order);
        try {
            SendResult sendResult = rocketMQProducer.sendOrderCreateInTransaction(order, ctx);
            if (sendResult.getSendStatus() != SendStatus.SEND_OK) {
                // 非 SEND_OK 时客户端不会执行本地事务，Lua 没跑，可以确定失败
                log.error("事务半消息发送失败, orderId={}, status={}", orderId, sendResult.getSendStatus());
                markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_SYSTEM);
                return Result.fail("系统繁忙，请稍后重试");
            }
        } catch (Exception e) {
            if (ctx.getLuaResult() == SeckillTxContext.LUA_NOT_EXECUTED) {
                // 半消息发送阶段就失败了，本地事务（Lua）没执行，Redis 没扣库存也没写标记；
                // 即使 Broker 其实存下了半消息，回查也查不到标记，只会 ROLLBACK。所以可以确定失败，让用户重试。
                log.error("事务半消息发送异常，Lua 未执行，按失败返回, userId={}, voucherId={}, orderId={}",
                        userId, voucherId, orderId, e);
                markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_SYSTEM);
                return Result.fail("系统繁忙，请稍后重试");
            }
            // Lua 已经执行过（或执行异常）之后才出的异常：本地事务可能已成功，不能断言失败。
            // 保留 WAITING，Broker 回查后再收敛为 SUCCESS 或 FAIL_SYSTEM。
            log.error("事务消息发送异常，结果未知，返回 PENDING, userId={}, voucherId={}, orderId={}",
                    userId, voucherId, orderId, e);
            return seckillAccepted(orderId, SeckillMode.RESULT_PENDING);
        }

        long r = ctx.getLuaResult();
        if (r == 0) {
            // Lua 成功 = 已扣库存并写了事务标记；即使 COMMIT 指令丢失，回查也会 COMMIT，订单必然落库
            return seckillAccepted(orderId, SeckillMode.RESULT_SUCCESS);
        }
        if (r == 1) {
            markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_STOCK);
            soldOutUntil.put(voucherId, System.currentTimeMillis() + soldOutHintMs);
            return Result.fail("库存不足");
        }
        if (r == 2) {
            markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_REPEAT);
            return Result.fail("不能重复下单");
        }
        if (r == 3) {
            markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_NOT_STARTED);
            return Result.fail("秒杀尚未开始");
        }
        if (r == 4) {
            markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_ENDED);
            return Result.fail("秒杀已经结束");
        }
        if (r == 5) {
            markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_SYSTEM);
            return Result.fail("秒杀配置缺失，请稍后重试");
        }
        // LUA_EXCEPTION（Redis 超时等）→ UNKNOW，由事务回查决定。和成功区分开返回 PENDING，
        // 客户端持 orderId 轮询最终状态，不能把它当成“抢到了”。
        log.warn("秒杀结果未知，返回 PENDING 等待事务回查, orderId={}, luaResult={}", orderId, r);
        return seckillAccepted(orderId, SeckillMode.RESULT_PENDING);
    }

    /**
     * 秒杀受理响应：data = {orderId, status}。status=SUCCESS 表示资格已确定；
     * status=PENDING 表示结果未知，需要轮询 /voucher-order/seckill/result/{orderId}。
     */
    static Result seckillAccepted(long orderId, String status) {
        Map<String, Object> data = new HashMap<>(4);
        data.put("orderId", orderId);
        data.put("status", status);
        return Result.ok(data);
    }

    /**
     * 方案 B：入口只发消息 + 写 WAITING，立即返回 orderId；限流在校验前由网关挡，校验在消费者
     */
    private Result seckillVoucherModeB(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");
        VoucherOrder order = new VoucherOrder();
        order.setId(orderId);
        order.setUserId(userId);
        order.setVoucherId(voucherId);
        order.setSeckillMode(SeckillMode.B);

        markSeckillOwner(orderId, userId);
        markSeckillStatus(orderId, SeckillMode.QUEUE_WAITING);
        try {
            SendResult sendResult = rocketMQProducer.sendOrderCreate(order);
            if (sendResult.getSendStatus() != SendStatus.SEND_OK) {
                markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_SYSTEM);
                return Result.fail("系统繁忙，请稍后重试");
            }
        } catch (Exception e) {
            log.error("方案B发消息失败, userId={}, voucherId={}", userId, voucherId, e);
            markSeckillStatus(orderId, SeckillMode.QUEUE_FAIL_SYSTEM);
            return Result.fail("系统繁忙，请稍后重试");
        }
        // 方案 B 入口只是入队，资格在消费者里才判定，所以一律 PENDING；
        // 前端应轮询 /voucher-order/seckill/result/{orderId}
        return seckillAccepted(orderId, SeckillMode.RESULT_PENDING);
    }

    @Override
    public Result getSeckillResult(Long orderId) {
        if (orderId == null) {
            return Result.fail("订单号不能为空");
        }
        Long userId = UserHolder.getUser().getId();
        String owner = stringRedisTemplate.opsForValue().get(SECKILL_QUEUE_OWNER_KEY + orderId);
        if (owner != null && !owner.equals(String.valueOf(userId))) {
            return Result.fail("订单不存在或无权访问");
        }
        Map<String, Object> data = new HashMap<>(4);
        data.put("orderId", orderId);

        String status = stringRedisTemplate.opsForValue().get(SECKILL_QUEUE_KEY + orderId);
        if (status != null) {
            // 新任务必须带 owner；缺失时只允许通过数据库归属兜底，不能直接暴露排队状态。
            if (owner == null) {
                VoucherOrder owned = lambdaQuery()
                        .eq(VoucherOrder::getId, orderId)
                        .eq(VoucherOrder::getUserId, userId)
                        .one();
                if (owned == null) {
                    return Result.fail("订单不存在或无权访问");
                }
            }
            data.put("status", status);
            if (SeckillMode.QUEUE_SUCCESS.equals(status)) {
                VoucherOrder order = lambdaQuery()
                        .eq(VoucherOrder::getId, orderId)
                        .eq(VoucherOrder::getUserId, userId)
                        .one();
                if (order != null) {
                    data.put("orderStatus", order.getStatus());
                }
            }
            return Result.ok(data);
        }
        // 无排队状态：方案 A 或状态已过期 → 查订单表兜底
        VoucherOrder order = lambdaQuery()
                .eq(VoucherOrder::getId, orderId)
                .eq(VoucherOrder::getUserId, userId)
                .one();
        if (order != null) {
            data.put("status", SeckillMode.QUEUE_SUCCESS);
            data.put("orderStatus", order.getStatus());
            return Result.ok(data);
        }
        data.put("status", "NOT_FOUND");
        return Result.ok(data);
    }

    @Override
    public void markSeckillStatus(Long orderId, String status) {
        stringRedisTemplate.opsForValue().set(
                SECKILL_QUEUE_KEY + orderId,
                status,
                SECKILL_QUEUE_TTL_MINUTES,
                TimeUnit.MINUTES
        );
    }

    private void markSeckillOwner(Long orderId, Long userId) {
        stringRedisTemplate.opsForValue().set(
                SECKILL_QUEUE_OWNER_KEY + orderId,
                String.valueOf(userId),
                SECKILL_QUEUE_OWNER_TTL_MINUTES,
                TimeUnit.MINUTES
        );
    }

    /**
     * 对账任务每分钟调用。只取“到点可重试”的 PENDING 记录，按失败次数升序、再按创建时间：
     * 新记录排在反复失败的记录前面，一批坏记录不会把 LIMIT 窗口占满（避免队头阻塞）。
     * FAILED 记录不在这里出现，只能人工处理。
     */
    @Override
    public void retryPendingStockSync(int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 500));
        LocalDateTime now = LocalDateTime.now();
        QueryWrapper<StockSyncOutbox> query = new QueryWrapper<>();
        query.eq("status", OUTBOX_PENDING)
                .and(w -> w.isNull("next_retry_time").or().le("next_retry_time", now))
                .orderByAsc("retry_count", "create_time")
                .last("LIMIT " + safeLimit);
        for (StockSyncOutbox outbox : stockSyncOutboxMapper.selectList(query)) {
            syncStockOutbox(outbox.getOrderId());
        }
    }

    void syncStockOutbox(Long orderId) {
        StockSyncOutbox outbox = stockSyncOutboxMapper.selectById(orderId);
        // 只处理 PENDING：DONE 已完成，FAILED 已转人工，都不能再自动执行
        if (outbox == null || !OUTBOX_PENDING.equals(outbox.getStatus())) {
            return;
        }
        try {
            Long result = stringRedisTemplate.execute(
                    STOCK_COMPENSATE_SCRIPT,
                    Arrays.asList(
                            SECKILL_STOCK_KEY + outbox.getVoucherId(),
                            SECKILL_STOCK_SYNC_KEY + outbox.getOrderId()),
                    String.valueOf(outbox.getDelta()),
                    String.valueOf(SECKILL_STOCK_SYNC_TTL_SECONDS));
            if (result == null || result < 0) {
                // -1：Redis 库存 key 缺失或非法。重试未必能好，所以同样受重试上限约束
                throw new IllegalStateException("Redis 库存回补脚本返回 " + result + "（库存 key 缺失或非法）");
            }
            outbox.setStatus(OUTBOX_DONE);
            stockSyncOutboxMapper.updateById(outbox);
        } catch (Exception e) {
            recordOutboxFailure(outbox, e);
        }
    }

    private void recordOutboxFailure(StockSyncOutbox outbox, Exception e) {
        int previous = outbox.getRetryCount() == null ? 0 : outbox.getRetryCount();
        int failures = previous + 1;
        boolean giveUp = failures >= outboxMaxRetries;
        String status = giveUp ? OUTBOX_FAILED : OUTBOX_PENDING;
        LocalDateTime next = giveUp ? null : LocalDateTime.now().plusSeconds(outboxBackoffSeconds(failures));
        String error = e.getClass().getSimpleName() + ": " + e.getMessage();
        if (error.length() > 255) {
            error = error.substring(0, 255);
        }
        int updated = stockSyncOutboxMapper.recordFailure(
                outbox.getOrderId(), previous, failures, status, next, error);
        if (updated == 0) {
            // 另一个线程已经把它处理掉（DONE）或记过这次失败，不重复记
            return;
        }
        outbox.setRetryCount(failures);
        outbox.setStatus(status);
        outbox.setNextRetryTime(next);
        outbox.setLastError(error);
        if (giveUp) {
            // 固定前缀 [ALERT][OUTBOX] 供日志告警规则匹配。DB 库存已回补、Redis 没加回来：
            // 结果是“少卖”而不是超卖，但需要人工修 Redis 后把记录改回 PENDING 重放。
            log.error("[ALERT][OUTBOX] Redis 库存回补连续失败 {} 次，已转 FAILED 停止自动重试，需人工处理, orderId={}, voucherId={}, delta={}",
                    failures, outbox.getOrderId(), outbox.getVoucherId(), outbox.getDelta(), e);
        } else {
            log.error("Redis 库存回补失败（第 {} 次），{} 后重试, orderId={}",
                    failures, next, outbox.getOrderId(), e);
        }
    }

    /** 第 n 次失败后的等待秒数：60·2^(n-1)，封顶 30 分钟 */
    static long outboxBackoffSeconds(int failures) {
        int shift = Math.max(0, Math.min(failures - 1, 20));
        return Math.min(OUTBOX_BACKOFF_BASE_SECONDS << shift, OUTBOX_BACKOFF_MAX_SECONDS);
    }

    static void unlockAfterCompletion(RLock lock) {
        // @Transactional commits after the method returns, not before finally.
        if (TransactionSynchronizationManager.isActualTransactionActive()
                && TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCompletion(int status) { lock.unlock(); }
            });
        } else {
            lock.unlock();
        }
    }

    private void sendTimeoutMessage(Long orderId) {
        try {
            rocketMQProducer.sendOrderTimeout(orderId);
        } catch (Exception e) {
            // 定时对账仍会兜底关闭超时订单；这里保留错误日志用于告警。
            log.error("超时关单延迟消息发送失败，订单 {} 将由对账任务兜底", orderId, e);
        }
    }

    private void runAfterCommit(Runnable action) {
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

    /*@Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        // 1.执行lua脚本
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString()
        );
        int r = result.intValue();
        // 2.判断结果是否为0
        if (r != 0) {
            // 2.1.不为0 ，代表没有购买资格
            return Result.fail(r == 1 ? "库存不足" : "不能重复下单");
        }
        // 2.2.为0 ，有购买资格，把下单信息保存到阻塞队列
        VoucherOrder voucherOrder = new VoucherOrder();
        // 2.3.订单id
        long orderId = redisIdWorker.nextId("order");
        voucherOrder.setId(orderId);
        // 2.4.用户id
        voucherOrder.setUserId(userId);
        // 2.5.代金券id
        voucherOrder.setVoucherId(voucherId);
        // 2.6.放入阻塞队列
        orderTasks.add(voucherOrder);

        // 3.返回订单id
        return Result.ok(orderId);
    }*/
    /*@Override
    public Result seckillVoucher(Long voucherId) {
        // 1.查询优惠券
        SeckillVoucher voucher = seckillVoucherService.getById(voucherId);
        // 2.判断秒杀是否开始
        if (voucher.getBeginTime().isAfter(LocalDateTime.now())) {
            // 尚未开始
            return Result.fail("秒杀尚未开始！");
        }
        // 3.判断秒杀是否已经结束
        if (voucher.getEndTime().isBefore(LocalDateTime.now())) {
            // 尚未开始
            return Result.fail("秒杀已经结束！");
        }
        // 4.判断库存是否充足
        if (voucher.getStock() < 1) {
            // 库存不足
            return Result.fail("库存不足！");
        }

        return createVoucherOrder(voucherId);
    }



    @Transactional
    public Result createVoucherOrder(Long voucherId) {
        // 5.一人一单
        Long userId = UserHolder.getUser().getId();

        // 创建锁对象
        RLock redisLock = redissonClient.getLock("lock:order:" + userId);
        // 尝试获取锁
        boolean isLock = redisLock.tryLock();
        // 判断
        if(!isLock){
            // 获取锁失败，直接返回失败或者重试
            return Result.fail("不允许重复下单！");
        }

        try {
            // 5.1.查询订单
            int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
            // 5.2.判断是否存在
            if (count > 0) {
                // 用户已经购买过了
                return Result.fail("用户已经购买过一次！");
            }

            // 6.扣减库存
            boolean success = seckillVoucherService.update()
                    .setSql("stock = stock - 1") // set stock = stock - 1
                    .eq("voucher_id", voucherId).gt("stock", 0) // where id = ? and stock > 0
                    .update();
            if (!success) {
                // 扣减失败
                return Result.fail("库存不足！");
            }

            // 7.创建订单
            VoucherOrder voucherOrder = new VoucherOrder();
            // 7.1.订单id
            long orderId = redisIdWorker.nextId("order");
            voucherOrder.setId(orderId);
            // 7.2.用户id
            voucherOrder.setUserId(userId);
            // 7.3.代金券id
            voucherOrder.setVoucherId(voucherId);
            save(voucherOrder);

            // 7.返回订单id
            return Result.ok(orderId);
        } finally {
            // 释放锁
            redisLock.unlock();
        }

    }*/
    /*@Transactional
    public Result createVoucherOrder(Long voucherId) {
        // 5.一人一单
        Long userId = UserHolder.getUser().getId();

        // 创建锁对象
        SimpleRedisLock redisLock = new SimpleRedisLock("order:" + userId, stringRedisTemplate);
        // 尝试获取锁
        boolean isLock = redisLock.tryLock(1200);
        // 判断
        if(!isLock){
            // 获取锁失败，直接返回失败或者重试
            return Result.fail("不允许重复下单！");
        }

        try {
            // 5.1.查询订单
            int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
            // 5.2.判断是否存在
            if (count > 0) {
                // 用户已经购买过了
                return Result.fail("用户已经购买过一次！");
            }

            // 6.扣减库存
            boolean success = seckillVoucherService.update()
                    .setSql("stock = stock - 1") // set stock = stock - 1
                    .eq("voucher_id", voucherId).gt("stock", 0) // where id = ? and stock > 0
                    .update();
            if (!success) {
                // 扣减失败
                return Result.fail("库存不足！");
            }

            // 7.创建订单
            VoucherOrder voucherOrder = new VoucherOrder();
            // 7.1.订单id
            long orderId = redisIdWorker.nextId("order");
            voucherOrder.setId(orderId);
            // 7.2.用户id
            voucherOrder.setUserId(userId);
            // 7.3.代金券id
            voucherOrder.setVoucherId(voucherId);
            save(voucherOrder);

            // 7.返回订单id
            return Result.ok(orderId);
        } finally {
            // 释放锁
            redisLock.unlock();
        }

    }*/

    /*@Transactional
    public Result createVoucherOrder(Long voucherId) {
        // 5.一人一单
        Long userId = UserHolder.getUser().getId();

        synchronized (userId.toString().intern()) {
            // 5.1.查询订单
            int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
            // 5.2.判断是否存在
            if (count > 0) {
                // 用户已经购买过了
                return Result.fail("用户已经购买过一次！");
            }

            // 6.扣减库存
            boolean success = seckillVoucherService.update()
                    .setSql("stock = stock - 1") // set stock = stock - 1
                    .eq("voucher_id", voucherId).gt("stock", 0) // where id = ? and stock > 0
                    .update();
            if (!success) {
                // 扣减失败
                return Result.fail("库存不足！");
            }

            // 7.创建订单
            VoucherOrder voucherOrder = new VoucherOrder();
            // 7.1.订单id
            long orderId = redisIdWorker.nextId("order");
            voucherOrder.setId(orderId);
            // 7.2.用户id
            voucherOrder.setUserId(userId);
            // 7.3.代金券id
            voucherOrder.setVoucherId(voucherId);
            save(voucherOrder);

            // 7.返回订单id
            return Result.ok(orderId);
        }
    }*/
}
