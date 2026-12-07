package com.linxiang.coupon.mq;

import cn.hutool.json.JSONUtil;
import com.linxiang.coupon.entity.VoucherOrder;
import com.linxiang.coupon.service.IVoucherOrderService;
import com.linxiang.coupon.utils.SeckillMode;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.nio.charset.StandardCharsets;

/**
 * 秒杀事务消息监听：半消息落盘后执行 Lua；异常未上报时由 Broker 回查事务标记
 */
@Slf4j
@Component
public class SeckillTransactionListener implements TransactionListener {

    @Resource
    private IVoucherOrderService voucherOrderService;

    @Override
    public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
        SeckillTxContext ctx = (SeckillTxContext) arg;
        VoucherOrder order = ctx.getOrder();
        try {
            long result = voucherOrderService.executeSeckillLocalTransaction(
                    order.getVoucherId(), order.getUserId(), order.getId());
            ctx.setLuaResult(result);
            if (result == 0) {
                return LocalTransactionState.COMMIT_MESSAGE;
            }
            // 库存不足 / 重复：半消息丢弃，不投递
            voucherOrderService.markSeckillStatus(
                    order.getId(),
                    SeckillMode.statusForLuaResult(result));
            return LocalTransactionState.ROLLBACK_MESSAGE;
        } catch (Exception e) {
            log.error("秒杀本地事务执行异常, orderId={}", order.getId(), e);
            ctx.setLuaResult(SeckillTxContext.LUA_EXCEPTION);
            // 未知：Redis 超时时脚本可能已经执行。交给 Broker 回查：有标记 COMMIT，无标记 ROLLBACK
            return LocalTransactionState.UNKNOW;
        }
    }

    @Override
    public LocalTransactionState checkLocalTransaction(MessageExt msg) {
        try {
            VoucherOrder order = JSONUtil.toBean(
                    new String(msg.getBody(), StandardCharsets.UTF_8), VoucherOrder.class);
            if (order.getId() == null) {
                log.warn("事务回查消息体缺少 orderId，回滚");
                return LocalTransactionState.ROLLBACK_MESSAGE;
            }
            boolean exists = voucherOrderService.hasSeckillTxnMarker(order.getId());
            if (exists) {
                log.info("事务回查：标记存在，COMMIT, orderId={}", order.getId());
                return LocalTransactionState.COMMIT_MESSAGE;
            }
            log.info("事务回查：标记不存在，ROLLBACK, orderId={}", order.getId());
            voucherOrderService.markSeckillStatus(order.getId(), SeckillMode.QUEUE_FAIL_SYSTEM);
            return LocalTransactionState.ROLLBACK_MESSAGE;
        } catch (Exception e) {
            log.error("事务回查异常，返回 UNKNOW 等待下次回查", e);
            return LocalTransactionState.UNKNOW;
        }
    }
}
