package com.linxiang.coupon.service;

import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.entity.VoucherOrder;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 *  服务类
 * </p>
 */
public interface IVoucherOrderService extends IService<VoucherOrder> {

    /**
     * 秒杀下单。成功受理时 data = {orderId, status}：
     * status=SUCCESS 资格已确定（订单异步落库）；status=PENDING 结果未知，需轮询 getSeckillResult。
     * 明确失败（库存不足/重复/未开始/已结束/系统繁忙）时 success=false。
     */
    Result seckillVoucher(Long voucherId);

    Result payOrder(Long orderId);

    /** 取消超时未支付订单（RocketMQ 延迟消息触发，回补库存） */
    void cancelTimeoutOrder(Long orderId);

    /** MQ 异步落库创建订单（幂等） */
    void createOrderFromMQ(VoucherOrder voucherOrder);

    /**
     * 事务消息本地事务：执行 Lua（库存+一人一单+事务标记）
     * @return 0 成功；1 库存不足；2 重复下单；3 未开始；4 已结束；5 配置缺失
     */
    long executeSeckillLocalTransaction(Long voucherId, Long userId, Long orderId);

    /** 事务回查：判断 seckill:txn:{orderId} 是否存在 */
    boolean hasSeckillTxnMarker(Long orderId);

    /** 更新异步秒杀结果，供事务回查与消费者共享。 */
    void markSeckillStatus(Long orderId, String status);

    /** 重试数据库已提交但 Redis 尚未完成的库存回补 Outbox。 */
    void retryPendingStockSync(int limit);

    /**
     * 查询秒杀异步结果（方案 B 为主；方案 A 成功时无排队状态，可查订单表兜底）
     * @return data 含 orderId、status（WAITING/SUCCESS/FAIL_*）
     */
    Result getSeckillResult(Long orderId);
}
