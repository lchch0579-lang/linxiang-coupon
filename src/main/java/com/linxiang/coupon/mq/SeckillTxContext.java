package com.linxiang.coupon.mq;

import com.linxiang.coupon.entity.VoucherOrder;
import lombok.Data;

/**
 * 秒杀事务消息上下文：半消息本地事务执行后回填 Lua 结果，供接口层返回错误原因
 */
@Data
public class SeckillTxContext {

    private final VoucherOrder order;
    /** 本地事务还没执行：半消息没发出去（或 Broker 返回非 SEND_OK），Lua 一定没跑，Redis 未改动 */
    public static final long LUA_NOT_EXECUTED = -1L;
    /** Lua 执行抛异常（如 Redis 命令超时）：脚本可能已执行也可能没执行，结果未知，交给事务回查 */
    public static final long LUA_EXCEPTION = -2L;

    /**
     * Lua 返回码：0 成功；1 库存不足；2 重复下单；3 未开始；4 已结束；5 配置缺失；
     * -1 未执行（确定失败）；-2 执行异常（结果未知）。两种负值必须分开：
     * 前者可以直接告诉用户失败，后者只能返回 PENDING 等回查定论。
     */
    private long luaResult = LUA_NOT_EXECUTED;

    public SeckillTxContext(VoucherOrder order) {
        this.order = order;
    }
}
