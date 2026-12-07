package com.linxiang.coupon.utils;

/**
 * 秒杀方案模式与排队状态（双写策略可切换）
 */
public final class SeckillMode {

    private SeckillMode() {
    }

    /** 方案 A：入口 Lua 预扣库存 + 事务消息，适合中小流量 / 要同步结果 */
    public static final String A = "A";
    /** 方案 B：入口只限流入队，校验下沉消费者，适合超大洪峰削峰 */
    public static final String B = "B";

    public static final String QUEUE_WAITING = "WAITING";
    public static final String QUEUE_SUCCESS = "SUCCESS";
    public static final String QUEUE_FAIL_STOCK = "FAIL_STOCK";
    public static final String QUEUE_FAIL_REPEAT = "FAIL_REPEAT";
    public static final String QUEUE_FAIL_SYSTEM = "FAIL_SYSTEM";
    public static final String QUEUE_FAIL_NOT_STARTED = "FAIL_NOT_STARTED";
    public static final String QUEUE_FAIL_ENDED = "FAIL_ENDED";

    /**
     * 秒杀接口 data.status：SUCCESS = 已拿到资格、事务消息必然提交，订单会异步落库；
     * PENDING = 结果未知（Redis 超时 / 发送异常 / 方案 B 排队），客户端必须用 orderId
     * 轮询 /voucher-order/seckill/result/{orderId}，直到 SUCCESS 或 FAIL_*，不能当成抢到。
     */
    public static final String RESULT_SUCCESS = "SUCCESS";
    public static final String RESULT_PENDING = "PENDING";

    /** Lua 统一返回码：0成功、1无库存、2重复、3未开始、4已结束、其他为配置/系统异常。 */
    public static String statusForLuaResult(long result) {
        if (result == 1L) {
            return QUEUE_FAIL_STOCK;
        }
        if (result == 2L) {
            return QUEUE_FAIL_REPEAT;
        }
        if (result == 3L) {
            return QUEUE_FAIL_NOT_STARTED;
        }
        if (result == 4L) {
            return QUEUE_FAIL_ENDED;
        }
        return QUEUE_FAIL_SYSTEM;
    }
}
