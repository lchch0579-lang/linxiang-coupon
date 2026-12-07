package com.linxiang.coupon.utils;

/**
 * RocketMQ 消息队列常量
 */
public class RocketMQConstants {

    public static final String NAME_SERVER = "127.0.0.1:9876";

    /** 秒杀订单 Topic */
    public static final String ORDER_TOPIC = "order-seckill-topic";
    /** 创建订单消息 Tag */
    public static final String ORDER_TAG_CREATE = "CREATE";
    /** 超时关单消息 Tag（延迟消息，到点触发） */
    public static final String ORDER_TAG_TIMEOUT = "TIMEOUT";

    public static final String ORDER_PRODUCER_GROUP = "seckill-producer-group";
    /** 事务消息生产者组（与普通生产者组区分，Broker 按组回查） */
    public static final String ORDER_TX_PRODUCER_GROUP = "seckill-tx-producer-group";
    public static final String ORDER_CONSUMER_GROUP = "order-consumer-group";
    /** 订单消费最多重试次数；超过后 Broker 把消息转入死信 Topic（%DLQ%+消费者组） */
    public static final int ORDER_MAX_RECONSUME_TIMES = 8;
    /** 订单消费者组的死信 Topic。RocketMQ 4.x 自动创建的 DLQ 权限是 2（只写不可读），
     *  部署时需用 mqadmin updateTopic -p 6 预建，死信消费者才能读到（见 compose 的 mq-init） */
    public static final String ORDER_DLQ_TOPIC = "%DLQ%" + ORDER_CONSUMER_GROUP;
    /** 死信消费者组：只负责把死信落表 + 告警，不做业务重放 */
    public static final String ORDER_DLQ_CONSUMER_GROUP = "order-dlq-consumer-group";

    /**
     * 超时关单延迟档位 15 = 15 分钟。RocketMQ 默认第 15 档是 20 分钟，所以 deploy 下的 broker.conf
     * 都显式配置了 messageDelayLevel：保留默认 18 档，只把第 15 档从 20m 改成 15m。
     * 消费重试用的是第 3+重试次数 档（最多 8 次 → 第 3~10 档，10s~6m），改第 15 档不影响重试节奏。
     * 如果连到没改配置的 Broker，延迟会变成 20 分钟，但对账任务按 15 分钟兜底关单，行为仍正确，只是晚到的消息会被 CAS 跳过。
     */
    public static final int ORDER_TIMEOUT_DELAY_LEVEL = 15;
    /** 与第 15 档一致的关单时长（分钟），对账兜底用同一个值 */
    public static final int ORDER_TIMEOUT_MINUTES = 15;
}
