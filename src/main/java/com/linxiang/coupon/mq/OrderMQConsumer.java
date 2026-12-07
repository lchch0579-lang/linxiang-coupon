package com.linxiang.coupon.mq;

import cn.hutool.json.JSONUtil;
import com.linxiang.coupon.entity.VoucherOrder;
import com.linxiang.coupon.service.IVoucherOrderService;
import com.linxiang.coupon.utils.RocketMQConstants;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;

/**
 * 秒杀订单消费者：消费 CREATE（异步落库）与 TIMEOUT（超时关单）消息
 * 消费失败返回 RECONSUME_LATER，由 RocketMQ 按重试间隔自动重投，配合业务幂等保证不丢单
 */
@Slf4j
@Component
public class OrderMQConsumer {

    @Value("${rocketmq.name-server}")
    private String nameServer;

    private final IVoucherOrderService voucherOrderService;

    public OrderMQConsumer(IVoucherOrderService voucherOrderService) {
        this.voucherOrderService = voucherOrderService;
    }

    private DefaultMQPushConsumer consumer;

    @PostConstruct
    public void init() throws Exception {
        consumer = new DefaultMQPushConsumer(RocketMQConstants.ORDER_CONSUMER_GROUP);
        consumer.setNamesrvAddr(nameServer);
        // 单条消费避免一批中某条失败时整批重投；失败超过上限后进入 RocketMQ DLQ。
        consumer.setConsumeMessageBatchMaxSize(1);
        // 重试延迟走延迟档位 3+重试次数：10s 30s 1m 2m 3m 4m 5m 6m，共约 21 分钟；
        // 8 次仍失败进入 %DLQ%order-consumer-group，由 OrderDeadLetterConsumer 落表告警。
        consumer.setMaxReconsumeTimes(RocketMQConstants.ORDER_MAX_RECONSUME_TIMES);
        // 消费者组首次启动时从最早位置消费；之后从上次消费位点续读
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.subscribe(RocketMQConstants.ORDER_TOPIC, "CREATE || TIMEOUT");
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                String tag = msg.getTags();
                String body = new String(msg.getBody(), StandardCharsets.UTF_8);
                if (msg.getReconsumeTimes() > 0) {
                    log.warn("订单消息重投, msgId={}, attempt={}, tag={}, body={}",
                            msg.getMsgId(), msg.getReconsumeTimes(), tag, body);
                }
                try {
                    if (RocketMQConstants.ORDER_TAG_CREATE.equals(tag)) {
                        VoucherOrder order = JSONUtil.toBean(body, VoucherOrder.class);
                        voucherOrderService.createOrderFromMQ(order);
                    } else if (RocketMQConstants.ORDER_TAG_TIMEOUT.equals(tag)) {
                        voucherOrderService.cancelTimeoutOrder(Long.valueOf(body));
                    } else {
                        log.warn("未知消息 Tag: {}", tag);
                    }
                } catch (Exception e) {
                    log.error("订单消息处理失败, tag={}, body={}", tag, body, e);
                    // 消费失败稍后重试；业务处理本身幂等，重复消费安全
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
        log.info("RocketMQ 消费者启动成功，订阅 {}/CREATE || TIMEOUT", RocketMQConstants.ORDER_TOPIC);
    }

    @PreDestroy
    public void destroy() {
        if (consumer != null) {
            consumer.shutdown();
        }
    }
}
