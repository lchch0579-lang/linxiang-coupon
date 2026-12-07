package com.linxiang.coupon.mq;

import com.linxiang.coupon.entity.MqDeadLetter;
import com.linxiang.coupon.utils.RocketMQConstants;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * 订单死信消费者：订阅 %DLQ%order-consumer-group，把超过最大重试次数的消息落到
 * tb_mq_dead_letter 并打 [ALERT][DLQ] 告警，等人工处理。
 * <p>
 * 不在这里自动重放业务：进死信说明已经连续失败 8 次，再自动重试只会继续失败；
 * 是否重放、怎么修数据由人决定。落表以原始 msgId 唯一索引幂等，死信重复投递只留一行。
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "rocketmq.dlq-consumer.enabled", havingValue = "true", matchIfMissing = true)
public class OrderDeadLetterConsumer {

    @Value("${rocketmq.name-server}")
    private String nameServer;

    @Resource
    private DeadLetterRecorder deadLetterRecorder;

    private DefaultMQPushConsumer consumer;

    @PostConstruct
    public void init() throws Exception {
        consumer = new DefaultMQPushConsumer(RocketMQConstants.ORDER_DLQ_CONSUMER_GROUP);
        consumer.setNamesrvAddr(nameServer);
        consumer.setConsumeMessageBatchMaxSize(1);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.subscribe(RocketMQConstants.ORDER_DLQ_TOPIC, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> handle(msgs));
        consumer.start();
        log.info("死信消费者启动成功，订阅 {}", RocketMQConstants.ORDER_DLQ_TOPIC);
    }

    /** 落表成功（含重复）才确认；数据库不可用时稍后重试，死信不能在这里再丢一次。 */
    ConsumeConcurrentlyStatus handle(List<MessageExt> msgs) {
        for (MessageExt msg : msgs) {
            try {
                MqDeadLetter letter = toDeadLetter(msg);
                if (deadLetterRecorder.record(letter)) {
                    // reconsumeTimes 在死信里是“首次 + 重试”的累计失败次数（maxReconsumeTimes=8 时为 9）
                    log.error("[ALERT][DLQ] 订单消息累计消费失败 {} 次，已进入死信并落表待人工处理, msgId={}, topic={}, tags={}, keys={}, body={}",
                            msg.getReconsumeTimes(), letter.getMsgId(), letter.getTopic(),
                            letter.getTags(), letter.getMsgKeys(), letter.getBody());
                }
            } catch (Exception e) {
                log.error("死信落表失败，稍后重试, msgId={}", msg.getMsgId(), e);
                return ConsumeConcurrentlyStatus.RECONSUME_LATER;
            }
        }
        return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
    }

    static MqDeadLetter toDeadLetter(MessageExt msg) {
        // msgId 取 UNIQ_KEY：生产者生成，重试、转入死信都不变，适合作幂等键
        String msgId = msg.getMsgId();
        if (msgId == null) {
            msgId = msg.getProperty(MessageConst.PROPERTY_ORIGIN_MESSAGE_ID);
        }
        // 死信消息的 topic 是 %DLQ%...，原始 topic 在 RETRY_TOPIC 属性里
        String originTopic = msg.getProperty(MessageConst.PROPERTY_RETRY_TOPIC);
        if (originTopic == null) {
            originTopic = msg.getTopic();
        }
        byte[] body = msg.getBody();
        return new MqDeadLetter()
                .setMsgId(msgId)
                .setTopic(originTopic)
                .setTags(msg.getTags())
                .setMsgKeys(msg.getKeys())
                .setBody(body == null ? null : new String(body, StandardCharsets.UTF_8))
                .setReconsumeTimes(msg.getReconsumeTimes())
                .setReason("消费重试超过 maxReconsumeTimes=" + RocketMQConstants.ORDER_MAX_RECONSUME_TIMES
                        + "，进入 " + RocketMQConstants.ORDER_DLQ_TOPIC)
                .setHandled(0);
    }

    @PreDestroy
    public void destroy() {
        if (consumer != null) {
            consumer.shutdown();
        }
    }
}
