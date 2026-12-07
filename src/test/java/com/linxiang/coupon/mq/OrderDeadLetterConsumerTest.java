package com.linxiang.coupon.mq;

import com.linxiang.coupon.entity.MqDeadLetter;
import com.linxiang.coupon.mapper.MqDeadLetterMapper;
import com.linxiang.coupon.utils.RocketMQConstants;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.common.message.MessageAccessor;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** 死信落表：按原始 msgId 幂等；数据库不可用时不确认，等待重投。 */
class OrderDeadLetterConsumerTest {

    private OrderDeadLetterConsumer consumer;
    private MqDeadLetterMapper mapper;
    /** 模拟 uk_dead_letter_msg_id 唯一索引 */
    private final Map<String, MqDeadLetter> table = new ConcurrentHashMap<>();

    @BeforeEach
    void setUp() {
        mapper = mock(MqDeadLetterMapper.class);
        when(mapper.insert(any(MqDeadLetter.class))).thenAnswer(inv -> {
            MqDeadLetter row = inv.getArgument(0);
            if (table.putIfAbsent(row.getMsgId(), row) != null) {
                throw new DuplicateKeyException("Duplicate entry for key uk_dead_letter_msg_id");
            }
            return 1;
        });
        DeadLetterRecorder recorder = new DeadLetterRecorder();
        ReflectionTestUtils.setField(recorder, "mqDeadLetterMapper", mapper);
        consumer = new OrderDeadLetterConsumer();
        ReflectionTestUtils.setField(consumer, "deadLetterRecorder", recorder);
    }

    private MessageExt deadLetter(String uniqKey) {
        MessageExt msg = new MessageExt();
        msg.setTopic(RocketMQConstants.ORDER_DLQ_TOPIC);
        msg.setTags(RocketMQConstants.ORDER_TAG_CREATE);
        msg.setKeys("9001");
        msg.setBody("{\"id\":9001,\"userId\":100,\"voucherId\":7}".getBytes(StandardCharsets.UTF_8));
        msg.setReconsumeTimes(8);
        // RETRY_TOPIC 是系统属性，Broker 把消息转入重试/死信 Topic 时写入原 Topic
        MessageAccessor.putProperty(msg, MessageConst.PROPERTY_RETRY_TOPIC, RocketMQConstants.ORDER_TOPIC);
        msg.setMsgId(uniqKey);
        return msg;
    }

    @Test
    void persistsDeadLetterWithOriginalTopicAndIsIdempotentByMsgId() {
        MessageExt msg = deadLetter("UNIQ-1");

        assertEquals(ConsumeConcurrentlyStatus.CONSUME_SUCCESS, consumer.handle(Collections.singletonList(msg)));
        // 同一条死信再投一次（例如确认前进程崩溃）：撞唯一索引，视为成功，不新增行
        assertEquals(ConsumeConcurrentlyStatus.CONSUME_SUCCESS, consumer.handle(Collections.singletonList(msg)));

        assertEquals(1, table.size());
        MqDeadLetter row = table.get("UNIQ-1");
        assertEquals(RocketMQConstants.ORDER_TOPIC, row.getTopic());
        assertEquals("CREATE", row.getTags());
        assertEquals("9001", row.getMsgKeys());
        assertEquals(8, row.getReconsumeTimes());
        assertEquals(0, row.getHandled());
        assertTrue(row.getBody().contains("\"voucherId\":7"));
        assertTrue(row.getReason().contains(RocketMQConstants.ORDER_DLQ_TOPIC));
        verify(mapper, times(2)).insert(any(MqDeadLetter.class));
    }

    @Test
    void differentMessagesAreBothRecorded() {
        consumer.handle(Collections.singletonList(deadLetter("UNIQ-1")));
        consumer.handle(Collections.singletonList(deadLetter("UNIQ-2")));
        assertEquals(2, table.size());
    }

    @Test
    void databaseFailureAsksBrokerToRedeliver() {
        when(mapper.insert(any(MqDeadLetter.class))).thenThrow(new QueryTimeoutException("mysql down"));
        assertEquals(ConsumeConcurrentlyStatus.RECONSUME_LATER,
                consumer.handle(Collections.singletonList(deadLetter("UNIQ-3"))));
        assertTrue(table.isEmpty());
    }

    @Test
    void dlqTopicIsDerivedFromOrderConsumerGroup() {
        assertEquals("%DLQ%order-consumer-group", RocketMQConstants.ORDER_DLQ_TOPIC);
    }
}
