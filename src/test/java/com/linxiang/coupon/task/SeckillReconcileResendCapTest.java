package com.linxiang.coupon.task;

import com.linxiang.coupon.entity.MqDeadLetter;
import com.linxiang.coupon.entity.VoucherOrder;
import com.linxiang.coupon.mq.DeadLetterRecorder;
import com.linxiang.coupon.mq.RocketMQProducer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** 对账补发 CREATE 有上限：超过后告警、写人工处理表、停止补发。 */
class SeckillReconcileResendCapTest {

    private SeckillReconcileTask task;
    private RocketMQProducer producer;
    private DeadLetterRecorder recorder;
    private StringRedisTemplate redis;
    private ValueOperations<String, String> values;
    private final AtomicLong counter = new AtomicLong();
    private static final String KEY = "seckill:reconcile:resend:7:100";
    private static final String GAP_KEY = "seckill:reconcile:resend:gap:7:100";

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        task = new SeckillReconcileTask();
        producer = mock(RocketMQProducer.class);
        recorder = mock(DeadLetterRecorder.class);
        redis = mock(StringRedisTemplate.class);
        values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        when(values.increment(KEY)).thenAnswer(inv -> counter.incrementAndGet());
        when(values.decrement(KEY)).thenAnswer(inv -> counter.decrementAndGet());
        // 默认每轮都已过补发间隔；间隔未到的情况单独测
        when(values.setIfAbsent(eq(GAP_KEY), anyString(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        ReflectionTestUtils.setField(task, "rocketMQProducer", producer);
        ReflectionTestUtils.setField(task, "deadLetterRecorder", recorder);
        ReflectionTestUtils.setField(task, "stringRedisTemplate", redis);
        ReflectionTestUtils.setField(task, "maxResend", 3);
    }

    @Test
    void resendsAtMostCapTimesThenRecordsOnceAndStops() throws Exception {
        for (int round = 0; round < 10; round++) {
            task.resendCreate(7L, "100", 9001L);
        }
        verify(producer, times(3)).sendOrderCreate(any(VoucherOrder.class));
        ArgumentCaptor<MqDeadLetter> letter = ArgumentCaptor.forClass(MqDeadLetter.class);
        verify(recorder, times(1)).record(letter.capture());
        assertEquals("RECONCILE:7:100", letter.getValue().getMsgId());
        assertEquals("9001", letter.getValue().getMsgKeys());
        assertTrue(letter.getValue().getBody().contains("9001"));
        // 每轮都续期计数：只要还被对账扫到，计数就不会过期后重新开始补发
        verify(redis, times(10)).expire(KEY, 7L, TimeUnit.DAYS);
    }

    @Test
    void sendFailuresStillCountTowardsTheCap() throws Exception {
        when(producer.sendOrderCreate(any())).thenThrow(new RuntimeException("broker down"));
        for (int round = 0; round < 6; round++) {
            task.resendCreate(7L, "100", 9001L);
        }
        verify(producer, times(3)).sendOrderCreate(any());
        verify(recorder, times(1)).record(any());
    }

    @Test
    void failedRecordIsRetriedNextRoundWithoutResending() throws Exception {
        when(recorder.record(any())).thenThrow(new RuntimeException("db down")).thenReturn(true);
        for (int round = 0; round < 5; round++) {
            task.resendCreate(7L, "100", 9001L);
        }
        // 第 4 轮落表失败、计数退回；第 5 轮重新落表成功。补发次数仍然只有 3
        verify(producer, times(3)).sendOrderCreate(any());
        verify(recorder, times(2)).record(any());
    }

    @Test
    void missingCounterSkipsSendInsteadOfBecomingUnbounded() throws Exception {
        when(values.increment(KEY)).thenReturn(null);
        task.resendCreate(7L, "100", 9001L);
        verify(producer, never()).sendOrderCreate(any());
    }

    @Test
    void withinResendIntervalSkipsWithoutCountingOrSending() throws Exception {
        // 上一条补发可能还在 MQ 重试中：间隔未到时既不发也不计数，不会提前耗光次数、误报
        when(values.setIfAbsent(eq(GAP_KEY), anyString(), anyLong(), any(TimeUnit.class))).thenReturn(false);
        for (int round = 0; round < 10; round++) {
            task.resendCreate(7L, "100", 9001L);
        }
        verify(producer, never()).sendOrderCreate(any());
        verify(values, never()).increment(KEY);
        verify(recorder, never()).record(any());
    }

    @Test
    void resendIntervalIsLongerThanMqRetryWindow() {
        Object interval = ReflectionTestUtils.getField(new SeckillReconcileTask(), "resendIntervalMinutes");
        assertTrue(((Long) interval) > 22, "间隔必须大于消费重试进死信的约 21 分钟");
    }
}
