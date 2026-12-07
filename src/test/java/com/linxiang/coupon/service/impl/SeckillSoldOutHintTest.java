package com.linxiang.coupon.service.impl;

import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.dto.UserDTO;
import com.linxiang.coupon.entity.VoucherOrder;
import com.linxiang.coupon.mq.RocketMQProducer;
import com.linxiang.coupon.mq.SeckillTxContext;
import com.linxiang.coupon.utils.RedisIdWorker;
import com.linxiang.coupon.utils.UserHolder;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** 售罄快速失败：Lua 返回库存不足后，提示有效期内不再生成订单号、不再发事务半消息；过期后重新以 Lua 为准。 */
class SeckillSoldOutHintTest {

    private VoucherOrderServiceImpl service;
    private RocketMQProducer producer;
    private RedisIdWorker idWorker;
    private final AtomicLong luaResult = new AtomicLong(1);

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        service = new VoucherOrderServiceImpl();
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        producer = mock(RocketMQProducer.class);
        idWorker = mock(RedisIdWorker.class);
        when(idWorker.nextId("order")).thenReturn(9001L, 9002L, 9003L, 9004L);
        when(producer.sendOrderCreateInTransaction(any(VoucherOrder.class), any(SeckillTxContext.class)))
                .thenAnswer(inv -> {
                    SeckillTxContext ctx = inv.getArgument(1);
                    ctx.setLuaResult(luaResult.get());
                    SendResult r = new SendResult();
                    r.setSendStatus(SendStatus.SEND_OK);
                    return r;
                });
        ReflectionTestUtils.setField(service, "stringRedisTemplate", redis);
        ReflectionTestUtils.setField(service, "rocketMQProducer", producer);
        ReflectionTestUtils.setField(service, "redisIdWorker", idWorker);
        ReflectionTestUtils.setField(service, "soldOutHintMs", 200L);
        UserDTO user = new UserDTO();
        user.setId(100L);
        UserHolder.saveUser(user);
    }

    @AfterEach
    void tearDown() {
        UserHolder.removeUser();
    }

    @Test
    void afterSoldOutLaterRequestsFailFastWithoutTransactionMessage() throws Exception {
        Result first = service.seckillVoucher(7L);
        assertFalse(first.getSuccess());
        assertEquals("库存不足", first.getErrorMsg());

        for (int i = 0; i < 5; i++) {
            Result r = service.seckillVoucher(7L);
            assertFalse(r.getSuccess());
            assertEquals("库存不足", r.getErrorMsg());
        }
        // 只有第一次真正走了事务消息，后面 5 次在入口就被拒了
        verify(producer, times(1)).sendOrderCreateInTransaction(any(), any());
        verify(idWorker, times(1)).nextId("order");
    }

    @Test
    void hintIsPerVoucher() throws Exception {
        service.seckillVoucher(7L);
        luaResult.set(0);
        assertTrue(service.seckillVoucher(8L).getSuccess(), "别的券不受影响");
        verify(producer, times(2)).sendOrderCreateInTransaction(any(), any());
    }

    @Test
    void hintExpiresAndLuaDecidesAgain() throws Exception {
        service.seckillVoucher(7L);
        Thread.sleep(250);
        luaResult.set(0);   // 关单回补后又有库存了
        assertTrue(service.seckillVoucher(7L).getSuccess(), "提示过期后应重新以 Lua 结果为准");
        verify(producer, times(2)).sendOrderCreateInTransaction(any(), any());
    }
}
