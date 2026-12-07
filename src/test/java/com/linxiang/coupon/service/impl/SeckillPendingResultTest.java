package com.linxiang.coupon.service.impl;

import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.dto.UserDTO;
import com.linxiang.coupon.entity.VoucherOrder;
import com.linxiang.coupon.mq.RocketMQProducer;
import com.linxiang.coupon.mq.SeckillTxContext;
import com.linxiang.coupon.utils.RedisIdWorker;
import com.linxiang.coupon.utils.SeckillMode;
import com.linxiang.coupon.utils.UserHolder;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Map;

import static com.linxiang.coupon.utils.RedisConstants.SECKILL_QUEUE_KEY;
import static com.linxiang.coupon.utils.RedisConstants.SECKILL_QUEUE_OWNER_KEY;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * 秒杀接口必须把“确定成功”和“结果未知”分开：
 * SUCCESS = Lua 已扣库存并写事务标记；PENDING = 需要轮询；Lua 根本没执行 = 明确失败。
 */
class SeckillPendingResultTest {

    private static final long ORDER_ID = 9001L;
    private VoucherOrderServiceImpl service;
    private RocketMQProducer producer;
    private ValueOperations<String, String> values;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        service = new VoucherOrderServiceImpl();
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        producer = mock(RocketMQProducer.class);
        RedisIdWorker idWorker = mock(RedisIdWorker.class);
        when(idWorker.nextId("order")).thenReturn(ORDER_ID);
        ReflectionTestUtils.setField(service, "stringRedisTemplate", redis);
        ReflectionTestUtils.setField(service, "rocketMQProducer", producer);
        ReflectionTestUtils.setField(service, "redisIdWorker", idWorker);
        ReflectionTestUtils.setField(service, "seckillMode", "A");
        UserDTO user = new UserDTO();
        user.setId(100L);
        UserHolder.saveUser(user);
    }

    @AfterEach
    void tearDown() {
        UserHolder.removeUser();
    }

    private static SendResult sendOk() {
        SendResult r = new SendResult();
        r.setSendStatus(SendStatus.SEND_OK);
        return r;
    }

    /** 模拟 sendMessageInTransaction：先执行“本地事务”回填 Lua 结果，再返回或抛异常 */
    private void localTransaction(long luaResult, boolean thenThrow) throws Exception {
        when(producer.sendOrderCreateInTransaction(any(VoucherOrder.class), any(SeckillTxContext.class)))
                .thenAnswer(inv -> {
                    SeckillTxContext ctx = inv.getArgument(1);
                    ctx.setLuaResult(luaResult);
                    if (thenThrow) throw new MQClientException("after local transaction", null);
                    return sendOk();
                });
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> data(Result r) {
        return (Map<String, Object>) r.getData();
    }

    @Test
    void luaSuccessReturnsSuccessStatus() throws Exception {
        localTransaction(0L, false);
        Result r = service.seckillVoucher(7L);
        assertTrue(r.getSuccess());
        assertEquals(ORDER_ID, data(r).get("orderId"));
        assertEquals(SeckillMode.RESULT_SUCCESS, data(r).get("status"));
    }

    @Test
    void luaExceptionReturnsPendingAndKeepsWaiting() throws Exception {
        // Redis 超时：脚本可能执行了也可能没执行，监听器返回 UNKNOW 交给回查
        localTransaction(SeckillTxContext.LUA_EXCEPTION, false);
        Result r = service.seckillVoucher(7L);
        assertTrue(r.getSuccess(), "结果未知不能告诉用户失败，否则可能“显示失败但后台成单”");
        assertEquals(SeckillMode.RESULT_PENDING, data(r).get("status"));
        assertEquals(ORDER_ID, data(r).get("orderId"));
        // 只写过 WAITING，没有被改成任何终态
        verify(values).set(eq(SECKILL_QUEUE_KEY + ORDER_ID), eq(SeckillMode.QUEUE_WAITING), anyLong(), any());
        verify(values, never()).set(eq(SECKILL_QUEUE_KEY + ORDER_ID), startsWith("FAIL"), anyLong(), any());
        verify(values, never()).set(eq(SECKILL_QUEUE_KEY + ORDER_ID), eq(SeckillMode.QUEUE_SUCCESS), anyLong(), any());
    }

    @Test
    void sendExceptionBeforeLocalTransactionIsADefiniteFailure() throws Exception {
        // 半消息就没发出去：Lua 没执行，Redis 没扣库存也没写标记，回查也只会 ROLLBACK
        when(producer.sendOrderCreateInTransaction(any(), any()))
                .thenThrow(new MQClientException("send message Exception", null));
        Result r = service.seckillVoucher(7L);
        assertFalse(r.getSuccess());
        verify(values).set(eq(SECKILL_QUEUE_KEY + ORDER_ID), eq(SeckillMode.QUEUE_FAIL_SYSTEM), anyLong(), any());
    }

    @Test
    void exceptionAfterLocalTransactionRanIsPending() throws Exception {
        localTransaction(0L, true);
        Result r = service.seckillVoucher(7L);
        assertTrue(r.getSuccess());
        assertEquals(SeckillMode.RESULT_PENDING, data(r).get("status"));
    }

    @Test
    void nonOkSendStatusIsAFailure() throws Exception {
        SendResult flushTimeout = new SendResult();
        flushTimeout.setSendStatus(SendStatus.FLUSH_DISK_TIMEOUT);
        when(producer.sendOrderCreateInTransaction(any(), any())).thenReturn(flushTimeout);
        assertFalse(service.seckillVoucher(7L).getSuccess());
    }

    @Test
    void businessRejectionsStayFailures() throws Exception {
        localTransaction(2L, false);
        Result r = service.seckillVoucher(7L);
        assertFalse(r.getSuccess());
        assertEquals("不能重复下单", r.getErrorMsg());
    }

    @Test
    void modeBIsAlwaysPendingBecauseTheConsumerDecides() throws Exception {
        ReflectionTestUtils.setField(service, "seckillMode", "B");
        when(producer.sendOrderCreate(any())).thenReturn(sendOk());
        Result r = service.seckillVoucher(7L);
        assertTrue(r.getSuccess());
        assertEquals(SeckillMode.RESULT_PENDING, data(r).get("status"));
    }

    @Test
    void pollEndpointStillReportsWaitingForPendingOrder() throws Exception {
        localTransaction(SeckillTxContext.LUA_EXCEPTION, false);
        service.seckillVoucher(7L);
        when(values.get(SECKILL_QUEUE_OWNER_KEY + ORDER_ID)).thenReturn("100");
        when(values.get(SECKILL_QUEUE_KEY + ORDER_ID)).thenReturn(SeckillMode.QUEUE_WAITING);

        Result poll = service.getSeckillResult(ORDER_ID);
        assertTrue(poll.getSuccess());
        assertEquals(SeckillMode.QUEUE_WAITING, data(poll).get("status"));
        assertEquals(ORDER_ID, data(poll).get("orderId"));
    }
}
