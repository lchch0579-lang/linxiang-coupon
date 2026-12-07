package com.linxiang.coupon.mq;

import com.linxiang.coupon.entity.VoucherOrder;
import com.linxiang.coupon.service.IVoucherOrderService;
import com.linxiang.coupon.utils.SeckillMode;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SeckillTransactionListenerTest {

    @Mock
    private IVoucherOrderService voucherOrderService;

    @InjectMocks
    private SeckillTransactionListener listener;

    private VoucherOrder order;

    @BeforeEach
    void setUp() {
        order = new VoucherOrder()
                .setId(1001L)
                .setUserId(10L)
                .setVoucherId(20L)
                .setSeckillMode(SeckillMode.A);
    }

    @Test
    void commitsWhenLuaReservationSucceeds() {
        when(voucherOrderService.executeSeckillLocalTransaction(20L, 10L, 1001L)).thenReturn(0L);

        LocalTransactionState state = listener.executeLocalTransaction(
                new Message(), new SeckillTxContext(order));

        assertEquals(LocalTransactionState.COMMIT_MESSAGE, state);
        verify(voucherOrderService, never()).markSeckillStatus(anyLong(), anyString());
    }

    @Test
    void rollsBackAndPublishesFailureWhenStockIsMissing() {
        when(voucherOrderService.executeSeckillLocalTransaction(20L, 10L, 1001L)).thenReturn(1L);

        LocalTransactionState state = listener.executeLocalTransaction(
                new Message(), new SeckillTxContext(order));

        assertEquals(LocalTransactionState.ROLLBACK_MESSAGE, state);
        verify(voucherOrderService).markSeckillStatus(1001L, SeckillMode.QUEUE_FAIL_STOCK);
    }

    @Test
    void rollsBackWhenCampaignHasEnded() {
        when(voucherOrderService.executeSeckillLocalTransaction(20L, 10L, 1001L)).thenReturn(4L);

        LocalTransactionState state = listener.executeLocalTransaction(
                new Message(), new SeckillTxContext(order));

        assertEquals(LocalTransactionState.ROLLBACK_MESSAGE, state);
        verify(voucherOrderService).markSeckillStatus(1001L, SeckillMode.QUEUE_FAIL_ENDED);
    }

    @Test
    void redisExceptionIsUnknownAndDistinguishableFromNotExecuted() {
        when(voucherOrderService.executeSeckillLocalTransaction(20L, 10L, 1001L))
                .thenThrow(new org.springframework.dao.QueryTimeoutException("redis timeout"));
        SeckillTxContext ctx = new SeckillTxContext(order);
        assertEquals(SeckillTxContext.LUA_NOT_EXECUTED, ctx.getLuaResult());

        LocalTransactionState state = listener.executeLocalTransaction(new Message(), ctx);

        assertEquals(LocalTransactionState.UNKNOW, state);
        assertEquals(SeckillTxContext.LUA_EXCEPTION, ctx.getLuaResult());
        // 结果未知时不写任何终态，等回查
        verify(voucherOrderService, never()).markSeckillStatus(anyLong(), anyString());
    }

    @Test
    void transactionCheckUsesRedisMarkerAsFinalDecision() {
        MessageExt message = new MessageExt();
        message.setBody(cn.hutool.json.JSONUtil.toJsonStr(order).getBytes(StandardCharsets.UTF_8));
        when(voucherOrderService.hasSeckillTxnMarker(1001L)).thenReturn(true, false);

        assertEquals(LocalTransactionState.COMMIT_MESSAGE, listener.checkLocalTransaction(message));
        assertEquals(LocalTransactionState.ROLLBACK_MESSAGE, listener.checkLocalTransaction(message));
        verify(voucherOrderService).markSeckillStatus(1001L, SeckillMode.QUEUE_FAIL_SYSTEM);
    }
}
