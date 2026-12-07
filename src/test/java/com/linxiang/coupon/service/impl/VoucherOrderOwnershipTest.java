package com.linxiang.coupon.service.impl;

import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.dto.UserDTO;
import com.linxiang.coupon.entity.VoucherOrder;
import com.linxiang.coupon.utils.UserHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import static com.linxiang.coupon.utils.RedisConstants.SECKILL_QUEUE_OWNER_KEY;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class VoucherOrderOwnershipTest {

    @Mock
    private StringRedisTemplate redisTemplate;
    @Mock
    private ValueOperations<String, String> valueOperations;

    private VoucherOrderServiceImpl service;

    @BeforeEach
    void setUp() {
        service = spy(new VoucherOrderServiceImpl());
        ReflectionTestUtils.setField(service, "stringRedisTemplate", redisTemplate);
        UserDTO user = new UserDTO();
        user.setId(100L);
        UserHolder.saveUser(user);
    }

    @AfterEach
    void tearDown() {
        UserHolder.removeUser();
    }

    @Test
    void rejectsReadingAnotherUsersQueuedOrder() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(SECKILL_QUEUE_OWNER_KEY + 9001L)).thenReturn("200");

        Result result = service.getSeckillResult(9001L);

        assertFalse(result.getSuccess());
        verify(service, never()).getById(anyLong());
    }

    @Test
    void rejectsPayingAnotherUsersOrderBeforeStateMutation() {
        VoucherOrder order = new VoucherOrder();
        order.setId(9001L);
        order.setUserId(200L);
        doReturn(order).when(service).getById(9001L);

        Result result = service.payOrder(9001L);

        assertFalse(result.getSuccess());
    }

    @Test
    void allowsOwnerToReadWaitingStatus() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(SECKILL_QUEUE_OWNER_KEY + 9001L)).thenReturn("100");
        when(valueOperations.get("seckill:queue:" + 9001L)).thenReturn("WAITING");

        Result result = service.getSeckillResult(9001L);

        assertTrue(result.getSuccess());
    }
}
