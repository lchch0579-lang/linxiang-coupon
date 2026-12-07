package com.linxiang.coupon.service.impl;

import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.entity.Shop;
import com.linxiang.coupon.mapper.ShopMapper;
import com.linxiang.coupon.utils.MultiLevelCacheService;
import com.linxiang.coupon.utils.ShopBloomFilter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.HyperLogLogOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.linxiang.coupon.utils.RedisConstants.SHOP_UV_TTL_DAYS;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ShopBloomAndUvTest {

    private ShopServiceImpl service;
    private ShopMapper mapper;
    private MultiLevelCacheService cache;
    private ShopBloomFilter bloom;
    private StringRedisTemplate redis;
    private HyperLogLogOperations<String, String> hll;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        service = new ShopServiceImpl();
        mapper = mock(ShopMapper.class);
        cache = mock(MultiLevelCacheService.class);
        bloom = mock(ShopBloomFilter.class);
        redis = mock(StringRedisTemplate.class);
        hll = mock(HyperLogLogOperations.class);
        when(redis.opsForHyperLogLog()).thenReturn(hll);
        ReflectionTestUtils.setField(service, "baseMapper", mapper);
        ReflectionTestUtils.setField(service, "multiLevelCache", cache);
        ReflectionTestUtils.setField(service, "shopBloomFilter", bloom);
        ReflectionTestUtils.setField(service, "stringRedisTemplate", redis);
    }

    @AfterEach
    void clearTransactionContext() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
        TransactionSynchronizationManager.setActualTransactionActive(false);
    }

    @Test
    void definitelyAbsentIdNeverReachesRedisCacheOrDatabase() {
        when(bloom.mightContain(999L)).thenReturn(false);
        assertFalse(service.queryById(999L).getSuccess());
        verify(cache, never()).queryWithMultiLevel(anyString(), any(), any(), any(), anyLong(), any());
        verifyNoInteractions(mapper);
    }

    @Test
    void localCacheHitSkipsBloomFilterEntirely() {
        Shop shop = new Shop();
        shop.setId(1L);
        when(cache.peekLocal(anyString(), eq(1L))).thenReturn(shop);
        assertTrue(service.queryById(1L).getSuccess());
        verifyNoInteractions(bloom, mapper);
        verify(cache, never()).queryWithMultiLevel(anyString(), any(), any(), any(), anyLong(), any());
    }

    @Test
    void possiblyPresentIdGoesThroughMultiLevelCache() {
        when(bloom.mightContain(1L)).thenReturn(true);
        Shop shop = new Shop();
        shop.setId(1L);
        when(cache.queryWithMultiLevel(anyString(), eq(1L), eq(Shop.class), any(), anyLong(), any())).thenReturn(shop);
        assertTrue(service.queryById(1L).getSuccess());
    }

    @Test
    void newShopEntersBloomFilterOnlyAfterCommit() {
        when(mapper.insert(any(Shop.class))).thenAnswer(inv -> {
            ((Shop) inv.getArgument(0)).setId(77L);
            return 1;
        });
        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);

        Result r = service.saveShop(new Shop());

        assertEquals(77L, r.getData());
        verify(bloom, never()).add(anyLong());
        TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
        verify(bloom).add(77L);
    }

    @Test
    void uvKeyGetsTtlOnlyWhenHyperLogLogChanged() {
        when(hll.add(anyString(), eq("u:1"))).thenReturn(1L).thenReturn(0L);
        service.recordUv(5L, "u:1");
        service.recordUv(5L, "u:1");
        verify(redis, times(1)).expire(startsWith("uv:shop:5:"), eq(SHOP_UV_TTL_DAYS), eq(TimeUnit.DAYS));
    }

    @Test
    void uvFailureDoesNotBreakShopDetail() {
        when(hll.add(anyString(), any())).thenThrow(new RedisConnectionFailureException("down"));
        assertDoesNotThrow(() -> service.recordUv(5L, "u:1"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void queryUvReturnsDailyCountsAndDedupedUnion() {
        when(hll.size(anyString())).thenReturn(2L);
        when(hll.size(anyString(), anyString(), anyString())).thenReturn(3L);
        Result r = service.queryUv(5L, 3);
        Map<String, Object> body = (Map<String, Object>) r.getData();
        assertEquals(3, ((Map<String, Long>) body.get("daily")).size());
        assertEquals(3L, body.get("uniqueVisitors"));
    }

    @Test
    void queryUvRejectsOutOfRangeDays() {
        assertFalse(service.queryUv(5L, 0).getSuccess());
        assertFalse(service.queryUv(5L, 32).getSuccess());
    }
}
