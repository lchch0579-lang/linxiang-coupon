package com.linxiang.coupon.utils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import static com.linxiang.coupon.utils.RedisConstants.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** 布隆过滤器的「宁可少拦，不能误拦」：所有不确定的情况都必须放行。 */
class ShopBloomFilterTest {

    private ShopBloomFilter bloom;
    private StringRedisTemplate redis;
    private RedissonClient redisson;
    private RBloomFilter<Object> filter;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        bloom = new ShopBloomFilter();
        redis = mock(StringRedisTemplate.class);
        redisson = mock(RedissonClient.class);
        filter = mock(RBloomFilter.class);
        when(redisson.getBloomFilter(SHOP_BLOOM_KEY)).thenReturn(filter);
        ReflectionTestUtils.setField(bloom, "stringRedisTemplate", redis);
        ReflectionTestUtils.setField(bloom, "redissonClient", redisson);
    }

    @Test
    void passesEverythingUntilFilterIsFullyBuilt() {
        when(redis.hasKey(SHOP_BLOOM_READY_KEY)).thenReturn(false);
        assertTrue(bloom.mightContain(42L));
        verify(filter, never()).contains(any());
    }

    @Test
    void rejectsOnlyWhenReadyFilterSaysDefinitelyAbsent() {
        when(redis.hasKey(SHOP_BLOOM_READY_KEY)).thenReturn(true);
        when(filter.contains(1L)).thenReturn(true);
        when(filter.contains(999L)).thenReturn(false);
        assertTrue(bloom.mightContain(1L));
        assertFalse(bloom.mightContain(999L));
    }

    @Test
    void failsOpenWhenRedisIsDown() {
        when(redis.hasKey(SHOP_BLOOM_READY_KEY)).thenThrow(new RedisConnectionFailureException("down"));
        assertTrue(bloom.mightContain(1L));
    }

    @Test
    void failedAddInvalidatesWholeFilterSoNewShopIsNeverBlocked() {
        when(filter.add(7L)).thenThrow(new IllegalStateException("not initialized"));
        bloom.add(7L);
        verify(redis).delete(SHOP_BLOOM_READY_KEY);
    }

    @Test
    void disabledFilterNeverRejects() {
        ReflectionTestUtils.setField(bloom, "enabled", false);
        assertTrue(bloom.mightContain(999L));
        verifyNoInteractions(redis);
    }

    @Test
    void rebuildSkipsWhenAnotherInstanceHoldsTheLock() throws Exception {
        RLock lock = mock(RLock.class);
        when(redisson.getLock(SHOP_BLOOM_REBUILD_LOCK)).thenReturn(lock);
        when(redis.hasKey(SHOP_BLOOM_READY_KEY)).thenReturn(false);
        when(lock.tryLock(anyLong(), anyLong(), any())).thenReturn(false);

        assertFalse(bloom.rebuild(mock(ShopBloomFilter.ShopIdSource.class), false));
        verify(filter, never()).delete();
    }

    @Test
    void rebuildIsSkippedOnRestartWhenAlreadyReady() {
        when(redis.hasKey(SHOP_BLOOM_READY_KEY)).thenReturn(true);
        assertFalse(bloom.rebuild(mock(ShopBloomFilter.ShopIdSource.class), false));
        verify(redisson, never()).getLock(anyString());
    }
}
