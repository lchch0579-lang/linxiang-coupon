package com.linxiang.coupon.utils;

import cn.hutool.json.JSONUtil;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.linxiang.coupon.entity.Shop;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import static com.linxiang.coupon.utils.RedisConstants.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class CacheAuditTest {
    @Test void expiredRedisValueIsNotPinnedInLocalCacheAgain() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String,String> values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        Cache<String,Object> local = Caffeine.newBuilder().build();
        MultiLevelCacheService service = new MultiLevelCacheService();
        ReflectionTestUtils.setField(service,"stringRedisTemplate",redis);
        ReflectionTestUtils.setField(service,"shopLocalCache",local);
        Shop shop = new Shop(); shop.setId(1L); shop.setName("old");
        RedisData data = new RedisData(); data.setData(shop);
        data.setExpireTime(LocalDateTime.now().minusMinutes(1));
        when(values.get(CACHE_SHOP_KEY+1)).thenReturn(JSONUtil.toJsonStr(data));
        when(values.setIfAbsent(anyString(),anyString(),anyLong(),any(TimeUnit.class))).thenReturn(false);
        for(int i=0;i<2;i++) {
            Shop result = service.queryWithMultiLevel(CACHE_SHOP_KEY,1L,Shop.class,
                    id -> { throw new AssertionError("another rebuilder holds the lock"); },30L,TimeUnit.MINUTES);
            assertEquals("old",result.getName());
        }
        assertNull(local.getIfPresent(CACHE_SHOP_KEY+1));
        verify(values,times(2)).get(CACHE_SHOP_KEY+1);
    }

    @Test void shopEvictionClearsBothIncompatibleCacheFormats() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        Cache<String,Object> local = Caffeine.newBuilder().build();
        MultiLevelCacheService service = new MultiLevelCacheService();
        ReflectionTestUtils.setField(service,"stringRedisTemplate",redis);
        ReflectionTestUtils.setField(service,"shopLocalCache",local);
        local.put(CACHE_SHOP_KEY+1,new Shop());
        service.evict(CACHE_SHOP_KEY,1L);
        verify(redis).delete(Arrays.asList(CACHE_SHOP_KEY+1,CACHE_SHOP_BASELINE_KEY+1));
        assertNull(local.getIfPresent(CACHE_SHOP_KEY+1));
    }
}
