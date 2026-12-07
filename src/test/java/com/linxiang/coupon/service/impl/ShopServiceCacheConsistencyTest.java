package com.linxiang.coupon.service.impl;

import com.linxiang.coupon.entity.Shop;
import com.linxiang.coupon.mapper.ShopMapper;
import com.linxiang.coupon.utils.MultiLevelCacheService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.List;

import static com.linxiang.coupon.utils.RedisConstants.CACHE_SHOP_KEY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ShopServiceCacheConsistencyTest {

    @AfterEach
    void clearTransactionContext() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
        TransactionSynchronizationManager.setActualTransactionActive(false);
    }

    @Test
    void evictsCacheOnlyAfterDatabaseTransactionCommits() {
        ShopServiceImpl service = new ShopServiceImpl();
        ShopMapper mapper = mock(ShopMapper.class);
        MultiLevelCacheService cache = mock(MultiLevelCacheService.class);
        ReflectionTestUtils.setField(service, "baseMapper", mapper);
        ReflectionTestUtils.setField(service, "multiLevelCache", cache);
        when(mapper.updateById(any(Shop.class))).thenReturn(1);

        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        Shop shop = new Shop();
        shop.setId(1L);

        service.update(shop);

        verify(cache, never()).evict(CACHE_SHOP_KEY, 1L);
        List<TransactionSynchronization> callbacks =
                TransactionSynchronizationManager.getSynchronizations();
        callbacks.forEach(TransactionSynchronization::afterCommit);
        verify(cache).evict(CACHE_SHOP_KEY, 1L);
    }

    @Test
    void missingShopDoesNotEvictCache() {
        ShopServiceImpl service = new ShopServiceImpl();
        ShopMapper mapper = mock(ShopMapper.class);
        MultiLevelCacheService cache = mock(MultiLevelCacheService.class);
        ReflectionTestUtils.setField(service, "baseMapper", mapper);
        ReflectionTestUtils.setField(service, "multiLevelCache", cache);
        when(mapper.updateById(any(Shop.class))).thenReturn(0);

        Shop shop = new Shop();
        shop.setId(404L);
        service.update(shop);

        verify(cache, never()).evict(CACHE_SHOP_KEY, 404L);
    }
}
