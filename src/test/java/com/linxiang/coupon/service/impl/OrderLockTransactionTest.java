package com.linxiang.coupon.service.impl;

import org.junit.jupiter.api.*;
import org.redisson.api.RLock;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import static org.mockito.Mockito.*;

class OrderLockTransactionTest {
    @AfterEach void cleanup() { TransactionSynchronizationManager.clear(); }
    @Test void retainsLockUntilTransactionCommits() {
        verifyCompletion(TransactionSynchronization.STATUS_COMMITTED);
    }
    @Test void alsoReleasesAfterRollback() {
        verifyCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
    }
    void verifyCompletion(int status) {
        RLock lock = mock(RLock.class);
        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        VoucherOrderServiceImpl.unlockAfterCompletion(lock);
        verify(lock, never()).unlock();
        TransactionSynchronizationManager.getSynchronizations().forEach(s -> s.afterCompletion(status));
        verify(lock, times(1)).unlock();
    }
    @Test void noTransactionReleasesImmediately() {
        RLock lock = mock(RLock.class); VoucherOrderServiceImpl.unlockAfterCompletion(lock); verify(lock).unlock();
    }
}
