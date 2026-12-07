package com.linxiang.coupon.service.impl;

import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.dto.UserDTO;
import com.linxiang.coupon.entity.Follow;
import com.linxiang.coupon.mapper.FollowMapper;
import com.linxiang.coupon.utils.UserHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** 关注：(user_id, follow_user_id) 唯一索引兜底重复关注；不能关注自己。 */
class FollowIdempotencyTest {

    private FollowServiceImpl service;
    private FollowMapper mapper;
    private SetOperations<String, String> sets;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        service = new FollowServiceImpl();
        mapper = mock(FollowMapper.class);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        sets = mock(SetOperations.class);
        when(redis.opsForSet()).thenReturn(sets);
        ReflectionTestUtils.setField(service, "baseMapper", mapper);
        ReflectionTestUtils.setField(service, "stringRedisTemplate", redis);
        UserDTO me = new UserDTO();
        me.setId(1L);
        UserHolder.saveUser(me);
    }

    @AfterEach
    void tearDown() {
        UserHolder.removeUser();
    }

    @Test
    void duplicateFollowIsTreatedAsAlreadyFollowed() {
        when(mapper.insert(any(Follow.class))).thenThrow(new DuplicateKeyException("uk_user_follow"));

        Result r = service.follow(2L, true);

        assertTrue(r.getSuccess(), "重复关注不应报错");
        verify(sets).add("follows:1", "2");
    }

    @Test
    void firstFollowInsertsAndWritesRedis() {
        when(mapper.insert(any(Follow.class))).thenReturn(1);

        assertTrue(service.follow(2L, true).getSuccess());

        verify(mapper).insert(any(Follow.class));
        verify(sets).add("follows:1", "2");
    }

    @Test
    void cannotFollowSelf() {
        Result r = service.follow(1L, true);

        assertFalse(r.getSuccess());
        verify(mapper, never()).insert(any(Follow.class));
        verifyNoInteractions(sets);
    }
}
