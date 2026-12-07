-- 2026-11-29 给关注表加唯一索引，防止同一个人重复关注同一个人。
-- 已有数据里可能有重复记录，先删掉多余的（每组只保留 id 最小的一条），再加索引。
DELETE f1 FROM tb_follow f1
JOIN tb_follow f2
  ON f1.user_id = f2.user_id
 AND f1.follow_user_id = f2.follow_user_id
 AND f1.id > f2.id;

ALTER TABLE tb_follow
  ADD UNIQUE INDEX uk_user_follow (user_id, follow_user_id);
