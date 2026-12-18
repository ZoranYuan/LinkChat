-- MySQL 8，面向 2026-12-15 变更前的现有库，一次性执行。已运行新版 GORM 迁移的库无需重复执行。
-- 保留 messages 两个唯一键、inboxes 事件唯一键、friendships 和 user_conversations 的复合主键。
ALTER TABLE user_conversations ADD INDEX idx_uc_conv_user (conversation_id,user_id);
ALTER TABLE group_members
 ADD INDEX idx_gm_group_user (group_id,user_id,status,role),
 DROP INDEX idx_group_members_group_id;
