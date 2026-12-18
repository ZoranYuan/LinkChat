-- 仅用于已安装旧版会话时间索引的库。确认旧版应用停止依赖该字段后执行一次。
ALTER TABLE user_conversations
 DROP INDEX idx_uc_user_time,
 DROP COLUMN last_msg_time;
