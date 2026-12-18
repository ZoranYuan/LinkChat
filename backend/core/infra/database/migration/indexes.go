package migration

import (
	"strings"

	"gorm.io/gorm"
)

// PruneCoreIndexes 在新索引创建成功后执行。只删除列完全匹配的普通索引，
// 不依赖旧环境中的索引命名，也不触碰任何唯一约束。
func PruneCoreIndexes(db *gorm.DB) error {
	var rows []struct{ Tbl, Idx, Cols string }
	err := db.Raw(`SELECT table_name AS tbl,index_name AS idx,
 GROUP_CONCAT(column_name ORDER BY seq_in_index) AS cols
 FROM information_schema.statistics
 WHERE table_schema=DATABASE() AND table_name IN ('messages','group_members','friendships')
 AND non_unique=1 AND index_type='BTREE'
 GROUP BY table_name,index_name HAVING COUNT(*)=1`).Scan(&rows).Error
	if err != nil {
		return err
	}
	for _, row := range rows {
		switch row.Tbl + "." + row.Cols {
		case "messages.conversation_id":
			if !db.Migrator().HasIndex("messages", "uk_message_conv_seq") {
				continue
			}
		case "group_members.group_id":
			if !db.Migrator().HasIndex("group_members", "idx_gm_group_user") {
				continue
			}
		case "friendships.status", "friendships.is_deleted":
		default:
			continue
		}
		if err := db.Exec("ALTER TABLE `" + row.Tbl + "` DROP INDEX `" + strings.ReplaceAll(row.Idx, "`", "``") + "`").Error; err != nil {
			return err
		}
	}
	return nil
}
