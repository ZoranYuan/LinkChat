package infragroup

import (
	"context"
	"errors"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	domaingroup "IM_backend/core/domain/group"
)

type GroupMemberRepository struct {
	db *gorm.DB
}

func NewGroupMemberRepository(db *gorm.DB) *GroupMemberRepository {
	return &GroupMemberRepository{
		db: db,
	}
}

func (r *GroupMemberRepository) WithTx(tx any) domaingroup.GroupMemberRepository {
	return &GroupMemberRepository{
		db: tx.(*gorm.DB),
	}
}

func (r *GroupMemberRepository) FindGroupMemberByUserIDAndGroupID(userID, groupID string) (*domaingroup.GroupMember, error) {
	var m GroupMemberModel
	if err := r.db.Where("user_id = ? AND group_id = ?", userID, groupID).
		First(&m).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, domaingroup.ErrMemberNotFound
		}

		return nil, err
	}

	return memberToDomain(m), nil
}

func (r *GroupMemberRepository) ListGroupMembersByGroupIDAndUserIDs(ctx context.Context, groupID string, userIDs []string) ([]*domaingroup.GroupMember, error) {
	if len(userIDs) == 0 {
		return []*domaingroup.GroupMember{}, nil
	}
	var rows []GroupMemberModel
	if err := r.db.WithContext(ctx).
		Joins("JOIN `groups` AS g ON g.group_id = group_members.group_id AND g.status = ?", domaingroup.Normal).
		Where("group_members.group_id = ? AND group_members.user_id IN ?", groupID, userIDs).
		Find(&rows).Error; err != nil {
		return nil, err
	}
	members := make([]*domaingroup.GroupMember, 0, len(rows))
	for _, row := range rows {
		members = append(members, memberToDomain(row))
	}
	return members, nil
}

func (r *GroupMemberRepository) ListAllGroupMembers(ctx context.Context, groupID string) ([]*domaingroup.GroupMember, error) {
	var rows []GroupMemberModel
	if err := r.db.WithContext(ctx).
		Select("group_id", "user_id", "status", "role").
		Where("group_id = ? AND status IN ?", groupID, []int{int(domaingroup.Active), int(domaingroup.Muted)}).
		Find(&rows).Error; err != nil {
		return nil, err
	}
	members := make([]*domaingroup.GroupMember, 0, len(rows))
	for _, row := range rows {
		members = append(members, memberToDomain(row))
	}
	return members, nil
}

func (r *GroupMemberRepository) ListActiveGroupIDsByUserID(userID string) ([]string, error) {
	var groupIDs []string
	err := r.db.Model(&GroupMemberModel{}).
		Where("user_id = ? AND status IN ?", userID, []int{int(domaingroup.Active), int(domaingroup.Muted)}).
		Pluck("group_id", &groupIDs).Error
	return groupIDs, err
}

func (r *GroupMemberRepository) JoinGroup(domain *domaingroup.GroupMember) (*domaingroup.GroupMember, error) {
	model := memberToModel(domain)

	res := r.db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{
			Name: "group_id",
		}, {
			Name: "user_id",
		},
		},
		DoNothing: true,
	}).Create(&model)

	if res.Error != nil {
		return nil, res.Error
	}

	if res.RowsAffected == 0 {
		return nil, domaingroup.ErrDuplicateCreation
	}

	return memberToDomain(model), nil
}

func (r *GroupMemberRepository) DeleteGroupMember(ctx context.Context, groupID, userID string) error {
	result := r.db.WithContext(ctx).Where("group_id = ? AND user_id = ?", groupID, userID).Delete(&GroupMemberModel{})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return domaingroup.ErrMemberNotFound
	}
	return nil
}

func (r *GroupMemberRepository) DeleteAll(ctx context.Context, id string) error {
	return r.db.WithContext(ctx).Where("group_id = ?", id).Delete(&GroupMemberModel{}).Error
}

// 即使 Redis 仍有旧的成员状态，也必须同时满足当前群有效且成员仍在群内。
func (r *GroupMemberRepository) HasAccess(ctx context.Context, id, user string) (bool, error) {
	var count int64
	err := r.db.WithContext(ctx).Model(&GroupMemberModel{}).
		Joins("JOIN `groups` AS g ON g.group_id = group_members.group_id AND g.status = ?", domaingroup.Normal).
		Where("group_members.group_id = ? AND group_members.user_id = ? AND group_members.status IN ?", id, user, []domaingroup.GroupMemberStatus{domaingroup.Active, domaingroup.Muted}).Count(&count).Error
	return count == 1, err
}
