package group

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"IM_backend/configs"
	groupcache "IM_backend/core/application/ports/cache/group"
	domaingroup "IM_backend/core/domain/group"
	sharedcache "IM_backend/core/infra/cache/shared"
)

var _ groupcache.GroupMemberCache = (*GroupMemberCache)(nil)

type GroupMemberCache struct {
	store  *sharedcache.Store
	config configs.MessageConfig
}

func NewGroupMemberCache(client *redis.Client, config configs.MessageConfig) *GroupMemberCache {
	return &GroupMemberCache{store: sharedcache.NewStore(client), config: config}
}

type groupMemberEntry struct {
	Found     bool   `json:"found"`
	Status    int    `json:"status,omitempty"`
	Role      int    `json:"role,omitempty"`
	MuteUntil *int64 `json:"muteUntil,omitempty"`
}

func (c *GroupMemberCache) GetMember(
	ctx context.Context,
	groupID, userID string,
) (*groupcache.MemberState, bool, error) {
	key := GroupMemberKey(groupID, userID)
	cmd := c.store.Client().Get(ctx, key)
	state, _, err := decodeMember(cmd)
	if err != nil && cmd.Err() == nil {
		_ = c.store.Client().Del(ctx, key).Err()
	}
	return state, state != nil, err
}

func decodeMember(cmd *redis.StringCmd) (*groupcache.MemberState, bool, error) {
	data, err := cmd.Bytes()
	if err == redis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}

	var entry groupMemberEntry
	if err := json.Unmarshal(data, &entry); err != nil {
		return nil, false, fmt.Errorf("解析群聊成员缓存失败：%w", err)
	}
	if !entry.Found {
		return nil, true, nil
	}
	return &groupcache.MemberState{
		Status:    domaingroup.GroupMemberStatus(entry.Status),
		Role:      domaingroup.Role(entry.Role),
		MuteUntil: entry.MuteUntil,
	}, true, nil
}

func (c *GroupMemberCache) SetMember(
	ctx context.Context,
	groupID, userID string,
	state *groupcache.MemberState, version string,
) error {
	if state == nil {
		return fmt.Errorf("群聊成员状态不能为空")
	}
	if c.config.GroupMemberStateTTLSeconds <= 0 {
		return fmt.Errorf("成员状态缓存 TTL 必须大于 0")
	}
	entry := groupMemberEntry{
		Found: true, Status: int(state.Status), Role: int(state.Role),
		MuteUntil: state.MuteUntil,
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return sharedcache.CheckFill(sharedcache.Fill(ctx, c.store.Client(), versionKey(groupID), GroupMemberKey(groupID, userID), version, data,
		time.Duration(c.config.GroupMemberStateTTLSeconds)*time.Second))
}

func (c *GroupMemberCache) SetMemberNotFound(ctx context.Context, groupID, userID, version string) error {
	if c.config.GroupMemberNegativeTTLSeconds <= 0 {
		return fmt.Errorf("成员负缓存 TTL 必须大于 0")
	}
	entry := groupMemberEntry{Found: false}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return sharedcache.CheckFill(sharedcache.Fill(ctx, c.store.Client(), versionKey(groupID), GroupMemberKey(groupID, userID), version, data, time.Duration(c.config.GroupMemberNegativeTTLSeconds)*time.Second))
}

func (c *GroupMemberCache) MemberVersion(ctx context.Context, id string) (string, error) {
	return sharedcache.Version(ctx, c.store.Client(), versionKey(id))
}
func (c *GroupMemberCache) InvalidateMembership(ctx context.Context, id, user string) error {
	return sharedcache.Invalidate(ctx, c.store.Client(), versionKey(id), GroupInfoKey(id), GroupMemberKey(id, user))
}

// DeleteMember 只清理历史访问发现的残留，不改变群权限。
func (c *GroupMemberCache) DeleteMember(ctx context.Context, id, user string) error {
	return c.store.Client().Del(ctx, GroupMemberKey(id, user)).Err()
}

// GetGroupAccess 在同一次网络往返中读取两个独立的 Key。
// 单个 GET 返回 redis.Nil 时，另一项的结果仍然可用。
func (c *GroupMemberCache) GetGroupAccess(ctx context.Context, groupID, userID string) (groupcache.AccessSnapshot, error) {
	var snapshot groupcache.AccessSnapshot
	pipe := c.store.Client().Pipeline()
	info := pipe.Get(ctx, GroupInfoKey(groupID))
	member := pipe.Get(ctx, GroupMemberKey(groupID, userID))
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return snapshot, err
	}
	data, err := info.Bytes()
	if errors.Is(err, redis.Nil) {
		err = nil
	} else if err == nil {
		var group domaingroup.Group
		if err = json.Unmarshal(data, &group); err == nil {
			if group.GroupID == groupID {
				snapshot.Group = &group
			} else {
				err = errors.New("群信息缓存 ID 不匹配")
			}
		}
	}
	var memberErr error
	snapshot.Member, snapshot.MemberHit, memberErr = decodeMember(member)
	return snapshot, errors.Join(err, memberErr)
}
