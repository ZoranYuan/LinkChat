package group

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	groupcache "IM_backend/core/application/ports/cache/group"
	domaingroup "IM_backend/core/domain/group"
	keycache "IM_backend/core/infra/cache/key"
	sharedcache "IM_backend/core/infra/cache/shared"
)

var _ groupcache.GroupInfoCache = (*GroupInfoCache)(nil)

type GroupInfoCache struct {
	store *sharedcache.Store
}

func NewGroupInfoCache(client *redis.Client) *GroupInfoCache {
	return &GroupInfoCache{store: sharedcache.NewStore(client)}
}

func (c *GroupInfoCache) GetGroupInfo(ctx context.Context, groupID string) (*domaingroup.Group, bool, error) {
	if groupID == "" {
		return nil, false, errors.New("群聊 ID 不能为空")
	}
	if c == nil || c.store == nil || c.store.Client() == nil {
		return nil, false, errors.New("群聊基础信息缓存未配置")
	}
	var group domaingroup.Group
	found, err := c.store.GetJSON(ctx, GroupInfoKey(groupID), &group)
	if err != nil || !found {
		return nil, found, err
	}
	if group.GroupID == "" || group.GroupID != groupID {
		return nil, false, errors.New("群聊基础信息缓存中的群聊 ID 无效")
	}
	return &group, true, nil
}

func (c *GroupInfoCache) GetGroupInfos(ctx context.Context, groupIDs []string) (map[string]*domaingroup.Group, error) {
	groups := make(map[string]*domaingroup.Group, len(groupIDs))
	if len(groupIDs) == 0 {
		return groups, nil
	}
	keys := make([]string, len(groupIDs))
	for i, groupID := range groupIDs {
		keys[i] = GroupInfoKey(groupID)
	}
	values, err := c.store.Client().MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	for i, value := range values {
		if value == nil {
			continue
		}
		data, ok := value.(string)
		if !ok {
			continue
		}
		var group domaingroup.Group
		if err := json.Unmarshal([]byte(data), &group); err != nil {
			return nil, err
		}
		if group.GroupID == groupIDs[i] {
			groups[group.GroupID] = &group
		}
	}
	return groups, nil
}

func (c *GroupInfoCache) SetGroupInfo(ctx context.Context, group *domaingroup.Group, ttl time.Duration, version string) error {
	if group == nil || group.GroupID == "" {
		return errors.New("群聊基础信息不能为空")
	}
	if ttl <= 0 {
		return errors.New("群聊基础信息缓存 TTL 必须大于 0")
	}
	if c == nil || c.store == nil || c.store.Client() == nil {
		return errors.New("群聊基础信息缓存未配置")
	}
	data, err := json.Marshal(group)
	if err != nil {
		return err
	}
	return sharedcache.CheckFill(sharedcache.Fill(ctx, c.store.Client(), versionKey(group.GroupID), GroupInfoKey(group.GroupID), version, data, ttl))
}

func (c *GroupInfoCache) SetGroupInfos(ctx context.Context, groups []*domaingroup.Group, ttl time.Duration, versions map[string]string) error {
	if ttl <= 0 {
		return errors.New("群聊基础信息缓存 TTL 必须大于 0")
	}
	items := make(map[string][]byte, len(groups))
	for _, group := range groups {
		if group == nil || group.GroupID == "" {
			continue
		}
		data, err := json.Marshal(group)
		if err != nil {
			return err
		}
		items[group.GroupID] = data
	}
	cmds := make([]*redis.Cmd, 0, len(items))
	_, err := c.store.Client().Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for id, data := range items {
			cmds = append(cmds, sharedcache.Fill(ctx, pipe, versionKey(id), GroupInfoKey(id), versions[id], data, ttl))
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, cmd := range cmds {
		if err := sharedcache.CheckFill(cmd); err != nil {
			return err
		}
	}
	return nil
}

func (c *GroupInfoCache) DeleteGroupInfo(ctx context.Context, groupID string) error {
	if groupID == "" {
		return errors.New("群聊 ID 不能为空")
	}
	if c == nil || c.store == nil || c.store.Client() == nil {
		return errors.New("群聊基础信息缓存未配置")
	}
	return sharedcache.Invalidate(ctx, c.store.Client(), versionKey(groupID), GroupInfoKey(groupID))
}

func GroupInfoKey(groupID string) string {
	return keycache.GroupInfo(groupID)
}

// 群资料和成员共享版本，解散时一次递增即可阻止所有在途成员回填。
func versionKey(id string) string { return "im:perm:ver:group:" + id }
func (c *GroupInfoCache) InfoVersion(ctx context.Context, id string) (string, error) {
	return sharedcache.Version(ctx, c.store.Client(), versionKey(id))
}
func (c *GroupInfoCache) InfoVersions(ctx context.Context, ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = versionKey(id)
	}
	vals, err := c.store.Client().MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	versions := make(map[string]string, len(ids))
	for i, id := range ids {
		v, _ := vals[i].(string)
		if v == "" {
			v = "0"
		}
		versions[id] = v
	}
	return versions, nil
}
