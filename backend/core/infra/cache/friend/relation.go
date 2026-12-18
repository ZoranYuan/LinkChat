package friend

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	friendcache "IM_backend/core/application/ports/cache/friend"
	"IM_backend/core/infra/cache/shared"
)

type FriendRelationCache struct {
	client *redis.Client
}

var _ friendcache.FriendRelationCache = (*FriendRelationCache)(nil)

func NewFriendRelationCache(client *redis.Client) *FriendRelationCache {
	return &FriendRelationCache{client: client}
}

func relationKey(userID, friendUserID string) string {
	return "im:friend:relation:" + userID + ":" + friendUserID
}

func (c *FriendRelationCache) Get(ctx context.Context, userID, friendUserID string) (*friendcache.Relation, bool, error) {
	data, err := c.client.Get(ctx, relationKey(userID, friendUserID)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var relation friendcache.Relation
	if err := json.Unmarshal(data, &relation); err != nil {
		return nil, false, err
	}
	return &relation, true, nil
}

func (c *FriendRelationCache) Set(ctx context.Context, userID, friendUserID string, relation *friendcache.Relation, ttl time.Duration, version string) error {
	data, err := json.Marshal(relation)
	if err != nil {
		return err
	}
	return shared.CheckFill(shared.Fill(ctx, c.client, versionKey(userID, friendUserID), relationKey(userID, friendUserID), version, data, ttl))
}

func (c *FriendRelationCache) Delete(ctx context.Context, userID, friendUserID string) error {
	return shared.Invalidate(ctx, c.client, versionKey(userID, friendUserID), relationKey(userID, friendUserID), relationKey(friendUserID, userID))
}
func versionKey(a, b string) string {
	if len(a) > len(b) || len(a) == len(b) && a > b {
		a, b = b, a
	}
	return "im:perm:ver:friend:" + a + ":" + b
}
func (c *FriendRelationCache) Version(ctx context.Context, a, b string) (string, error) {
	return shared.Version(ctx, c.client, versionKey(a, b))
}
