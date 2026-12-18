package friend

import (
	"context"
	"time"
)

type Relation struct {
	Exists  bool   `json:"exists"`
	Status  int    `json:"status"`
	Remarks string `json:"remarks"`
}

type FriendRelationCache interface {
	Version(ctx context.Context, a, b string) (string, error)
	Get(ctx context.Context, userID, friendUserID string) (*Relation, bool, error)
	Set(ctx context.Context, userID, friendUserID string, relation *Relation, ttl time.Duration, version string) error
	// Delete 通过一次 Pipeline 清理双向好友关系缓存。
	Delete(ctx context.Context, userID, friendUserID string) error
}
