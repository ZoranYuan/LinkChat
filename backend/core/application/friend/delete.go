package friend

import (
	"context"
	"errors"
	"strconv"

	permission "IM_backend/core/application/ports/cache"
	friendcache "IM_backend/core/application/ports/cache/friend"
	domainfriend "IM_backend/core/domain/friend"
)

var (
	ErrInvalidFriendID  = errors.New("好友 ID 无效或不能删除自己")
	ErrRelationConflict = domainfriend.ErrNotFriends
)

func (fa *FriendApplication) DeleteFriend(ctx context.Context, userID, friendID string) error {
	id, err := strconv.ParseInt(friendID, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != friendID || userID == "" || userID == friendID {
		return ErrInvalidFriendID
	}
	if err := fa.txManager.WithinTransaction(ctx, func(tx any) error {
		return fa.friendRepository.WithTx(tx).DeletePair(ctx, userID, friendID)
	}); err != nil {
		return err
	}

	invalidateFriend(ctx, fa.friendRelationCache, userID, friendID)
	return nil
}

func invalidateFriend(ctx context.Context, cache friendcache.FriendRelationCache, a, b string) {
	if cache == nil {
		return
	}
	permission.Invalidate(ctx, "friend", func(c context.Context) error { return cache.Delete(c, a, b) }, "user", a, "friend", b)
}
