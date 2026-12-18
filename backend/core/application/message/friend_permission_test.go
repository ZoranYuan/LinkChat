package message

import (
	"context"
	"errors"
	"testing"

	conversationcache "IM_backend/core/application/ports/cache/conversation"
	domainconversation "IM_backend/core/domain/conversation"
	domainfriend "IM_backend/core/domain/friend"
)

type pairRepo struct {
	domainfriend.FriendRepository
	rows []*domainfriend.Friend
}

func (r *pairRepo) ListFriendsByUserPairs(_ context.Context, pairs []domainfriend.RelationPair) ([]*domainfriend.Friend, error) {
	if len(pairs) != 2 || pairs[0].UserID != "10" || pairs[0].FriendUserID != "20" || pairs[1].UserID != "20" || pairs[1].FriendUserID != "10" {
		panic("expected both directions")
	}
	return r.rows, nil
}
func TestPrivateSendRequiresBothFriendships(t *testing.T) {
	info := &conversationcache.ConversationInfo{ConversationType: int(domainconversation.PrivateChat), UserID1: "10", UserID2: "20"}
	repo := &pairRepo{}
	app := &MessageApplication{friendRepository: repo}
	app.config.Message.MemberQueryTimeoutSeconds = 2
	rows := []*domainfriend.Friend{{UserID: "10", FriendUserID: "20"}, {UserID: "20", FriendUserID: "10"}}
	for n := 2; n >= 0; n-- {
		repo.rows = rows[:n]
		for _, sender := range []string{"10", "20"} {
			err := app.authorizeSend(context.Background(), info, sender)
			if (n == 2 && err != nil) || (n < 2 && !errors.Is(err, ErrNotFriends)) {
				t.Fatalf("rows=%d sender=%s err=%v", n, sender, err)
			}
		}
	}
}
