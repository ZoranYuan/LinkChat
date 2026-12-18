package conversation

import (
	c "IM_backend/core/domain/conversation"
	f "IM_backend/core/domain/friend"
	g "IM_backend/core/domain/group"
	m "IM_backend/core/domain/message"
	u "IM_backend/core/domain/user"
	"context"
	"reflect"
	"testing"
)

type watermarkMembers struct {
	c.UserConversationRepository
	calls int
	t     *testing.T
}

func (w *watermarkMembers) ListUserConversationsByUserID(context.Context, string) ([]*c.UserConversation, error) {
	return []*c.UserConversation{{ConversationID: "11", LastReadSeq: 1}, {ConversationID: "12"}, {ConversationID: "13"}}, nil
}
func (w *watermarkMembers) ListPeerReadWatermarks(_ context.Context, peers map[string]string) (map[string]int64, error) {
	w.calls++
	if !reflect.DeepEqual(peers, map[string]string{"11": "2", "12": "3"}) {
		w.t.Fatalf("unexpected pairs %v", peers)
	}
	return map[string]int64{"11": 4, "12": 8, "13": 99}, nil
}

type watermarkConvs struct{ c.ConversationRepository }

func (watermarkConvs) ListConversationsByIDs(context.Context, []string) ([]*c.Conversation, error) {
	return []*c.Conversation{
		{ConversationID: "11", ConvType: c.PrivateChat, UserID1: "1", UserID2: "2", LatestSeq: 9},
		{ConversationID: "12", ConvType: c.PrivateChat, UserID1: "3", UserID2: "1", LatestSeq: 10},
		{ConversationID: "13", ConvType: c.GroupChat, GroupID: "5"}}, nil
}

type watermarkMessages struct{ m.MessageRepository }

func (watermarkMessages) GetLatestMessagesByConversationIDs(context.Context, []string) ([]*m.Message, error) {
	return nil, nil
}

type watermarkFriends struct{ f.FriendRepository }

func (watermarkFriends) ListFriendsByUserIDAndFriendUserIDs(context.Context, string, []string) ([]*f.Friend, error) {
	return []*f.Friend{{FriendUserID: "2"}, {FriendUserID: "3"}}, nil
}

type watermarkUsers struct{ u.UserRepository }

func (watermarkUsers) ListUsersByUserIDs([]string) ([]u.User, error) {
	return []u.User{{UserID: "2"}, {UserID: "3"}}, nil
}

type watermarkGroups struct{}

func (watermarkGroups) GetActiveGroups(context.Context, []string) (map[string]*g.Group, error) {
	return nil, nil
}
func TestPeerWatermarksOneBatch(t *testing.T) {
	members := &watermarkMembers{t: t}
	app := NewUserConversationApplication(members, watermarkConvs{}, watermarkMessages{}, watermarkFriends{}, watermarkUsers{}, nil, watermarkGroups{})
	items, err := app.GetUserConversationsByUserID(context.Background(), "1")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, item := range items {
		got[item.ConversationID] = item.ReadWatermark
	}
	if members.calls != 1 || !reflect.DeepEqual(got, map[string]int64{"11": 4, "12": 8, "13": 0}) {
		t.Fatalf("calls=%d watermarks=%v", members.calls, got)
	}
}
