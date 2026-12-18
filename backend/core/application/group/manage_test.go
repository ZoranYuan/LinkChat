package group

import (
	"context"
	"errors"
	"slices"
	"testing"

	gc "IM_backend/core/application/ports/cache/group"
	conv "IM_backend/core/domain/conversation"
	domain "IM_backend/core/domain/group"
)

type managementFixture struct {
	domain.GroupRepository
	events    []string
	commitErr error
}

func (f *managementFixture) WithinTransaction(_ context.Context, fn func(any) error) error {
	if err := fn(f); err != nil {
		return err
	}
	if f.commitErr != nil {
		return f.commitErr
	}
	f.events = append(f.events, "commit")
	return nil
}
func (f *managementFixture) WithTx(tx any) domain.GroupRepository { return tx.(*managementFixture) }
func (f *managementFixture) LockActive(_ context.Context, id string) (*domain.Group, error) {
	if id != "7" {
		return nil, ErrGroupNotFound
	}
	return &domain.Group{GroupID: id, OwnerUserID: "1", Status: domain.Normal}, nil
}
func (f *managementFixture) DecrementMemberCount(context.Context, string, int) (bool, error) {
	f.events = append(f.events, "decrement")
	return true, nil
}
func (f *managementFixture) Dissolve(context.Context, string) error {
	f.events = append(f.events, "dissolve")
	return nil
}

type mockMembers struct {
	domain.GroupMemberRepository
	f *managementFixture
}

func (m mockMembers) WithTx(any) domain.GroupMemberRepository { return m }
func (m mockMembers) FindGroupMemberByUserIDAndGroupID(user, id string) (*domain.GroupMember, error) {
	if user != "2" {
		return nil, ErrNotGroupMember
	}
	return domain.NewGroupMember(user, id, domain.RegularUser), nil
}
func (m mockMembers) DeleteGroupMember(_ context.Context, id, user string) error {
	m.f.events = append(m.f.events, "delete:"+id+":"+user)
	return nil
}
func (m mockMembers) DeleteAll(context.Context, string) error {
	m.f.events = append(m.f.events, "deleteAll")
	return nil
}

type mockConversations struct{ conv.ConversationRepository }

func (c mockConversations) WithTx(any) conv.ConversationRepository { return c }
func (c mockConversations) FindConversationByGroupID(_ context.Context, id string) (*conv.Conversation, error) {
	return conv.NewGroupConversation("8", id), nil
}

type mockLinks struct {
	conv.UserConversationRepository
	f *managementFixture
}

func (c mockLinks) WithTx(any) conv.UserConversationRepository { return c }
func (c mockLinks) DelUserConversation(_ context.Context, user, id string) error {
	c.f.events = append(c.f.events, "unlink:"+user+":"+id)
	return nil
}
func (c mockLinks) DeleteByConversation(_ context.Context, id string) error {
	c.f.events = append(c.f.events, "unlinkAll:"+id)
	return nil
}

type mockCache struct {
	gc.GroupMemberCache
	gc.GroupInfoCache
	gc.GroupCache
	GroupSessions
	f *managementFixture
}

func (c mockCache) InvalidateMembership(_ context.Context, id, user string) error {
	c.f.events = append(c.f.events, "member:"+id+":"+user, "info:"+id)
	return nil
}
func (c mockCache) DeleteGroupInfo(_ context.Context, id string) error {
	c.f.events = append(c.f.events, "info:"+id)
	return nil
}
func (c mockCache) DeleteInviteCode(_ context.Context, id string) error {
	c.f.events = append(c.f.events, "invite:"+id)
	return nil
}
func (c mockCache) RemoveOnlineMember(id, user string) {
	c.f.events = append(c.f.events, "detach:"+id+":"+user)
}
func (c mockCache) RemoveOnlineGroup(id string) { c.f.events = append(c.f.events, "detachAll:"+id) }

func TestManageGroup(t *testing.T) {
	failure := errors.New("commit failed")
	for _, tc := range []struct {
		name, actor, target string
		commit, want        error
		events              []string
	}{
		{"kick", "1", "2", nil, nil, []string{"delete:7:2", "decrement", "unlink:2:8", "commit", "detach:7:2", "member:7:2", "info:7"}},
		{"non-owner kick", "2", "1", nil, ErrPermissionDenied, nil},
		{"self", "1", "1", nil, ErrSelfKick, nil},
		{"missing", "1", "3", nil, ErrNotGroupMember, nil},
		{"kick rollback", "1", "2", failure, failure, []string{"delete:7:2", "decrement", "unlink:2:8"}},
		{"non-owner dissolve", "2", "", nil, ErrPermissionDenied, nil},
		{"dissolve", "1", "", nil, nil, []string{"dissolve", "deleteAll", "unlinkAll:8", "commit", "detachAll:7", "info:7", "invite:7"}},
		{"dissolve rollback", "1", "", failure, failure, []string{"dissolve", "deleteAll", "unlinkAll:8"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &managementFixture{commitErr: tc.commit}
			c := mockCache{f: f}
			app := GroupApplication{groupRepository: f, txManager: f, groupMemberRepository: mockMembers{f: f}, conversationRepository: mockConversations{}, userConversationRepository: mockLinks{f: f}, groupCache: c, groupInfoCache: c, groupMemberCache: c, sessions: c}
			var err error
			if tc.target == "" {
				err = app.Dissolve(context.Background(), tc.actor, "7")
			} else {
				err = app.Kick(context.Background(), tc.actor, "7", tc.target)
			}
			if !errors.Is(err, tc.want) || !slices.Equal(tc.events, f.events) {
				t.Fatalf("err=%v events=%v", err, f.events)
			}
		})
	}
}
