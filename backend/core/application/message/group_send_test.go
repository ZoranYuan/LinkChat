package message

import (
	"context"
	"errors"
	"testing"
	"time"

	"IM_backend/configs"
	groupapp "IM_backend/core/application/group"
	cc "IM_backend/core/application/ports/cache/conversation"
	gc "IM_backend/core/application/ports/cache/group"
	conv "IM_backend/core/domain/conversation"
	domain "IM_backend/core/domain/group"
)

type sendAccessFixture struct {
	gc.GroupMemberCache
	gc.GroupInfoCache
	domain.GroupMemberRepository
	snapshot gc.AccessSnapshot
	dbStatus domain.GroupStatus
	missing  bool

	pipeline, groups, members                int
	infoWrites, memberWrites, negativeWrites int
}

func (f *sendAccessFixture) GetGroupAccess(context.Context, string, string) (gc.AccessSnapshot, error) {
	f.pipeline++
	return f.snapshot, nil
}
func (f *sendAccessFixture) FindGroupMemberByUserIDAndGroupID(string, string) (*domain.GroupMember, error) {
	f.members++
	if f.missing {
		return nil, domain.ErrMemberNotFound
	}
	return &domain.GroupMember{Status: domain.Active}, nil
}
func (f *sendAccessFixture) SetGroupInfo(_ context.Context, g *domain.Group, _ time.Duration, _ string) error {
	f.infoWrites++
	f.snapshot.Group = g
	return nil
}
func (f *sendAccessFixture) SetMember(_ context.Context, _, _ string, m *gc.MemberState, _ string) error {
	f.memberWrites++
	f.snapshot.Member = m
	f.snapshot.MemberHit = true
	return nil
}
func (f *sendAccessFixture) SetMemberNotFound(context.Context, string, string, string) error {
	f.negativeWrites++
	f.snapshot.MemberHit = true
	return nil
}

type sendGroupRepo struct {
	domain.GroupRepository
	f *sendAccessFixture
}

func (r sendGroupRepo) FindGroupByGroupID(ctx context.Context, id string) (*domain.Group, error) {
	r.f.groups++
	return &domain.Group{GroupID: id, Status: r.f.dbStatus}, nil
}

func TestSendAccessPipeline(t *testing.T) {
	normal := &domain.Group{GroupID: "7", Status: domain.Normal}
	active := &gc.MemberState{Status: domain.Active}
	for _, tc := range []struct {
		name            string
		group           *domain.Group
		member          *gc.MemberState
		hit, missing    bool
		status          domain.GroupStatus
		want            error
		groups, members int
	}{
		{"hot", normal, active, true, false, domain.Normal, nil, 0, 0},
		{"group miss", nil, active, true, false, domain.Normal, nil, 1, 0},
		{"member miss", normal, nil, false, false, domain.Normal, nil, 0, 1},
		{"cold", nil, nil, false, false, domain.Normal, nil, 1, 1},
		{"kicked", normal, nil, false, true, domain.Normal, ErrNotGroupMember, 0, 1},
		{"negative hit", normal, nil, true, true, domain.Normal, ErrNotGroupMember, 0, 0},
		{"muted", normal, &gc.MemberState{Status: domain.Muted}, true, false, domain.Normal, ErrForbidden, 0, 0},
		{"dissolved with old member", nil, active, true, false, domain.Dissolved, ErrNotGroupMember, 1, 0},
		{"dissolved skips member", nil, nil, false, false, domain.Dissolved, ErrNotGroupMember, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &sendAccessFixture{snapshot: gc.AccessSnapshot{Group: tc.group, Member: tc.member, MemberHit: tc.hit}, dbStatus: tc.status, missing: tc.missing}
			ga := groupapp.NewGroupApplication(sendGroupRepo{f: f}, nil, nil, nil, nil, f, nil, nil, configs.GroupConfig{}, nil, nil)
			ga.SetGroupInfoCache(f, time.Minute)
			app := MessageApplication{groupMemberCache: f, groupApplication: ga, groupMemberRepository: f}
			app.config.Message.MemberQueryTimeoutSeconds = 3
			for i := 0; i < 2; i++ {
				err := app.authorizeSend(context.Background(), &cc.ConversationInfo{ConversationType: int(conv.GroupChat), GroupID: "7"}, "2")
				if !errors.Is(err, tc.want) {
					t.Fatalf("got %v want %v", err, tc.want)
				}
			}
			if f.pipeline != 2 || f.groups != tc.groups || f.members != tc.members || f.infoWrites != tc.groups || f.memberWrites+f.negativeWrites != tc.members {
				t.Fatalf("pipeline=%d group queries=%d member queries=%d writes=%d/%d/%d", f.pipeline, f.groups, f.members, f.infoWrites, f.memberWrites, f.negativeWrites)
			}
		})
	}
}

func (*sendAccessFixture) InfoVersion(context.Context, string) (string, error)   { return "0", nil }
func (*sendAccessFixture) MemberVersion(context.Context, string) (string, error) { return "0", nil }
