package agent

import (
	"context"
	"errors"
	"testing"

	gc "IM_backend/core/application/ports/cache/group"
	domain "IM_backend/core/domain/group"
)

type revokedRepo struct{ domain.GroupMemberRepository }

func (revokedRepo) HasAccess(context.Context, string, string) (bool, error) { return false, nil }

type staleMember struct {
	gc.GroupMemberCache
	deleted bool
}

func (*staleMember) GetMember(context.Context, string, string) (*gc.MemberState, bool, error) {
	return &gc.MemberState{Status: domain.Active}, true, nil
}
func (c *staleMember) DeleteMember(_ context.Context, id, user string) error {
	c.deleted = id == "7" && user == "2"
	return nil
}
func TestRevokedMembershipOverridesCache(t *testing.T) {
	c := &staleMember{}
	app := GroupAgentApplication{groupMemberRepository: revokedRepo{}, groupMemberCache: c}
	_, err := app.VerifyGroupAccess(context.Background(), "7", "2")
	if !errors.Is(err, ErrGroupAgentAccessDenied) || !c.deleted {
		t.Fatal(err)
	}
}
