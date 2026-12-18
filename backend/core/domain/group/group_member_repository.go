package domaingroup

import (
	"context"
)

type GroupMemberRepository interface {
	DeleteAll(context.Context, string) error
	HasAccess(context.Context, string, string) (bool, error)
	JoinGroup(*GroupMember) (*GroupMember, error)
	WithTx(any) GroupMemberRepository
	FindGroupMemberByUserIDAndGroupID(string, string) (*GroupMember, error)
	ListGroupMembersByGroupIDAndUserIDs(context.Context, string, []string) ([]*GroupMember, error)
	ListAllGroupMembers(context.Context, string) ([]*GroupMember, error)
	ListActiveGroupIDsByUserID(userID string) ([]string, error)
	DeleteGroupMember(context.Context, string, string) error
}
