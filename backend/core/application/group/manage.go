package group

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	conversationapp "IM_backend/core/application/conversation"
	permission "IM_backend/core/application/ports/cache"
	domain "IM_backend/core/domain/group"
)

var ErrOwnerLeave = errors.New("群主不能退出群聊，请解散群聊")
var ErrSelfKick = errors.New("不能移出自己")
var ErrInvalidName = errors.New("群名须为 1 至 32 个字符")

func (ra *GroupApplication) Kick(ctx context.Context, actor, id, target string) error {
	return ra.remove(ctx, actor, id, target, true)
}

func (ra *GroupApplication) remove(ctx context.Context, actor, id, target string, kick bool) error {
	err := ra.changeMembership(ctx, id, func(tx any) error {
		groups := ra.groupRepository.WithTx(tx)
		group, err := groups.LockActive(ctx, id)
		if err != nil {
			return err
		}
		if kick {
			if err := group.RequireOwner(actor); err != nil {
				return err
			}
			if actor == target {
				return ErrSelfKick
			}
		} else if actor == group.OwnerUserID {
			return ErrOwnerLeave
		}
		members := ra.groupMemberRepository.WithTx(tx)
		member, err := members.FindGroupMemberByUserIDAndGroupID(target, id)
		if err != nil {
			return err
		}
		if member == nil {
			return ErrNotGroupMember
		}
		if member.Role == domain.HomeOwner {
			return ErrPermissionDenied
		}
		if err := member.Leave(); err != nil {
			return ErrNotGroupMember
		}
		conv, err := ra.conversationRepository.WithTx(tx).FindConversationByGroupID(ctx, id)
		if err != nil {
			return err
		}
		if conv == nil {
			return conversationapp.ErrConversationNotFound
		}
		if err := members.DeleteGroupMember(ctx, id, target); err != nil {
			return err
		}
		updated, err := groups.DecrementMemberCount(ctx, id, int(domain.Normal))
		if err != nil {
			return err
		}
		if !updated {
			return ErrConcurrentUpdate
		}
		return ra.userConversationRepository.WithTx(tx).DelUserConversation(ctx, target, conv.ConversationID)
	}, func() { ra.sessions.RemoveOnlineMember(id, target) })
	if err != nil {
		return err
	}
	ra.invalidateGroupMember(ctx, id, target)
	return nil
}

func (ra *GroupApplication) Dissolve(ctx context.Context, actor, id string) error {
	err := ra.changeMembership(ctx, id, func(tx any) error {
		groups := ra.groupRepository.WithTx(tx)
		group, err := groups.LockActive(ctx, id)
		if err != nil {
			return err
		}
		if err := group.RequireOwner(actor); err != nil {
			return err
		}
		conv, err := ra.conversationRepository.WithTx(tx).FindConversationByGroupID(ctx, id)
		if err != nil {
			return err
		}
		if conv == nil {
			return conversationapp.ErrConversationNotFound
		}
		if err := groups.Dissolve(ctx, id); err != nil {
			return err
		}
		if err := ra.groupMemberRepository.WithTx(tx).DeleteAll(ctx, id); err != nil {
			return err
		}
		return ra.userConversationRepository.WithTx(tx).DeleteByConversation(ctx, conv.ConversationID)
	}, func() { ra.sessions.RemoveOnlineGroup(id) })
	if err != nil {
		return err
	}
	// 任何剩余成员缓存仅在后续访问时清理，未再访问的由原 TTL 淘汰。
	ra.invalidateGroupInfo(ctx, id)
	permission.Invalidate(ctx, "invite", func(c context.Context) error { return ra.groupCache.DeleteInviteCode(c, id) }, "group", id)
	return nil
}

func (ra *GroupApplication) Rename(ctx context.Context, actor, id, name string) error {
	name = strings.TrimSpace(name)
	if name == "" || utf8.RuneCountInString(name) > 32 {
		return ErrInvalidName
	}
	err := ra.txManager.WithinTransaction(ctx, func(tx any) error {
		groups := ra.groupRepository.WithTx(tx)
		group, err := groups.LockActive(ctx, id)
		if err != nil {
			return err
		}
		if err := group.RequireOwner(actor); err != nil {
			return err
		}
		return groups.Rename(ctx, id, name)
	})
	if err == nil {
		ra.invalidateGroupInfo(context.WithoutCancel(ctx), id)
	}
	return err
}

type MemberView struct {
	UserID string      `json:"userId"`
	Name   string      `json:"name"`
	Role   domain.Role `json:"role"`
}
type MembersView struct {
	OwnerUserID string       `json:"ownerUserId"`
	GroupName   string       `json:"groupName"`
	Members     []MemberView `json:"members"`
}

func (ra *GroupApplication) Members(ctx context.Context, actor, id string) (*MembersView, error) {
	group, err := ra.groupRepository.FindGroupByGroupIDAndStatus(id, int(domain.Normal))
	if err != nil {
		return nil, err
	}
	ok, err := ra.groupMemberRepository.HasAccess(ctx, id, actor)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrPermissionDenied
	}
	rows, err := ra.groupMemberRepository.ListAllGroupMembers(ctx, id)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(rows))
	for i, m := range rows {
		ids[i] = m.UserID
	}
	names := make(map[string]string, len(ids))
	for start := 0; start < len(ids); start += 500 {
		users, err := ra.users.ListUsersByUserIDs(ids[start:min(start+500, len(ids))])
		if err != nil {
			return nil, err
		}
		for _, u := range users {
			name := u.Nickname
			if name == "" {
				name = u.Username
			}
			names[u.UserID] = name
		}
	}
	result := &MembersView{OwnerUserID: group.OwnerUserID, GroupName: group.GroupName, Members: make([]MemberView, 0, len(rows))}
	for _, m := range rows {
		result.Members = append(result.Members, MemberView{UserID: m.UserID, Name: names[m.UserID], Role: m.Role})
	}
	return result, nil
}
