package group

import (
	"context"
	"errors"
	"log"

	conversationapp "IM_backend/core/application/conversation"
	domainconversation "IM_backend/core/domain/conversation"
	domaingroup "IM_backend/core/domain/group"
)

func (ra *GroupApplication) Join(ctx context.Context, userID, inviteCode string) (*GroupMemberDTO, *GroupAppDTO, error) {
	groupID, err := ra.groupCache.GetGroupIDByCode(ctx, inviteCode)
	if err != nil {
		if errors.Is(err, domaingroup.ErrInviteCodeExpired) {
			return nil, nil, ErrInviteCodeExpired
		}

		log.Println("根据邀请码获取群聊 ID 失败：", err)
		return nil, nil, ErrUnknown
	}

	conversation, err := ra.conversationRepository.FindConversationByGroupID(ctx, groupID)
	if err != nil {
		return nil, nil, err
	}
	if conversation == nil {
		return nil, nil, conversationapp.ErrConversationNotFound
	}
	conversationID := conversation.ConversationID

	var persistedMember *domaingroup.GroupMember
	var group *domaingroup.Group

	if err := ra.changeMembership(ctx, groupID, func(tx any) error {
		transactionGroupRepository := ra.groupRepository.WithTx(tx)
		locked, lockErr := transactionGroupRepository.LockActive(ctx, groupID)
		if lockErr != nil {
			return lockErr
		}
		group = locked

		_, err := ra.groupMemberRepository.WithTx(tx).FindGroupMemberByUserIDAndGroupID(userID, groupID)
		if err == nil {
			return domaingroup.ErrDuplicateCreation
		}
		if !errors.Is(err, domaingroup.ErrMemberNotFound) {
			return err
		}

		newGroupMember := domaingroup.NewGroupMember(userID, groupID, domaingroup.RegularUser)
		newGroupMember.Join()

		updated, err := transactionGroupRepository.IncrementMemberCount(ctx, groupID, int(domaingroup.Normal))
		if err != nil {
			return err
		}
		if !updated {
			if _, checkErr := transactionGroupRepository.FindGroupByGroupIDAndStatus(groupID, int(domaingroup.Normal)); checkErr != nil {
				return checkErr
			}
			return ErrGroupFull
		}

		persistedMember, err = ra.groupMemberRepository.WithTx(tx).JoinGroup(newGroupMember)
		if err != nil {
			return err
		}
		group.MemberCount++

		conv, err := ra.conversationRepository.WithTx(tx).FindConversationByID(ctx, conversationID)
		if err != nil {
			return err
		}
		if conv == nil {
			return conversationapp.ErrConversationNotFound
		}

		userConversation := domainconversation.BuildUserConversation(
			userID,
			conversationID,
			conv.LatestSeq,
		)

		// 用户退出后，重新加入群聊需要重新创建一个 userConversation
		if err := ra.userConversationRepository.WithTx(tx).CreateUserConversation(ctx, userConversation); err != nil {
			if errors.Is(err, domaingroup.ErrVersionConflict) {
				return ErrConcurrentUpdate
			}
			return ErrUnknown
		}

		return nil
	}, func() { ra.sessions.JoinOnlineGroup(groupID, userID) }); err != nil {
		return nil, nil, err
	}
	ra.invalidateGroupMember(ctx, groupID, userID)

	return toGroupMemberDTO(persistedMember), toGroupAppDTO(group, ""), nil
}

func (ra *GroupApplication) Leave(ctx context.Context, userID, groupID string) error {
	return ra.remove(ctx, userID, groupID, userID, false)
}
