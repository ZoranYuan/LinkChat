package conversation

import (
	"context"
	"time"

	domainconversation "IM_backend/core/domain/conversation"
)

type ConversationInfo struct {
	ConversationID   string `json:"conversationId"`
	ConversationType int    `json:"convType"`
	UserID1          string `json:"userId1,omitempty"`
	UserID2          string `json:"userId2,omitempty"`
	GroupID          string `json:"groupId,omitempty"`
}

// ReceiverID 返回群 ID 或私聊对端。私聊发送者必须属于该会话。
func (info *ConversationInfo) ReceiverID(sender string) string {
	if info == nil || sender == "" {
		return ""
	}
	switch info.ConversationType {
	case int(domainconversation.GroupChat):
		return info.GroupID
	case int(domainconversation.PrivateChat):
		if info.UserID1 == info.UserID2 {
			return ""
		}
		switch sender {
		case info.UserID1:
			return info.UserID2
		case info.UserID2:
			return info.UserID1
		}
	}
	return ""
}

func FromConversation(record *domainconversation.Conversation) *ConversationInfo {
	info := &ConversationInfo{ConversationID: record.ConversationID, ConversationType: int(record.ConvType)}
	if record.ConvType == domainconversation.PrivateChat {
		info.UserID1, info.UserID2 = record.UserID1, record.UserID2
	} else {
		info.GroupID = record.GroupID
	}
	return info
}

type ConversationCache interface {
	GetConversationInfo(ctx context.Context, conversationID string) (*ConversationInfo, bool, error)
	SetConversationInfo(ctx context.Context, info *ConversationInfo, ttl time.Duration) error
	SetConversationNotFound(ctx context.Context, conversationID string) error
}
