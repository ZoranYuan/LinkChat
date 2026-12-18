package infraconversation

import (
	"time"
)

type ConversationModel struct {
	ConversationID  string    `json:"conversationId" gorm:"type:bigint;not null;primaryKey"`
	ConvType        int8      `json:"convType" gorm:"column:convtype;tinyInt;not null;comment:(私聊 1/群聊 2)"`
	UserID1         *string   `json:"userId1" gorm:"type:bigint;uniqueIndex:uk_conversation_private,priority:1"`
	UserID2         *string   `json:"userId2" gorm:"type:bigint;uniqueIndex:uk_conversation_private,priority:2"`
	GroupID         *string   `json:"groupId" gorm:"type:bigint;uniqueIndex:uk_conversation_group"`
	LatestMessageID *string   `json:"latestMessageId" gorm:"type:bigint"`
	LatestSeq       int64     `json:"latestSeq" gorm:"not null;default:0"`
	CreatedAt       time.Time `json:"createdAt"`
	UpdatedAt       time.Time `json:"updatedAt"`
}

func (ConversationModel) TableName() string { return "conversations" }

type UserConversationModel struct {
	UserID                string `json:"userId" gorm:"type:bigint;primaryKey;index:idx_uc_conv_user,priority:2"`
	ConversationID        string `json:"conversationId" gorm:"type:bigint;primaryKey;index:idx_uc_conv_user,priority:1"`
	LastReadSeq           int64  `json:"lastReadSeq" gorm:"not null;default:0"`
	SummaryUnreadBeginSeq int64  `json:"summaryUnreadBeginSeq" gorm:"not null;default:0"`
	SummaryUnreadEndSeq   int64  `json:"summaryUnreadEndSeq" gorm:"not null;default:0"`

	IsMuted   bool      `json:"isMuted" gorm:"not null;default:false"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

func (UserConversationModel) TableName() string { return "user_conversations" }
