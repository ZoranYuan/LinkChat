package events

import (
	"context"
	"errors"
	"fmt"

	domainconversation "IM_backend/core/domain/conversation"
)

const (
	EventTypeHeader        = "event_type"
	EventIDHeader          = "event_id"
	ConversationTypeHeader = "conversation_type"
	ReceiverIDHeader       = "receiver_id"
)

// MessageRoute 由发送服务鉴权后生成，随 Kafka Header 传输，不参与正文哈希。
type MessageRoute struct {
	ConvType   domainconversation.ConvType
	ReceiverID string
}

func (r MessageRoute) GroupID() string {
	if r.ConvType == domainconversation.GroupChat {
		return r.ReceiverID
	}
	return ""
}

type PublishMessage struct {
	Route        MessageRoute
	Topic        string
	EventType    string
	EventID      string
	PartitionKey string
	Payload      []byte
}

type Publisher interface {
	Publish(ctx context.Context, topic string, eventType, eventID, partitionKey string, payload []byte) error
	PublishBatch(ctx context.Context, msgs []PublishMessage) error
}

type NonRetryableError struct {
	err error
}

func (e *NonRetryableError) Error() string { return e.err.Error() }
func (e *NonRetryableError) Unwrap() error { return e.err }

func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	return &NonRetryableError{err: err}
}

func IsNonRetryable(err error) bool {
	var target *NonRetryableError
	return errors.As(err, &target)
}

const (
	TypeConversationCreated  = "ws:conversation_created"
	TypeFriendRequestNotice  = "ws:friend_request_notice" // 好友申请提醒
	TypeMessageRead          = "ws:message_read"          // 前端 -> 后端
	TypeGroupEnter           = "ws:group_enter"           // 前端进入群聊时请求固定个人未读快照
	TypeConnectionVisibility = "ws:connection_visibility" // 前端上报当前页面可见状态
	TypeMessageReadNotice    = "ws:message_read_notice"   // 发送给前端，表示已经有用户读取消息
	TypeMessageSendAck       = "ws:message_send_ack"      // 消息发送状态 ACK，客户端据此开始轮询
	TypeMessageSend          = "ws:message_send"          // 客户端请求发送消息
	TypeMessagePush          = "ws:message_push"          // 向客户端推送已持久化消息
	TypeEventBatchAck        = "ws:event_batch_ack"       // 客户端确认整个事件批次
	TypeGroupMessageNotice   = "ws:group_message_notice"  // 大型群聊轻量新消息提醒，客户端按 seq 拉取详情
	TypeEventBatch           = "ws:event_batch"           // 服务端一次性发送多个数据
	TypeErrorNotice          = "ws:error_notice"
)

const (
	KafkaEventMessageSend = "kafka:message_send"
	KafkaEventReadReceipt = "kafka:read_receipt"
)

type MessageReadNoticeEvent struct {
	UserID         string                      `json:"userId"`
	ConversationID string                      `json:"conversationId"`
	LastReadSeq    int64                       `json:"lastReadSeq"`
	ConvType       domainconversation.ConvType `json:"convType"`
	Avatar         string                      `json:"avatar,omitempty"`
}

type ConversationCreatedEvent struct{ ConversationID string }

type FriendRequestNoticeEvent struct {
	RequestID       string `json:"requestId"`
	ApplicantUserID string `json:"applicantUserId"`
	PeerUserID      string `json:"peerUserId"`
	Message         string `json:"message,omitempty"`
	ApplyTime       int64  `json:"applyTime"`
}

type GroupMessageNoticeEvent struct {
	ConversationID string `json:"conversationId"`
	Seq            int64  `json:"seq"`
}

type MessagePushEvent struct {
	MessageID      string                      `json:"messageId"`
	ConversationID string                      `json:"conversationId"`
	SenderID       string                      `json:"senderId"`
	RecvID         string                      `json:"recvId"`
	Seq            int64                       `json:"seq"`
	ConvType       domainconversation.ConvType `json:"convType"`
	MessageType    int                         `json:"cType"`
	Content        string                      `json:"content"`
	SendTime       int64                       `json:"sendTime"`
	ClientMsgID    string                      `json:"clientMsgId"`
	Status         int8                        `json:"status"`
	AttachmentID   string                      `json:"attachmentId,omitempty"`
	StickerID      string                      `json:"stickerId,omitempty"`
	PackID         string                      `json:"packId,omitempty"`
}

type ReadReceiptEvent struct {
	UserID         string `json:"userId"`
	ConversationID string `json:"conversationId"`
	LastReadSeq    int64  `json:"lastReadSeq"`
}

// EventID 与已读回执 Inbox 的幂等键保持一致。
func (e ReadReceiptEvent) EventID() string {
	return fmt.Sprintf("%s:%s:%d", e.UserID, e.ConversationID, e.LastReadSeq)
}
