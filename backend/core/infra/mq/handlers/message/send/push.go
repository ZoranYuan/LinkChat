package send

import (
	"context"
	"encoding/json"
	"log"

	"github.com/IBM/sarama"

	"IM_backend/configs"
	groupcache "IM_backend/core/application/ports/cache/group"
	eventport "IM_backend/core/application/ports/events"
	domainconversation "IM_backend/core/domain/conversation"
	domainmessage "IM_backend/core/domain/message"
	"IM_backend/core/infra/mq/handlers"
	"IM_backend/core/infra/mq/kafka"
)

type transferPayload struct {
	MessageID    string `json:"messageId"`
	ConvID       string `json:"convId"`
	SenderID     string `json:"senderId"`
	Seq          int64  `json:"seq"`
	Type         int    `json:"type"`
	Content      string `json:"content"`
	SendTime     int64  `json:"sendTime"`
	AttachmentID string `json:"attachmentId,omitempty"`
	ClientMsgID  string `json:"clientMsgId,omitempty"`
	StickerID    string `json:"stickerId,omitempty"`
	PackID       string `json:"packId,omitempty"`
}

type MessageTransferHandler struct {
	delivery   *handlers.MessageDelivery
	groupCache groupcache.GroupCache
	config     configs.Config
}

func NewMessageTransferHandler(
	delivery *handlers.MessageDelivery,
	groupCache groupcache.GroupCache,
	config configs.Config,
) *MessageTransferHandler {
	return &MessageTransferHandler{
		delivery:   delivery,
		groupCache: groupCache,
		config:     config,
	}
}

func (h *MessageTransferHandler) Handle(ctx context.Context, record *sarama.ConsumerMessage) error {
	var p transferPayload
	if err := json.Unmarshal(record.Value, &p); err != nil {
		return nil
	}

	headers, ok := kafka.ParseHeaders(record, p.SenderID, eventport.KafkaEventMessageSend)
	if !ok {
		log.Printf("跳过缺少有效路由的推送事件：topic=%s partition=%d offset=%d", record.Topic, record.Partition, record.Offset)
		return nil
	}
	ev := eventport.MessagePushEvent{
		MessageID:      p.MessageID,
		ConversationID: p.ConvID,
		SenderID:       p.SenderID,
		RecvID:         headers.Route.ReceiverID,
		Seq:            p.Seq,
		ConvType:       headers.Route.ConvType,
		MessageType:    p.Type,
		Content:        p.Content,
		SendTime:       p.SendTime,
		ClientMsgID:    p.ClientMsgID,
		Status:         int8(domainmessage.Normal),
		AttachmentID:   p.AttachmentID,
		StickerID:      p.StickerID,
		PackID:         p.PackID,
	}

	pull := false
	if ev.ConvType == domainconversation.GroupChat {
		pull = h.warmByActivity(ctx, ev)
	}

	if err := h.delivery.Deliver(ev, pull); err != nil {
		log.Printf("推送失败：message=%s err=%v", ev.MessageID, err)
	}

	return nil
}

func (h *MessageTransferHandler) warmByActivity(
	ctx context.Context, ev eventport.MessagePushEvent,
) bool {
	onlineCount := h.delivery.OnlineGroupConnectionCount(ev.RecvID)

	threshold := h.config.Message.GroupActivityLargeGroupOnlineThreshold
	large := threshold > 0 && onlineCount >= threshold
	pull, err := h.groupCache.WarmByActivity(ctx, ev, large)
	if err != nil {
		log.Printf("群消息预热失败：conv=%s seq=%d err=%v", ev.ConversationID, ev.Seq, err)
		return large
	}
	return pull
}
