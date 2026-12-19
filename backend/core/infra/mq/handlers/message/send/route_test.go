package send

import (
	"context"
	"strconv"
	"testing"

	"github.com/IBM/sarama"

	app "IM_backend/core/application/message"

	events "IM_backend/core/application/ports/events"
	conv "IM_backend/core/domain/conversation"
)

func TestPushSkipsInvalidRoutes(t *testing.T) {
	header := func(k, v string) *sarama.RecordHeader { return &sarama.RecordHeader{Key: []byte(k), Value: []byte(v)} }
	private := header(events.ConversationTypeHeader, strconv.Itoa(int(conv.PrivateChat)))
	peer := header(events.ReceiverIDHeader, "b")
	for name, headers := range map[string][]*sarama.RecordHeader{
		"missing": nil, "incomplete": {private}, "self": {private, peer},
		"unknown type": {header(events.ConversationTypeHeader, "99"), peer},
		"duplicate":    {private, header(events.ReceiverIDHeader, "a"), peer},
	} {
		t.Run(name, func(t *testing.T) {
			// 不注入缓存和 Gateway，非法记录应在任何投递动作前返回。
			h := MessageTransferHandler{}
			record := &sarama.ConsumerMessage{Headers: append(testHeaders("m", "")[:2], headers...), Value: []byte(`{"senderId":"b","convId":"c"}`)}
			if err := h.Handle(context.Background(), record); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestReplayRejectsDifferentConversation(t *testing.T) {
	h := MessageHandler{messageRepository: replayRepo{}}
	out, err := h.buildResendPending(context.Background(), &app.SendMessageDTO{SenderID: "s"}, "client", "hash", "different", events.MessageRoute{ConvType: conv.PrivateChat, ReceiverID: "other"})
	if err != nil || len(out) != 0 {
		t.Fatal(err, out)
	}
}
