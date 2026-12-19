package kafka

import (
	"errors"
	"strconv"

	"github.com/IBM/sarama"

	events "IM_backend/core/application/ports/events"
	conv "IM_backend/core/domain/conversation"
)

type EventHeaders struct {
	EventType string
	EventID   string
	Route     events.MessageRoute
}

func BuildHeaders(m events.PublishMessage) ([]sarama.RecordHeader, error) {
	r := m.Route
	if (m.EventType != events.KafkaEventMessageSend && m.EventType != events.KafkaEventReadReceipt) || m.EventID == "" ||
		(r.ConvType != conv.PrivateChat && r.ConvType != conv.GroupChat) ||
		r.ReceiverID == "" || len(r.ReceiverID) > 64 {
		return nil, errors.New("Kafka 事件头无效")
	}
	return []sarama.RecordHeader{
		{Key: []byte(events.EventTypeHeader), Value: []byte(m.EventType)},
		{Key: []byte(events.EventIDHeader), Value: []byte(m.EventID)},
		{Key: []byte(events.ConversationTypeHeader), Value: []byte(strconv.Itoa(int(r.ConvType)))},
		{Key: []byte(events.ReceiverIDHeader), Value: []byte(r.ReceiverID)},
	}, nil
}

// ParseHeaders 校验当前 Topic 预期的事件类型和路由，忽略额外的追踪头。
func ParseHeaders(record *sarama.ConsumerMessage, sender, expectedType string) (EventHeaders, bool) {
	values := make(map[string]string, 4)
	for _, h := range record.Headers {
		if h == nil {
			continue
		}
		key := string(h.Key)
		switch key {
		case events.EventTypeHeader, events.EventIDHeader, events.ConversationTypeHeader, events.ReceiverIDHeader:
			if _, exists := values[key]; exists {
				return EventHeaders{}, false
			}
			values[key] = string(h.Value)
		}
	}
	id := values[events.ReceiverIDHeader]
	if values[events.EventTypeHeader] != expectedType || expectedType == "" || values[events.EventIDHeader] == "" ||
		id == "" || len(id) > 64 || sender == "" {
		return EventHeaders{}, false
	}
	route := events.MessageRoute{ReceiverID: id}
	switch values[events.ConversationTypeHeader] {
	case strconv.Itoa(int(conv.PrivateChat)):
		if id == sender {
			return EventHeaders{}, false
		}
		route.ConvType = conv.PrivateChat
	case strconv.Itoa(int(conv.GroupChat)):
		route.ConvType = conv.GroupChat
	default:
		return EventHeaders{}, false
	}
	return EventHeaders{EventType: expectedType, EventID: values[events.EventIDHeader], Route: route}, true
}
