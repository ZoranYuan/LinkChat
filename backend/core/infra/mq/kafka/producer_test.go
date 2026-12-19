package kafka

import (
	"testing"

	"github.com/IBM/sarama"

	events "IM_backend/core/application/ports/events"
	conv "IM_backend/core/domain/conversation"
)

func TestPublishRouteRoundTrip(t *testing.T) {
	for _, route := range []events.MessageRoute{{ConvType: conv.PrivateChat, ReceiverID: "u2"}, {ConvType: conv.GroupChat, ReceiverID: "g"}} {
		headers, err := BuildHeaders(events.PublishMessage{Route: route, EventID: "m", EventType: events.KafkaEventMessageSend})
		if err != nil || len(headers) != 4 {
			t.Fatal(headers, err)
		}
		record := &sarama.ConsumerMessage{Headers: []*sarama.RecordHeader{&headers[3], &headers[1], &headers[0], &headers[2]}}
		if got, ok := ParseHeaders(record, "u1", events.KafkaEventMessageSend); !ok || got.Route != route || got.EventID != "m" {
			t.Fatal(got, ok)
		}
		for i := range headers {
			bad := &sarama.ConsumerMessage{Headers: append(record.Headers, &headers[i])}
			if _, ok := ParseHeaders(bad, "u1", events.KafkaEventMessageSend); ok {
				t.Fatal("duplicate accepted", i)
			}
			value := headers[i].Value
			headers[i].Value = nil
			if _, ok := ParseHeaders(record, "u1", events.KafkaEventMessageSend); ok {
				t.Fatal("empty value accepted", i)
			}
			headers[i].Value = value
		}
	}
}

func TestSendRequiresRoute(t *testing.T) {
	if _, err := BuildHeaders(events.PublishMessage{EventID: "m", EventType: events.KafkaEventMessageSend}); err == nil {
		t.Fatal("missing route accepted")
	}
}
