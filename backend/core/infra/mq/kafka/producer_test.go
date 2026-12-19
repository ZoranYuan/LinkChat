package kafka

import (
	"context"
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

type captureProducer struct {
	sarama.SyncProducer
	batch []*sarama.ProducerMessage
}

func (p *captureProducer) SendMessages(batch []*sarama.ProducerMessage) error {
	p.batch = batch
	return nil
}

func TestPublishSingleAndBatch(t *testing.T) {
	sink := &captureProducer{}
	p := NewProducer(&Client{Producer: sink})
	route := events.MessageRoute{ConvType: conv.PrivateChat, ReceiverID: "b"}
	receipt := events.PublishMessage{Topic: "read", EventType: events.KafkaEventReadReceipt, EventID: "a:c:7", PartitionKey: "a", Route: route}
	cache := events.PublishMessage{Topic: "cache", EventType: events.KafkaEventMessageSend, EventID: "client", PartitionKey: "client", Route: route}
	push := events.PublishMessage{Topic: "push", EventType: events.KafkaEventMessageSend, EventID: "server", PartitionKey: "server", Route: route}
	for _, batch := range [][]events.PublishMessage{{receipt}, {cache, push}} {
		if err := p.Publish(context.Background(), batch...); err != nil {
			t.Fatal(err)
		}
		if len(sink.batch) != len(batch) {
			t.Fatal(len(sink.batch))
		}
		for i, m := range sink.batch {
			want := batch[i]
			key, err := m.Key.Encode()
			if err != nil || string(key) != want.PartitionKey || m.Topic != want.Topic || len(m.Headers) != 4 {
				t.Fatal(m, err)
			}
			record := &sarama.ConsumerMessage{}
			for j := range m.Headers {
				record.Headers = append(record.Headers, &m.Headers[j])
			}
			got, ok := ParseHeaders(record, "a", want.EventType)
			if !ok || got.EventID != want.EventID || got.Route != route || got.EventType != want.EventType {
				t.Fatal(got)
			}
		}
	}
}
