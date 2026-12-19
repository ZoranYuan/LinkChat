package kafka

import (
	"context"

	"github.com/IBM/sarama"

	eventport "IM_backend/core/application/ports/events"
)

type Producer struct {
	client *Client
}

func NewProducer(client *Client) *Producer {
	return &Producer{client: client}
}

func (p *Producer) Publish(ctx context.Context, msgs ...eventport.PublishMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(msgs) == 0 {
		return nil
	}

	batch := make([]*sarama.ProducerMessage, 0, len(msgs))
	for _, m := range msgs {
		headers, err := BuildHeaders(m)
		if err != nil {
			return err
		}
		batch = append(batch, &sarama.ProducerMessage{
			Topic:   m.Topic,
			Key:     sarama.StringEncoder(m.PartitionKey),
			Value:   sarama.ByteEncoder(m.Payload),
			Headers: headers,
		})
	}
	return p.client.Producer.SendMessages(batch)
}
