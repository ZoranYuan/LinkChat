package kafka

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"IM_backend/configs"
	eventport "IM_backend/core/application/ports/events"

	"github.com/IBM/sarama"
)

const (
	defaultMaxAttempts   = 3
	defaultRetryInitial  = 200 * time.Millisecond
	defaultRetryMaxDelay = 800 * time.Millisecond
)

var (
	ErrInvalidClient = errors.New("消息队列客户端无效")
	ErrEmptyTopics   = errors.New("消息主题不能为空")
)

// EventHandler 按分区消费，mark 接收下一条待消费的 offset。
type EventHandler func(ctx context.Context, in <-chan *sarama.ConsumerMessage, mark func(int64)) error

type Consumer struct {
	eventHandlers map[string]EventHandler
	topics        []string
	group         sarama.ConsumerGroup
	retryInterval time.Duration
}

func NewConsumer(
	client *Client,
	handlers map[string]EventHandler,
	config configs.KafkaConsumerConfig,
) (*Consumer, error) {
	if client == nil || client.ConsumerGroup == nil {
		return nil, ErrInvalidClient
	}
	if len(handlers) == 0 {
		return nil, ErrEmptyTopics
	}
	if config.ConsumeRetryIntervalSecs <= 0 {
		return nil, errors.New("Kafka Consumer 重试配置无效")
	}

	topics := make([]string, 0, len(handlers))
	for topic, handle := range handlers {
		if topic == "" || handle == nil {
			return nil, fmt.Errorf("Kafka 主题或处理函数无效：%q", topic)
		}
		topics = append(topics, topic)
	}

	return &Consumer{
		group:         client.ConsumerGroup,
		eventHandlers: handlers,
		topics:        topics,
		retryInterval: time.Duration(config.ConsumeRetryIntervalSecs) * time.Second,
	}, nil
}

func (c *Consumer) Consume(ctx context.Context) error {
	for ctx.Err() == nil {
		err := c.group.Consume(ctx, c.topics, c)
		if err == nil {
			continue
		}
		if errors.Is(err, sarama.ErrClosedConsumerGroup) {
			return err
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(c.retryInterval):
			// 等待一段时间后进行消费者重平衡
		}
	}
	return ctx.Err()
}

func (c *Consumer) Close() error {
	if c == nil || c.group == nil {
		return nil
	}
	return c.group.Close()
}

func (*Consumer) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (*Consumer) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	ctx := session.Context()
	handle := c.eventHandlers[claim.Topic()]
	if handle == nil {
		return fmt.Errorf("Kafka 未注册消费处理器：%s", claim.Topic())
	}
	err := handle(ctx, claim.Messages(), func(next int64) {
		if ctx.Err() == nil {
			session.MarkOffset(claim.Topic(), claim.Partition(), next, "")
		}
	})
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		log.Printf("Kafka 分区处理失败，保留未完成进度等待重投：topic=%s partition=%d err=%v", claim.Topic(), claim.Partition(), err)
	}
	return err
}

// Each 按分区逐条处理，成功后才推进进度。
func Each(handle func(context.Context, *sarama.ConsumerMessage) error) EventHandler {
	return func(ctx context.Context, in <-chan *sarama.ConsumerMessage, mark func(int64)) error {
		for {
			select {
			case <-ctx.Done():
				return nil
			case message, open := <-in:
				if !open || ctx.Err() != nil {
					return nil
				}
				if err := handle(ctx, message); err != nil {
					return err
				}
				if ctx.Err() != nil {
					return nil
				}
				mark(message.Offset + 1)
			}
		}
	}
}

// EachWithRetry 只对当前消息退避重试，耗尽后交给 Kafka 重投。
func EachWithRetry(handle func(context.Context, *sarama.ConsumerMessage) error, config configs.KafkaConsumerConfig) EventHandler {
	maxAttempts := config.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	retryInitial := time.Duration(config.RetryInitialDelayMilliseconds) * time.Millisecond
	if retryInitial <= 0 {
		retryInitial = defaultRetryInitial
	}
	retryMaxDelay := time.Duration(config.RetryMaxDelayMilliseconds) * time.Millisecond
	if retryMaxDelay <= 0 {
		retryMaxDelay = defaultRetryMaxDelay
	}
	if retryMaxDelay < retryInitial {
		retryMaxDelay = retryInitial
	}

	return Each(func(ctx context.Context, item *sarama.ConsumerMessage) error {
		for attempt := 1; ; attempt++ {
			err := handle(ctx, item)
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if err == nil {
				return nil
			}
			// 非法回执无法通过重试修复，记录后跳过，避免阻塞后续水位。
			if eventport.IsNonRetryable(err) {
				log.Printf("跳过不可重试事件：topic=%s partition=%d offset=%d err=%v", item.Topic, item.Partition, item.Offset, err)
				return nil
			}
			if attempt >= maxAttempts {
				log.Printf("消费重试耗尽，保留进度等待重投：topic=%s partition=%d offset=%d attempts=%d err=%v", item.Topic, item.Partition, item.Offset, attempt, err)
				return err
			}
			delay := retryInitial * time.Duration(1<<(attempt-1))
			if delay > retryMaxDelay {
				delay = retryMaxDelay
			}
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-time.After(delay):
			}
		}
	})
}
