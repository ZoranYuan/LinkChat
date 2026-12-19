package kafka

import (
	"context"
	"errors"
	"slices"
	"testing"

	"IM_backend/configs"
	eventport "IM_backend/core/application/ports/events"
	"github.com/IBM/sarama"
)

type testSession struct {
	sarama.ConsumerGroupSession
	marked []int64
}

func (s *testSession) Context() context.Context { return context.Background() }
func (s *testSession) MarkOffset(_ string, _ int32, next int64, _ string) {
	s.marked = append(s.marked, next)
}

type testClaim struct {
	sarama.ConsumerGroupClaim
	ch chan *sarama.ConsumerMessage
}

func (testClaim) Partition() int32                           { return 0 }
func (testClaim) Topic() string                              { return "test" }
func (c testClaim) Messages() <-chan *sarama.ConsumerMessage { return c.ch }
func claimWith(offsets ...int64) testClaim {
	ch := make(chan *sarama.ConsumerMessage, len(offsets))
	for _, offset := range offsets {
		ch <- &sarama.ConsumerMessage{Topic: "test", Offset: offset}
	}
	close(ch)
	return testClaim{ch: ch}
}

func failAt15(_ context.Context, m *sarama.ConsumerMessage) error {
	if m.Offset == 15 {
		return errors.New("failed")
	}
	return nil
}

func TestSingleMarksActualMessagesUntilFailure(t *testing.T) {
	s := &testSession{}
	c := Consumer{eventHandlers: map[string]EventHandler{"test": Each(failAt15)}}
	err := c.ConsumeClaim(s, claimWith(10, 12, 15, 16))
	if err == nil || !slices.Equal(s.marked, []int64{11, 13}) {
		t.Fatal(err, s.marked)
	}
}

type retryStub struct {
	calls    int
	failures int
	err      error
}

func (h *retryStub) Handle(context.Context, *sarama.ConsumerMessage) error {
	h.calls++
	if h.calls <= h.failures {
		return h.err
	}
	return nil
}
func TestRetryProgress(t *testing.T) {
	transient := errors.New("database unavailable")
	for _, tc := range []struct {
		name            string
		failure         error
		failures, calls int
		wantErr         error
		marks           []int64
	}{
		{"invalid receipt", eventport.NonRetryable(errors.New("invalid")), 1, 2, nil, []int64{11, 13}},
		{"recovers", transient, 1, 3, nil, []int64{11, 13}},
		{"exhausted", transient, 2, 2, transient, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &retryStub{err: tc.failure, failures: tc.failures}
			handle := EachWithRetry(h.Handle, configs.KafkaConsumerConfig{MaxAttempts: 2, RetryInitialDelayMilliseconds: 1})
			c := Consumer{eventHandlers: map[string]EventHandler{"test": handle}}
			s := &testSession{}
			err := c.ConsumeClaim(s, claimWith(10, 12))
			if !errors.Is(err, tc.wantErr) || h.calls != tc.calls || !slices.Equal(s.marked, tc.marks) {
				t.Fatal(err, h.calls, s.marked)
			}
		})
	}
}
