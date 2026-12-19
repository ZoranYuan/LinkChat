package send

import (
	"container/list"
	"context"
	"fmt"
	"time"

	"github.com/IBM/sarama"

	"IM_backend/core/infra/mq/kafka"
)

// 只有分区攒批需要逐条完成回调。
type batchItem struct {
	Record   *sarama.ConsumerMessage
	Headers  kafka.EventHeaders
	Complete func()
}

type batchFlushFunc func(context.Context, string, []*batchItem) error

type openBatch struct {
	key      string
	deadline time.Time
	items    []*batchItem
}

type progress struct {
	next int64
	done bool
}

type batchAggregator struct {
	ctx           context.Context
	batchSize     int
	flushInterval time.Duration
	flush         batchFlushFunc
	batches       map[string]*list.Element
	deadlines     list.List // 所有批次使用相同窗口，按首次入队时间排序
	offsets       list.List // 按接收顺序推进，允许 Kafka offset 本身不连续
}

func newBatchAggregator(ctx context.Context, size int, interval time.Duration, flush batchFlushFunc) *batchAggregator {
	return &batchAggregator{
		ctx:           ctx,
		batchSize:     size,
		flushInterval: interval,
		flush:         flush,
		batches:       make(map[string]*list.Element),
	}
}

func (b *batchAggregator) Submit(key string, item *batchItem) error {
	if err := b.ctx.Err(); err != nil {
		return err
	}
	e := b.batches[key]
	if e == nil {
		e = b.deadlines.PushBack(
			&openBatch{
				key:      key,
				deadline: time.Now().Add(b.flushInterval),
			},
		)
		b.batches[key] = e
	}
	batch := e.Value.(*openBatch)
	batch.items = append(batch.items, item)
	if len(batch.items) >= b.batchSize {
		return b.doFlush(e)
	}
	return nil
}

// 先摘取整批再同步执行。失败立即退出 claim，绝不跨过未完成的 offset。
func (b *batchAggregator) doFlush(e *list.Element) error {
	if err := b.ctx.Err(); err != nil {
		return err
	}
	// 从 deadlines 中移除当前批次
	batch := b.deadlines.Remove(e).(*openBatch)
	delete(b.batches, batch.key)
	for attempt := 0; ; attempt++ {
		if err := b.ctx.Err(); err != nil {
			return err
		}
		err := b.flush(b.ctx, batch.key, batch.items)
		if err == nil {
			break
		}
		if attempt >= 2 {
			return fmt.Errorf("flush key=%s count=%d: %w", batch.key, len(batch.items), err)
		}
		select {
		case <-b.ctx.Done():
			return b.ctx.Err()
		case <-time.After((50 * time.Millisecond) << attempt):
		}
	}
	if err := b.ctx.Err(); err != nil {
		return err
	}
	for _, item := range batch.items {
		item.Complete()
	}
	return nil
}

func (b *batchAggregator) Drain() error {
	for b.deadlines.Len() > 0 {
		if err := b.doFlush(b.deadlines.Front()); err != nil {
			return err
		}
	}
	return nil
}

func (b *batchAggregator) nextItem(r *sarama.ConsumerMessage, mark func(int64)) *batchItem {
	p := &progress{
		next: r.Offset + 1,
	}
	b.offsets.PushBack(p)
	return &batchItem{Record: r, Complete: func() {
		p.done = true
		var next int64
		for e := b.offsets.Front(); e != nil; e = b.offsets.Front() {
			// 等待前面的消息被成功处理
			head := e.Value.(*progress)
			if !head.done {
				break
			}
			next = head.next
			b.offsets.Remove(e)
		}

		// 统一实现这个水位线的更新
		if next > 0 {
			mark(next)
		}
	}}
}

// 只有这一层等待消息和定时器，Redis/MySQL 变慢时自然向当前分区施加背压。
func (b *batchAggregator) run(in <-chan *sarama.ConsumerMessage, mark func(int64), keyOf func(*sarama.ConsumerMessage) string) error {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		if err := b.ctx.Err(); err != nil {
			return err
		}
		var tick <-chan time.Time
		if first := b.deadlines.Front(); first != nil {
			left := time.Until(first.Value.(*openBatch).deadline)
			// 限制冷会话阻塞提交时积累的进度记录数量。
			if left <= 0 || b.offsets.Len() >= max(1024, 2*b.batchSize) {
				if err := b.doFlush(first); err != nil {
					return err
				}
				continue
			}
			timer.Reset(left)
			tick = timer.C
		}
		select {
		case <-b.ctx.Done():
			return b.ctx.Err()
		case <-tick:
			continue
		case r, ok := <-in:
			if !ok {
				return b.Drain()
			}
			if err := b.Submit(keyOf(r), b.nextItem(r, mark)); err != nil {
				return err
			}
		}
	}
}
