package message

import (
	"IM_backend/configs"
	"IM_backend/core/infra/cache/key"
	"context"
	"fmt"
	"time"
)

type DedupWrite struct {
	Key   string
	Entry DedupEntry
}
type ActivityBatch struct {
	Online int
	Count  int
}

// 群活跃度按本批完成事件数近似统计。重投会重复计数，消息幂等状态仍由 queueDedup 独立维护。
const activityScript = `
local now = tonumber(redis.call('TIME')[1])
local bucket = math.floor(now / tonumber(ARGV[1]))
-- ARGV[8] 是该群本批次的消息数量。
redis.call('HINCRBY', KEYS[1], bucket, ARGV[8])
redis.call('HEXPIRE', KEYS[1], ARGV[3], 'FIELDS', 1, bucket)
local fields = {}
for i=0,tonumber(ARGV[2])-1 do fields[i+1] = bucket-i end
local total = 0
for _,v in ipairs(redis.call('HMGET', KEYS[1], unpack(fields))) do
    total = total + (tonumber(v) or 0)
end
local work = total * tonumber(ARGV[4])
local level = 0
if work > tonumber(ARGV[6]) then level = 2
elseif work > tonumber(ARGV[5]) then level = 1 end
redis.call('HSET', KEYS[1], 'level', level)
redis.call('HEXPIRE', KEYS[1], ARGV[7], 'FIELDS', 1, 'level')
redis.call('EXPIRE', KEYS[1], ARGV[3])
return level
`

// ApplyBackfill 保留原记录顺序，即使同一批次出现相同的幂等 Key 也不会被 map 覆盖。
func (c *MessageCache) ApplyBackfill(ctx context.Context, writes []DedupWrite, groups map[string]*ActivityBatch, cfg configs.Config) error {
	if len(writes) == 0 {
		return nil
	}
	m := cfg.Message
	bucket, window, ttl := m.GroupActivityBucketSeconds, m.GroupActivityWindowSeconds, m.GroupActivityKeyTTLSeconds
	if len(groups) > 0 && (bucket <= 0 || window <= 0 || ttl < window) {
		return fmt.Errorf("invalid group activity window=%d bucket=%d ttl=%d", window, bucket, ttl)
	}
	pipe := c.client.Pipeline()
	now := time.Now().UnixMilli()

	// 回填所有消息的装填
	for _, w := range writes {
		queueDedup(
			ctx,
			pipe,
			w.Key,
			w.Entry,
			now,
			time.Duration(cfg.Cache.MessageDedup.TTLSeconds)*time.Second,
		)
	}

	// 开始计算活跃度
	for id, g := range groups {
		if g.Count <= 0 {
			continue
		}
		pipe.Eval(
			ctx,
			activityScript,
			[]string{key.ActivateLevelKey(id)},
			bucket,
			// 向上取整
			(window + bucket - 1) / bucket,
			ttl,
			g.Online,
			m.GroupActivityWarnFanoutWork,
			m.GroupActivityActiveFanoutWork,
			window,
			g.Count,
		)
	}

	// 统一执行
	_, err := pipe.Exec(ctx)
	return err
}
