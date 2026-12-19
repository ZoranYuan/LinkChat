package group

import (
	eventport "IM_backend/core/application/ports/events"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"IM_backend/configs"
	groupcache "IM_backend/core/application/ports/cache/group"
	domaingroup "IM_backend/core/domain/group"
	sharedcache "IM_backend/core/infra/cache/shared"
)

var (
	_ groupcache.GroupCache = (*GroupCache)(nil)
)

type GroupCache struct {
	store  *sharedcache.Store
	config configs.Config
}

func NewGroupCache(rb *redis.Client, config configs.Config) *GroupCache {
	return &GroupCache{
		store:  sharedcache.NewStore(rb),
		config: config,
	}
}

func (rc *GroupCache) randCode(count int) (string, error) {
	letters := "0123456789"

	maxL := big.NewInt(int64(len(letters)))

	b := make([]byte, count)
	for i := 0; i < count; i++ {
		num, err := rand.Int(rand.Reader, maxL)
		if err != nil {
			return "", err
		}

		b[i] = letters[num.Int64()]
	}

	return string(b), nil
}

// 只读 Backfill 生成的等级。人数达到大群阈值时不等待异步统计。
var warmByActivityScript = redis.NewScript(`
local level = tonumber(redis.call('HGET', KEYS[1], 'level')) or 0
local large = ARGV[1] == '1'
if large or level >= 1 then
    redis.call('ZREMRANGEBYSCORE', KEYS[2], ARGV[2], ARGV[2])
    redis.call('ZADD', KEYS[2], ARGV[2], ARGV[3])
    redis.call('ZREMRANGEBYRANK', KEYS[2], 0, -tonumber(ARGV[4])-1)
    redis.call('PEXPIRE', KEYS[2], ARGV[5])
end
if large or level >= 2 then return 1 end
return 0
`)

func (rc *GroupCache) WarmByActivity(ctx context.Context, ev eventport.MessagePushEvent, large bool) (bool, error) {
	recent := rc.config.Cache.GroupMessages
	if ev.RecvID == "" || ev.ConversationID == "" || ev.Seq <= 0 || recent.MaxEntries <= 0 || recent.TTLSeconds <= 0 {
		return false, errors.New("invalid group message or cache settings")
	}
	data, err := json.Marshal(ev)
	if err != nil {
		return false, err
	}
	ttl := sharedcache.Jitter(time.Duration(recent.TTLSeconds) * time.Second)
	result, err := warmByActivityScript.Run(ctx, rc.store.Client(), []string{ActivateLevelKey(ev.RecvID), RecentMessageSeqKey(ev.ConversationID)}, large, ev.Seq, data, recent.MaxEntries, ttl.Milliseconds()).Int()
	return result == 1, err
}

// WarmRecentMessageEvents 批量回填近期消息缓存。
func (rc *GroupCache) WarmRecentMessageEvents(ctx context.Context, conversationID string, events []eventport.MessagePushEvent) error {
	if conversationID == "" {
		return errors.New("conversationID 不能为空")
	}
	if rc == nil || rc.store == nil || rc.store.Client() == nil {
		return errors.New("近期消息缓存未配置")
	}
	if len(events) == 0 {
		return nil
	}

	orderedEvents := append([]eventport.MessagePushEvent(nil), events...)
	sort.SliceStable(orderedEvents, func(i, j int) bool {
		return orderedEvents[i].Seq < orderedEvents[j].Seq
	})

	args := make([]interface{}, 0, len(orderedEvents)*2+2)
	args = append(args, rc.config.Cache.GroupMessages.MaxEntries, sharedcache.Jitter(time.Duration(rc.config.Cache.GroupMessages.TTLSeconds)*time.Second).Milliseconds())
	for _, event := range orderedEvents {
		if event.Seq <= 0 {
			return errors.New("消息 seq 必须大于 0")
		}
		data, err := json.Marshal(event)
		if err != nil {
			return fmt.Errorf("序列化消息失败: %w", err)
		}
		args = append(args, event.Seq, string(data))
	}

	const script = `
		local maxEntries = tonumber(ARGV[1])
		local ttlMilliseconds = tonumber(ARGV[2])

		for index = 3, #ARGV, 2 do
			local score = ARGV[index]
			local member = ARGV[index + 1]
			redis.call('ZREMRANGEBYSCORE', KEYS[1], score, score)
			redis.call('ZADD', KEYS[1], score, member)
		end

		redis.call(
			'ZREMRANGEBYRANK',
			KEYS[1],
			0,
			-maxEntries - 1
		)
		redis.call('PEXPIRE', KEYS[1], ttlMilliseconds)
		return 1
	`

	_, err := rc.store.Eval(
		ctx,
		script,
		[]string{RecentMessageSeqKey(conversationID)},
		args...,
	)
	if err != nil {
		return fmt.Errorf("写入近期消息缓存失败: %w", err)
	}

	return nil
}

func (rc *GroupCache) ListMessageAfterSeq(ctx context.Context, conversationID string, afterSeq int64) (groupcache.RecentMessageRange, error) {
	page := groupcache.RecentMessageRange{}

	values, err := rc.store.Client().ZRangeByScore(
		ctx,
		RecentMessageSeqKey(conversationID),
		&redis.ZRangeBy{
			Min: "(" + strconv.FormatInt(afterSeq, 10),
			Max: "+inf",
		},
	).Result()
	if err != nil {
		return page, err
	}

	events := make([]eventport.MessagePushEvent, 0, len(values))
	for i, data := range values {
		var event eventport.MessagePushEvent
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			return page, err
		}
		if event.Seq != afterSeq+int64(i)+1 {
			return page, nil
		}
		events = append(events, event)
	}

	page.Events = events
	page.Covered = len(events) > 0
	return page, nil
}

func (rc *GroupCache) UpdateInviteCode(
	ctx context.Context,
	groupID string,
	ttl time.Duration,
) (string, error) {

	groupKey := GroupInviteKey(groupID)
	if ttl <= 0 {
		return "", ErrInvalidTTL
	}

	oldCode, err := rc.store.GetRequiredString(ctx, groupKey)

	if err != nil && !errors.Is(err, redis.Nil) {
		return "", err
	}

	if err == nil {
		mappedGroupID, reverseErr := rc.store.GetRequiredString(ctx, InviteKey(oldCode))
		if reverseErr == nil && mappedGroupID == groupID {
			// 设立双向映射
			const refreshScript = `
				redis.call('PEXPIRE', KEYS[1], ARGV[1])
				redis.call('PEXPIRE', KEYS[2], ARGV[1])
				return 1
			`
			if _, err := rc.store.Eval(
				ctx,
				refreshScript,
				[]string{groupKey, InviteKey(oldCode)},
				ttl.Milliseconds(),
			); err != nil {
				return "", err
			}
			return oldCode, nil
		}
		if reverseErr != nil && !errors.Is(reverseErr, redis.Nil) {
			return "", reverseErr
		}
		if err := rc.store.Del(ctx, groupKey); err != nil {
			return "", err
		}
	}

	for range rc.config.Group.InviteCodeAttempts {

		code, err := rc.randCode(rc.config.Group.InviteCodeLength)
		if err != nil {
			continue
		}

		const createScript = `
			local existing = redis.call('GET', KEYS[1])
			if existing then
				return existing
			end
			if redis.call('EXISTS', KEYS[2]) == 1 then
				return ''
			end
			redis.call('PSETEX', KEYS[1], ARGV[3], ARGV[1])
			redis.call('PSETEX', KEYS[2], ARGV[3], ARGV[2])
			return ARGV[1]
		`
		result, err := rc.store.Eval(
			ctx,
			createScript,
			[]string{groupKey, InviteKey(code)},
			code,
			groupID,
			ttl.Milliseconds(),
		)
		if err != nil {
			continue
		}
		createdCode, ok := result.(string)
		if !ok || createdCode == "" {
			continue
		}

		return createdCode, nil
	}

	return "", ErrInviteCodeGenerationFailed
}

func (rc *GroupCache) GetGroupIDByCode(ctx context.Context, code string) (string, error) {
	groupID, err := rc.store.GetRequiredString(ctx, InviteKey(code))

	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", domaingroup.ErrInviteCodeExpired
		}
		return "", err
	}

	return groupID, nil
}

func (rc *GroupCache) DeleteInviteCode(ctx context.Context, groupID string) error {
	// 双向删除，防止误删
	const script = `
		local code = redis.call('GET', KEYS[1])
		if not code then
			return 0
		end
		redis.call('DEL', KEYS[1])
		local reverseKey = ARGV[1] .. code
		if redis.call('GET', reverseKey) == ARGV[2] then
			redis.call('DEL', reverseKey)
		end
		return 1
	`
	_, err := rc.store.Eval(
		ctx,
		script,
		[]string{GroupInviteKey(groupID)},
		InviteKeyPrefix(),
		groupID,
	)
	return err
}
