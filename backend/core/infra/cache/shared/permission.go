package shared

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/redis/go-redis/v9"

	permission "IM_backend/core/application/ports/cache"
)

func Jitter(ttl time.Duration) time.Duration { return ttl + ttl*time.Duration(5+rand.IntN(11))/100 }

// 版本不随数据 TTL 到期，避免在途旧请求重新匹配初始版本 0。
func Version(ctx context.Context, client *redis.Client, key string) (string, error) {
	v, err := client.Get(ctx, key).Result()
	if err == redis.Nil {
		return "0", nil
	}
	return v, err
}

const fillScript = `
if (redis.call('GET',KEYS[1]) or '0') ~= ARGV[1] then return 0 end
redis.call('SET',KEYS[2],ARGV[2],'PX',ARGV[3])
return 1`

func Fill(ctx context.Context, client redis.Scripter, versionKey, key, version string, data []byte, ttl time.Duration) *redis.Cmd {
	return client.Eval(ctx, fillScript, []string{versionKey, key}, version, data, Jitter(ttl).Milliseconds())
}
func CheckFill(cmd *redis.Cmd) error {
	n, err := cmd.Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return permission.ErrVersionChanged
	}
	return nil
}

// Pipeline 合并往返，Lua 保证 INCR 和 DEL 不会被并发读打断。
func Invalidate(ctx context.Context, client *redis.Client, versionKey string, keys ...string) error {
	_, err := client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Eval(ctx, `redis.call('INCR',KEYS[1]); return redis.call('DEL',unpack(KEYS,2))`, append([]string{versionKey}, keys...))
		return nil
	})
	return err
}
