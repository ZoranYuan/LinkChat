package friend

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"
)

type pipelineProbe struct {
	calls    int
	commands []redis.Cmder
	err      error
}

func (p *pipelineProbe) DialHook(next redis.DialHook) redis.DialHook { return next }
func (p *pipelineProbe) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(context.Context, redis.Cmder) error { return errors.New("unexpected standalone command") }
}
func (p *pipelineProbe) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		p.calls++
		p.commands = cmds
		return p.err
	}
}

func TestDeletePipeline(t *testing.T) {
	client := redis.NewClient(&redis.Options{})
	defer client.Close()
	probe := &pipelineProbe{}
	client.AddHook(probe)
	cache := NewFriendRelationCache(client)
	ctx := context.Background()
	if err := cache.Delete(ctx, "10", "20"); err != nil {
		t.Fatal(err)
	}
	if probe.calls != 1 || len(probe.commands) != 1 {
		t.Fatalf("pipelines=%d commands=%d", probe.calls, len(probe.commands))
	}
	if args := probe.commands[0].Args(); args[0] != "eval" || !slices.Equal(args[3:], []any{"im:perm:ver:friend:10:20", "im:friend:relation:10:20", "im:friend:relation:20:10"}) {
		t.Fatal(args)
	}
	probe.err = errors.New("pipeline failed")
	if err := cache.Delete(ctx, "10", "20"); !errors.Is(err, probe.err) {
		t.Fatalf("expected pipeline error, got %v", err)
	}
}
