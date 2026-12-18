package group

import (
	"context"
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"

	"IM_backend/configs"
	domain "IM_backend/core/domain/group"
)

type accessProbe struct {
	t             *testing.T
	calls         int
	group, member string
}

func (p *accessProbe) DialHook(next redis.DialHook) redis.DialHook { return next }
func (p *accessProbe) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(context.Context, redis.Cmder) error {
		p.t.Error("unexpected standalone Redis request")
		return errors.New("not pipelined")
	}
}
func (p *accessProbe) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		p.calls++
		if len(cmds) != 2 {
			p.t.Fatalf("got %d commands", len(cmds))
		}
		var err error
		for i, key := range []string{"im:group:7:info", "im:group:7:member:2"} {
			cmd := cmds[i].(*redis.StringCmd)
			if cmd.Name() != "get" || cmd.Args()[1] != key {
				p.t.Fatal(cmd.Args())
			}
			value := []string{p.group, p.member}[i]
			if value == "" {
				cmd.SetErr(redis.Nil)
				err = redis.Nil
			} else {
				cmd.SetVal(value)
			}
		}
		return err
	}
}

func TestGroupAccessPipeline(t *testing.T) {
	const group = `{"groupId":"7","status":1}`
	const member = `{"found":true,"status":1,"role":1}`
	for _, tc := range []struct {
		name, info, user                      string
		groupHit, memberHit, present, invalid bool
	}{
		{"hot", group, member, true, true, true, false},
		{"cold", "", "", false, false, false, false},
		{"member only", "", member, false, true, true, false},
		{"group only", group, "", true, false, false, false},
		{"negative", group, `{"found":false}`, true, true, false, false},
		{"wrong group", `{"groupId":"8","status":1}`, member, false, true, true, true},
		{"broken member", group, "{", true, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := redis.NewClient(&redis.Options{})
			defer client.Close()
			probe := &accessProbe{t: t, group: tc.info, member: tc.user}
			client.AddHook(probe)
			s, err := NewGroupMemberCache(client, configs.MessageConfig{}).GetGroupAccess(context.Background(), "7", "2")
			if probe.calls != 1 || (s.Group != nil) != tc.groupHit || s.MemberHit != tc.memberHit || (s.Member != nil) != tc.present || (err != nil) != tc.invalid {
				t.Fatalf("calls=%d result=%+v err=%v", probe.calls, s, err)
			}
			if s.Member != nil && s.Member.Status != domain.Active {
				t.Fatal(s.Member)
			}
		})
	}
}
