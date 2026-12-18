package group

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"IM_backend/configs"
	permission "IM_backend/core/application/ports/cache"
	fc "IM_backend/core/application/ports/cache/friend"
	gc "IM_backend/core/application/ports/cache/group"
	domain "IM_backend/core/domain/group"
	cache "IM_backend/core/infra/cache"
	friend "IM_backend/core/infra/cache/friend"
)

// LINKCHAT_TEST_CONFIG 指向可用于集成测试的配置。仅操作随机前缀的测试 ID。
func TestPermissionLua(t *testing.T) {
	path := os.Getenv("LINKCHAT_TEST_CONFIG")
	if path == "" {
		t.Skip("requires LINKCHAT_TEST_CONFIG")
	}
	cfg := configs.LoadConfig(path)
	client := cache.InitRedis(cfg.Database.Redis.DSN)
	defer client.Close()
	ctx := context.Background()
	id := "test-" + uuid.NewString()
	user := id + "u"
	defer client.Del(ctx, versionKey(id), GroupInfoKey(id), GroupMemberKey(id, user), "im:perm:ver:friend:"+id+":"+user, "im:friend:relation:"+id+":"+user, "im:friend:relation:"+user+":"+id)
	info := NewGroupInfoCache(client)
	members := NewGroupMemberCache(client, cfg.Message)
	friends := friend.NewFriendRelationCache(client)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	stale := func(err error) {
		t.Helper()
		if !errors.Is(err, permission.ErrVersionChanged) {
			t.Fatalf("expected conflict, got %v", err)
		}
	}
	old, err := info.InfoVersion(ctx, id)
	must(err)
	versions, err := info.InfoVersions(ctx, []string{id})
	must(err)
	group := &domain.Group{GroupID: id, Status: domain.Normal}
	state := &gc.MemberState{Status: domain.Active}
	must(info.SetGroupInfo(ctx, group, time.Minute, old))
	must(members.SetMember(ctx, id, user, state, old))
	must(members.InvalidateMembership(ctx, id, user))
	stale(info.SetGroupInfo(ctx, group, time.Minute, old))
	stale(info.SetGroupInfos(ctx, []*domain.Group{group}, time.Minute, versions))
	stale(members.SetMember(ctx, id, user, state, old))
	stale(members.SetMemberNotFound(ctx, id, user, old))
	snap, err := members.GetGroupAccess(ctx, id, user)
	must(err)
	if snap.MemberHit || snap.Group != nil {
		t.Fatal("stale permission restored")
	}
	v, err := members.MemberVersion(ctx, id)
	must(err)
	must(members.SetMemberNotFound(ctx, id, user, v))
	must(info.DeleteGroupInfo(ctx, id))
	stale(members.SetMember(ctx, id, user, state, v))
	snap, err = members.GetGroupAccess(ctx, id, user)
	must(err)
	if !snap.MemberHit || snap.Member != nil {
		t.Fatal("negative entry lost")
	}
	ver, err := friends.Version(ctx, id, user)
	must(err)
	relation := &fc.Relation{Exists: true}
	must(friends.Set(ctx, id, user, relation, time.Minute, ver))
	must(friends.Set(ctx, user, id, relation, time.Minute, ver))
	must(friends.Delete(ctx, user, id))
	stale(friends.Set(ctx, id, user, relation, time.Minute, ver))
	stale(friends.Set(ctx, user, id, &fc.Relation{}, time.Minute, ver))
	for _, pair := range [][2]string{{id, user}, {user, id}} {
		_, hit, err := friends.Get(ctx, pair[0], pair[1])
		must(err)
		if hit {
			t.Fatal("friend relation restored")
		}
	}
}
