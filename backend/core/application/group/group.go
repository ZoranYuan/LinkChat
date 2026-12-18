package group

import (
	"context"
	"errors"
	"hash/crc32"
	"log"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"IM_backend/configs"
	conversationapp "IM_backend/core/application/conversation"
	permission "IM_backend/core/application/ports/cache"
	groupcache "IM_backend/core/application/ports/cache/group"
	idport "IM_backend/core/application/ports/id"
	"IM_backend/core/application/ports/transaction"
	domainconversation "IM_backend/core/domain/conversation"
	domaingroup "IM_backend/core/domain/group"
	domainuser "IM_backend/core/domain/user"
)

type GroupSessions interface {
	JoinOnlineGroup(groupID, userID string)
	RemoveOnlineMember(groupID, userID string)
	RemoveOnlineGroup(groupID string)
}

type GroupApplication struct {
	membershipLocks            [256]sync.Mutex
	infoLoads                  singleflight.Group
	users                      domainuser.UserRepository
	sessions                   GroupSessions
	config                     configs.GroupConfig
	groupRepository            domaingroup.GroupRepository
	groupMemberRepository      domaingroup.GroupMemberRepository
	userConversationRepository domainconversation.UserConversationRepository
	conversationRepository     domainconversation.ConversationRepository
	conversationApplication    *conversationapp.ConversationApplication
	groupCache                 groupcache.GroupCache
	groupMemberCache           groupcache.GroupMemberCache
	groupInfoCache             groupcache.GroupInfoCache
	groupInfoCacheTTL          time.Duration
	txManager                  transaction.Manager
	idGenerator                idport.Generator
}

func NewGroupApplication(groupRepository domaingroup.GroupRepository,
	groupMemberRepository domaingroup.GroupMemberRepository,
	userConversationRepository domainconversation.UserConversationRepository,
	conversationRepository domainconversation.ConversationRepository,
	groupCache groupcache.GroupCache,
	groupMemberCache groupcache.GroupMemberCache,
	txManager transaction.Manager,
	idGenerator idport.Generator,
	config configs.GroupConfig,
	users domainuser.UserRepository,
	sessions GroupSessions,
) *GroupApplication {
	return &GroupApplication{
		users:                      users,
		sessions:                   sessions,
		config:                     config,
		groupRepository:            groupRepository,
		groupMemberRepository:      groupMemberRepository,
		conversationRepository:     conversationRepository,
		userConversationRepository: userConversationRepository,
		groupCache:                 groupCache,
		groupMemberCache:           groupMemberCache,
		txManager:                  txManager,
		idGenerator:                idGenerator,
	}
}

func (ra *GroupApplication) SetGroupInfoCache(cache groupcache.GroupInfoCache, ttl time.Duration) {
	if ra != nil {
		ra.groupInfoCache = cache
		ra.groupInfoCacheTTL = ttl
	}
}

func (ra *GroupApplication) SetConversationApplication(application *conversationapp.ConversationApplication) {
	ra.conversationApplication = application
}

func (ra *GroupApplication) Create(ctx context.Context, userID, groupName, avatar, description string) (*GroupAppDTO, error) {
	groupID, err := ra.idGenerator.Generate()
	if err != nil {
		return nil, err
	}
	conversationID, err := ra.idGenerator.Generate()
	if err != nil {
		return nil, err
	}

	group, err := domaingroup.NewGroup(groupID, userID, description, groupName, avatar, ra.config.MaxMembers)
	if err != nil {
		if errors.Is(err, domaingroup.ErrGroupNameRequired) {
			return nil, ErrGroupNameRequired
		} else {
			return nil, ErrUnknown
		}
	}
	groupMember := domaingroup.NewGroupMember(userID, groupID, domaingroup.HomeOwner)
	groupMember.Join()

	conversation := domainconversation.NewGroupConversation(conversationID, groupID)

	userConversation := domainconversation.BuildUserConversation(
		userID,
		conversationID,
		0,
	)

	inviteCode, err := ra.groupCache.UpdateInviteCode(ctx, groupID, time.Duration(ra.config.InviteCodeTTLSeconds)*time.Second)
	if err != nil {
		log.Println("生成邀请码失败：", err)
		return nil, ErrInviteCodeUnavailable
	}

	if err := ra.changeMembership(ctx, groupID, func(tx any) error {
		groupRepository := ra.groupRepository.WithTx(tx)
		groupMemberRepository := ra.groupMemberRepository.WithTx(tx)
		conversationRepository := ra.conversationRepository.WithTx(tx)
		userConversationRepository := ra.userConversationRepository.WithTx(tx)

		if err := groupRepository.Create(group); err != nil {
			if errors.Is(err, domaingroup.ErrDuplicateCreation) {
				return ErrConcurrentUpdate
			}
			return err
		}

		if _, err := groupMemberRepository.JoinGroup(groupMember); err != nil {
			return err
		}

		if err := conversationRepository.CreateConversation(ctx, conversation); err != nil {
			return err
		}

		if err := userConversationRepository.CreateUserConversation(ctx, userConversation); err != nil {
			return err
		}
		return nil
	}, func() { ra.sessions.JoinOnlineGroup(groupID, userID) }); err != nil {
		if cleanupErr := ra.groupCache.DeleteInviteCode(ctx, groupID); cleanupErr != nil {
			log.Println("清理邀请码缓存失败：", cleanupErr)
		}
		return nil, err
	}
	ra.invalidateGroupMember(ctx, groupID, userID)
	ra.conversationApplication.CacheConversationInfo(ctx, conversation)

	return toGroupAppDTO(group, inviteCode), nil
}

func (ra *GroupApplication) Invite(ctx context.Context, userID, groupID string) (string, error) {
	group, err := ra.GetActiveGroup(ctx, groupID)
	if err != nil {
		if errors.Is(err, domaingroup.ErrGroupNotFound) {
			return "", ErrGroupNotFound
		}

		log.Println("查询群聊失败：", err)
		return "", ErrUnknown
	}

	groupMember, err := ra.groupMemberRepository.FindGroupMemberByUserIDAndGroupID(userID, groupID)
	if err != nil {
		if errors.Is(err, domaingroup.ErrMemberNotFound) {
			return "", ErrNotGroupMember
		}
		return "", ErrUnknown
	}

	if err := groupMember.Invite(); err != nil {
		return "", ErrPermissionDenied
	}

	if !group.Invite() {
		return "", ErrGroupUnavailable
	}

	inviteCode, err := ra.groupCache.UpdateInviteCode(ctx, groupID, time.Duration(ra.config.InviteCodeTTLSeconds)*time.Second)

	if err != nil {
		log.Println("获取邀请码失败：", err)
		return "", ErrInviteCodeUnavailable
	}

	// 写邀请码时可能恰逢解散。若解散已提交，清掉迟到的双向映射。
	if _, err := ra.groupRepository.FindGroupByGroupIDAndStatus(groupID, int(domaingroup.Normal)); err != nil {
		if errors.Is(err, domaingroup.ErrGroupNotFound) {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			if delErr := ra.groupCache.DeleteInviteCode(cleanup, groupID); delErr != nil {
				log.Printf("清理失效邀请码失败 group=%s err=%v", groupID, delErr)
			}
		}
		return "", err
	}
	return inviteCode, nil
}

// GetActiveGroup 复用基础信息缓存，统一拒绝已失效的群聊。
func (ra *GroupApplication) GetActiveGroup(ctx context.Context, groupID string) (*domaingroup.Group, error) {
	group, err := ra.GetGroupInfo(ctx, groupID)
	if err != nil {
		return nil, err
	}
	if group.Status != domaingroup.Normal {
		return nil, domaingroup.ErrGroupNotFound
	}
	return group, nil
}

func (ra *GroupApplication) GetActiveGroups(ctx context.Context, groupIDs []string) (map[string]*domaingroup.Group, error) {
	groups := make(map[string]*domaingroup.Group, len(groupIDs))
	if len(groupIDs) == 0 {
		return groups, nil
	}

	groupByID := make(map[string]*domaingroup.Group, len(groupIDs))
	if ra.groupInfoCache != nil {
		cached, err := ra.groupInfoCache.GetGroupInfos(ctx, groupIDs)
		if err != nil {
			log.Printf("批量读取群聊基础信息缓存失败：group_count=%d error=%v", len(groupIDs), err)
		} else {
			groupByID = cached
		}
	}

	missIDs := make([]string, 0, len(groupIDs))
	for _, groupID := range groupIDs {
		if groupByID[groupID] == nil {
			missIDs = append(missIDs, groupID)
		}
	}
	var versions map[string]string
	if ra.groupInfoCache != nil && len(missIDs) > 0 {
		var err error
		versions, err = ra.groupInfoCache.InfoVersions(ctx, missIDs)
		if err != nil {
			versions = nil
			log.Printf("读取群版本失败: %v", err)
		}
	}
	databaseGroups, err := ra.groupRepository.ListGroupsByIDs(ctx, missIDs)
	if err != nil {
		return nil, err
	}
	for _, group := range databaseGroups {
		groupByID[group.GroupID] = group
	}
	if ra.groupInfoCache != nil && ra.groupInfoCacheTTL > 0 && len(databaseGroups) > 0 && versions != nil {
		if err := ra.groupInfoCache.SetGroupInfos(ctx, databaseGroups, ra.groupInfoCacheTTL, versions); err != nil {
			if errors.Is(err, permission.ErrVersionChanged) {
				// 只重读一次，不再回填，避免单群版本变化使整批群资料消失。
				fresh, readErr := ra.groupRepository.ListGroupsByIDs(ctx, missIDs)
				if readErr != nil {
					return nil, readErr
				}
				for _, id := range missIDs {
					delete(groupByID, id)
				}
				for _, group := range fresh {
					groupByID[group.GroupID] = group
				}
			} else {
				log.Printf("批量回填群聊基础信息缓存失败：group_count=%d error=%v", len(databaseGroups), err)
			}
		}
	}

	for _, groupID := range groupIDs {
		if group := groupByID[groupID]; group != nil && group.Status == domaingroup.Normal {
			groups[groupID] = group
		}
	}
	return groups, nil
}

// GetGroupInfo 先读 Redis；缓存未命中或不可用时回源 MySQL 并尝试回填。
func (ra *GroupApplication) GetGroupInfo(ctx context.Context, groupID string) (*domaingroup.Group, error) {
	if groupID == "" {
		return nil, domaingroup.ErrGroupNotFound
	}
	if ra.groupInfoCache != nil {
		cached, found, err := ra.groupInfoCache.GetGroupInfo(ctx, groupID)
		if err == nil && found && cached != nil {
			return cached, nil
		}
		if err != nil {
			log.Printf("读取群聊基础信息缓存失败，回源 MySQL：group=%s error=%v", groupID, err)
		}
	}

	return ra.LoadGroupInfo(ctx, groupID)
}

// LoadGroupInfo 供单查和 Pipeline 未命中时共用，按群合并并发回源。
func (ra *GroupApplication) LoadGroupInfo(ctx context.Context, groupID string) (*domaingroup.Group, error) {
	result := ra.infoLoads.DoChan(groupID, func() (any, error) {
		var version string
		if ra.groupInfoCache != nil {
			v, e := ra.groupInfoCache.InfoVersion(ctx, groupID)
			if e == nil {
				version = v
			}
		}
		group, err := ra.groupRepository.FindGroupByGroupID(ctx, groupID)
		if err != nil {
			return nil, err
		}
		if group == nil {
			return nil, domaingroup.ErrGroupNotFound
		}
		if version != "" && ra.groupInfoCacheTTL > 0 {
			if err := ra.groupInfoCache.SetGroupInfo(ctx, group, ra.groupInfoCacheTTL, version); err != nil {
				if errors.Is(err, permission.ErrVersionChanged) {
					return nil, err
				}
				log.Printf("群信息回填失败 group=%s err=%v", groupID, err)
			}
		}
		return group, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-result:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.(*domaingroup.Group), nil
	}
}

func (ra *GroupApplication) invalidateGroupInfo(ctx context.Context, id string) {
	if ra.groupInfoCache == nil {
		return
	}
	permission.Invalidate(ctx, "group", func(c context.Context) error { return ra.groupInfoCache.DeleteGroupInfo(c, id) }, "group", id)
}

func (ra *GroupApplication) invalidateGroupMember(ctx context.Context, id, user string) {
	if ra.groupMemberCache == nil {
		ra.invalidateGroupInfo(ctx, id)
		return
	}
	permission.Invalidate(ctx, "membership", func(c context.Context) error { return ra.groupMemberCache.InvalidateMembership(c, id, user) }, "group", id, "user", user)
}

// MySQL 行锁在 Commit 后释放。让同群的提交与本机索引变更按同一顺序执行，
// 防止晚到的 Join 回调撤销后提交的踢人/解散。Redis 清理在锁外执行。
func (ra *GroupApplication) changeMembership(ctx context.Context, id string, write func(any) error, afterCommit func()) error {
	lock := &ra.membershipLocks[crc32.ChecksumIEEE([]byte(id))%uint32(len(ra.membershipLocks))]
	lock.Lock()
	defer lock.Unlock()
	if err := ra.txManager.WithinTransaction(ctx, write); err != nil {
		return err
	}
	afterCommit()
	return nil
}
