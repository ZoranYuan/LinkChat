package ws

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	eventport "IM_backend/core/application/ports/events"
	"IM_backend/core/infra/metrics"
)

var ErrGatewayClosed = errors.New("实时通道网关已关闭")

type Gateway struct {
	// 只在握手查询期间记录本机订阅变更，避免注册时重新绑定已被移出的成员。
	pendingGroups map[*Connection]map[string]bool
	// 群状态只检查一次，接收者直接使用本机在线订阅索引。
	mu                sync.RWMutex
	connections       map[string]*Connection
	userConnections   map[string]map[string]struct{} //  用户当前有哪些在线连接
	groupConnections  map[string]map[string]struct{} //  群聊当前有哪些在线成员连接
	connectionGroups  map[string]*sync.Map           //  连接所属哪些在线群聊，断线时反向清理
	networkCtx        context.Context
	cancelNetworkCtx  context.CancelFunc
	businessCtx       context.Context
	cancelBusinessCtx context.CancelFunc
	dispatchWg        sync.WaitGroup
	closing           bool
}

func NewGateway(serviceCtx context.Context) *Gateway {
	networkCtx, cancelNetworkCtx := context.WithCancel(serviceCtx)
	businessCtx, cancelBusinessCtx := context.WithCancel(serviceCtx)
	return &Gateway{
		pendingGroups:     make(map[*Connection]map[string]bool),
		networkCtx:        networkCtx,
		cancelNetworkCtx:  cancelNetworkCtx,
		businessCtx:       businessCtx,
		cancelBusinessCtx: cancelBusinessCtx,
		connections:       make(map[string]*Connection),
		userConnections:   make(map[string]map[string]struct{}),
		groupConnections:  make(map[string]map[string]struct{}),
		connectionGroups:  make(map[string]*sync.Map),
	}
}

func (g *Gateway) NetworkContext() context.Context {
	return g.networkCtx
}

func (g *Gateway) SweepHiddenConnections(ctx context.Context, interval, hiddenTimeout time.Duration) {
	if interval <= 0 || hiddenTimeout <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				for _, connection := range g.snapshot() {
					if connection.CloseIfPageHiddenExpired(now, hiddenTimeout) {
						log.Printf("回收页面长期隐藏的 WebSocket 连接：user=%s connection=%s hidden_timeout=%s",
							connection.UserID(), connection.ConnectionID(), hiddenTimeout)
					}
				}
			}
		}
	}()
}

// 服务器退出
func (g *Gateway) Shutdown(ctx context.Context) error {
	g.mu.Lock()
	g.closing = true
	g.mu.Unlock()

	// 网络先停止接收，业务分发正常排空后取消；超时则提前通知业务中断。
	g.cancelNetworkCtx()
	defer g.cancelBusinessCtx()

	done := make(chan struct{})
	go func() {
		g.dispatchWg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *Gateway) beginGroupLoad(c *Connection) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pendingGroups[c] = make(map[string]bool)
}

// 调用者持有写锁，先应用上线快照，再应用查询期间的加群、移出或解散事件。
func (g *Gateway) bindLoadedGroupsLocked(c *Connection, ids []string) {
	changes := g.pendingGroups[c]
	delete(g.pendingGroups, c)
	if len(changes) == 0 {
		g.bindOnlineGroupsLocked(c, ids)
		return
	}
	for _, id := range ids {
		if _, changed := changes[id]; !changed {
			g.bindOnlineGroupsLocked(c, []string{id})
		}
	}
	for id, joined := range changes {
		if joined {
			g.bindOnlineGroupsLocked(c, []string{id})
		}
	}
}

func (g *Gateway) RegisterAndStart(
	connection *Connection,
	groupIDs []string,
	handler MessageHandler,
	onClose func(*Connection),
) error {
	g.mu.Lock()
	if g.closing {
		delete(g.pendingGroups, connection)
		g.mu.Unlock()
		metrics.WSConnectionsTotal.WithLabelValues("rejected").Inc()
		connection.Close()
		return ErrGatewayClosed
	}

	g.registerLocked(connection)
	g.bindLoadedGroupsLocked(connection, groupIDs)
	g.dispatchWg.Add(1)
	connection.Start(g.businessCtx, handler, onClose, func(_ *Connection) {
		g.dispatchWg.Done()
	})
	g.mu.Unlock()
	return nil
}

func (g *Gateway) registerLocked(connection *Connection) {
	connectionID := connection.ConnectionID()
	if _, exists := g.connections[connectionID]; !exists {
		metrics.WSActiveConnections.Inc()
		metrics.WSConnectionsTotal.WithLabelValues("opened").Inc()
	}
	g.connections[connectionID] = connection
	ids := g.userConnections[connection.UserID()]
	if ids == nil {
		ids = make(map[string]struct{})
		g.userConnections[connection.UserID()] = ids
	}
	ids[connection.ConnectionID()] = struct{}{}
}

func (g *Gateway) Unregister(connection *Connection) {
	g.mu.Lock()
	connectionID := connection.ConnectionID()
	// 只允许当前索引指向的连接清理自身，避免过期清理误删新连接的索引。
	if current := g.connections[connectionID]; current != connection {
		g.mu.Unlock()
		return
	}
	delete(g.connections, connectionID)
	metrics.WSActiveConnections.Dec()
	metrics.WSConnectionsTotal.WithLabelValues("closed").Inc()
	ids := g.userConnections[connection.UserID()]
	delete(ids, connectionID)
	if len(ids) == 0 {
		delete(g.userConnections, connection.UserID())
	}
	connection.groups.Range(func(key, _ any) bool {
		groupID := key.(string)
		connection.groups.Delete(key)
		connections := g.groupConnections[groupID]
		delete(connections, connectionID)
		if len(connections) == 0 {
			delete(g.groupConnections, groupID)
		}
		return true
	})
	delete(g.connectionGroups, connectionID)
	g.mu.Unlock()
}

// CloseAuthSession 关闭指定用户认证会话下的全部本机 WebSocket 连接。
func (g *Gateway) CloseAuthSession(userID, sessionID string) int {
	if userID == "" || sessionID == "" {
		return 0
	}
	g.mu.RLock()
	ids := g.userConnections[userID]
	connections := make([]*Connection, 0, len(ids))
	for connectionID := range ids {
		connection := g.connections[connectionID]
		if connection != nil && connection.AuthSessionID() == sessionID {
			connections = append(connections, connection)
		}
	}
	g.mu.RUnlock()

	for _, connection := range connections {
		connection.Close()
	}
	return len(connections)
}

func (g *Gateway) DeliverMessageToUser(userID string, event eventport.MessagePushEvent) error {
	return g.deliverToUser(userID, eventport.TypeMessagePush, messagePushToPB(event))
}

func (g *Gateway) DeliverMessageReadNotice(userID string, event eventport.MessageReadNoticeEvent) error {
	return g.deliverToUser(userID, eventport.TypeMessageReadNotice, messageReadNoticeToPB(event))
}

func (g *Gateway) DeliverConversationCreated(userID string, event eventport.ConversationCreatedEvent) error {
	return g.deliverToUser(userID, eventport.TypeConversationCreated, conversationCreatedToPB(event))
}

func (g *Gateway) DeliverFriendRequestNotice(userID string, event eventport.FriendRequestNoticeEvent) error {
	return g.deliverToUser(userID, eventport.TypeFriendRequestNotice, friendRequestNoticeToPB(event))
}

func (g *Gateway) DeliverGroupMessageNotice(groupID string, event eventport.GroupMessageNoticeEvent) error {
	return g.deliverToGroup(groupID, eventport.TypeGroupMessageNotice, groupMessageNoticeToPB(event), "")
}

func (g *Gateway) DeliverMessageToOnlineGroupMembers(groupID string, event eventport.MessagePushEvent, excludeUserID string) error {
	return g.deliverToGroup(groupID, eventport.TypeMessagePush, messagePushToPB(event), excludeUserID)
}

func (g *Gateway) deliverToUser(userID, eventType string, event proto.Message) error {
	payload, err := proto.Marshal(event)
	if err != nil {
		return err
	}
	message := Message{Op: eventType, Data: payload}
	for _, connection := range g.connectionsForUser(userID) {
		if err := connection.Enqueue(message); err != nil {
			connection.Close()
			log.Printf("WS 用户推送失败：user=%s connection=%s event=%s error=%v", userID, connection.ConnectionID(), eventType, err)
		}
	}
	return nil
}

// BindOnlineGroups 供运行时动态入群等场景调用，调用方无需持有锁。
func (g *Gateway) BindOnlineGroups(connection *Connection, groupIDs []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bindOnlineGroupsLocked(connection, groupIDs)
}

func (g *Gateway) bindOnlineGroupsLocked(connection *Connection, groupIDs []string) {
	if connection == nil || g.closing {
		return
	}
	connectionID := connection.ConnectionID()
	if g.connections[connectionID] != connection {
		return
	}
	g.connectionGroups[connectionID] = &connection.groups
	for _, groupID := range groupIDs {
		if groupID == "" {
			continue
		}
		connections := g.groupConnections[groupID]
		if connections == nil {
			connections = make(map[string]struct{})
			g.groupConnections[groupID] = connections
		}
		connections[connectionID] = struct{}{}
		connection.groups.LoadOrStore(groupID, new(membershipToken))
	}
}

func (g *Gateway) deliverToGroup(groupID, eventType string, event proto.Message, excludeUserID string) error {
	if g.OnlineGroupConnectionCount(groupID) == 0 {
		return nil
	}
	payload, err := proto.Marshal(event)
	if err != nil {
		return err
	}
	for _, recipient := range g.connectionsForGroup(groupID) {
		connection := recipient.conn
		message := Message{Op: eventType, Data: payload, GroupID: groupID, membership: recipient.membership}
		// 排除发送者自身
		if excludeUserID != "" && connection.UserID() == excludeUserID {
			continue
		}

		if err := connection.Enqueue(message); err != nil {
			// 当前 Connection 投递失败，主动断开，然后让前端重新连接并同步消息。
			connection.Close()

			log.Printf(
				"WS 群聊推送失败：group=%s user=%s connection=%s event=%s error=%v",
				groupID,
				connection.UserID(),
				connection.ConnectionID(),
				eventType,
				err,
			)
			continue
		}
	}
	return nil
}

// OnlineGroupConnectionCount 直接读取当前节点的群聊连接索引。
func (g *Gateway) OnlineGroupConnectionCount(groupID string) int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.groupConnections[groupID])
}

func (g *Gateway) connectionsForUser(userID string) []*Connection {
	g.mu.RLock()
	defer g.mu.RUnlock()
	ids := g.userConnections[userID]
	result := make([]*Connection, 0, len(ids))
	for id := range ids {
		if connection := g.connections[id]; connection != nil {
			result = append(result, connection)
		}
	}
	return result
}

type recipient struct {
	conn       *Connection
	membership *membershipToken
}

func (g *Gateway) connectionsForGroup(groupID string) []recipient {
	g.mu.RLock()
	defer g.mu.RUnlock()
	ids := g.groupConnections[groupID]
	result := make([]recipient, 0, len(ids))
	for id := range ids {
		if conn := g.connections[id]; conn != nil {
			if token, ok := conn.groups.Load(groupID); ok {
				result = append(result, recipient{conn, token.(*membershipToken)})
			}
		}
	}
	return result
}

func (g *Gateway) snapshot() []*Connection {
	g.mu.RLock()
	defer g.mu.RUnlock()
	result := make([]*Connection, 0, len(g.connections))
	for _, connection := range g.connections {
		result = append(result, connection)
	}
	return result
}

func (g *Gateway) JoinOnlineGroup(groupID, userID string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for c, changes := range g.pendingGroups {
		if c.UserID() == userID {
			changes[groupID] = true
		}
	}
	for id := range g.userConnections[userID] {
		g.bindOnlineGroupsLocked(g.connections[id], []string{groupID})
	}
}

func (g *Gateway) RemoveOnlineMember(groupID, userID string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for c, changes := range g.pendingGroups {
		if c.UserID() == userID {
			changes[groupID] = false
		}
	}
	for id := range g.userConnections[userID] {
		delete(g.groupConnections[groupID], id)
		if groups := g.connectionGroups[id]; groups != nil {
			groups.Delete(groupID)
		}
	}
	if len(g.groupConnections[groupID]) == 0 {
		delete(g.groupConnections, groupID)
	}
}

func (g *Gateway) RemoveOnlineGroup(groupID string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, changes := range g.pendingGroups {
		changes[groupID] = false
	}
	for id := range g.groupConnections[groupID] {
		if groups := g.connectionGroups[id]; groups != nil {
			groups.Delete(groupID)
		}
	}
	delete(g.groupConnections, groupID)
}
