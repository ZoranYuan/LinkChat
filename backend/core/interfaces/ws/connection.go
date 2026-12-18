package ws

import (
	eventport "IM_backend/core/application/ports/events"
	"IM_backend/core/infra/metrics"
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	gorilla "github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"IM_backend/configs"
	wspb "IM_backend/core/interfaces/ws/pb"
)

var (
	ErrConnectionClosed          = errors.New("实时通道连接已关闭")
	ErrOutboundQueueFull         = errors.New("实时通道发送队列已满")
	ErrInvalidConnectionIdentity = errors.New("非法的连接身份")
)

type Platform string

const PlatfromWeb Platform = "web"

// ConnectionIdentity 区分认证登录会话与具体的 WebSocket 连接。
type ConnectionIdentity struct {
	Platform      Platform
	UserID        string
	DeviceID      string
	AuthSessionID string
	ConnectionID  string
}

// NewConnectionIdentity 为每次连接生成独立 ID；AuthSessionID 仍来自 JWT 的 sid。
func NewConnectionIdentity(userID, deviceID, platform, authSessionID string) (ConnectionIdentity, error) {
	identity := ConnectionIdentity{
		UserID:        strings.TrimSpace(userID),
		DeviceID:      strings.TrimSpace(deviceID),
		Platform:      Platform(strings.ToLower(strings.TrimSpace(platform))),
		AuthSessionID: strings.TrimSpace(authSessionID),
		ConnectionID:  uuid.NewString(),
	}

	if identity.UserID == "" || identity.DeviceID == "" || identity.AuthSessionID == "" {
		return ConnectionIdentity{}, ErrInvalidConnectionIdentity
	}

	switch identity.Platform {
	case PlatfromWeb:
		return identity, nil
	default:
		return ConnectionIdentity{}, ErrInvalidConnectionIdentity
	}
}

// 非零大小保证不同入群周期的指针不同。
type membershipToken struct{ _ byte }

type Message struct {
	GroupID            string
	membership         *membershipToken // 每次重新入群都有新的标识，旧批次不能随重新入群复活。
	Op                 string
	Data               []byte
	outboundEnqueuedAt time.Time
}

type MessageHandler func(context.Context, *Connection, string, []byte)

type Connection struct {
	conn *gorilla.Conn
	ctx  context.Context // 网络读写随连接关闭而取消。

	identity ConnectionIdentity
	groups   sync.Map // groupID -> membership，共享 Gateway 反向索引

	pendingBatch      *PendingBatch
	pendingBatchTimer *time.Ticker

	config   configs.WebSocketConfig
	outbound chan Message

	inbound chan Message

	cancel        context.CancelFunc
	closeOnce     sync.Once
	visibilityMu  sync.RWMutex
	hiddenSince   time.Time
	hiddenReclaim bool
}

func NewConnection(networkCtx context.Context, conn *gorilla.Conn, identity ConnectionIdentity, config configs.WebSocketConfig) *Connection {
	ctx, cancel := context.WithCancel(networkCtx)
	return &Connection{
		conn:     conn,
		ctx:      ctx,
		cancel:   cancel,
		identity: identity,
		config:   config,
		pendingBatch: &PendingBatch{
			items: make(map[string]*PendingBatchItem),
		},
		outbound: make(chan Message, config.MaxMessageSendBufferSize),
		inbound:  make(chan Message, config.MaxMessageSendBufferSize),
	}
}

func (s *Connection) marshalBatch(batch *MessageBatch) ([]byte, error) {
	frames := make([]*wspb.WsFrame, 0, len(batch.Messages))

	for _, message := range batch.Messages {
		frames = append(frames, &wspb.WsFrame{
			Op:   message.Op,
			Data: message.Data,
		})
	}

	batchData, err := proto.Marshal(&wspb.EventBatch{
		Frames:  frames,
		BatchId: batch.BatchID,
	})

	if err != nil {
		return nil, fmt.Errorf("序列化消息批次失败: %w", err)
	}

	payload, err := proto.Marshal(&wspb.WsFrame{
		Op:   eventport.TypeEventBatch,
		Data: batchData,
	})

	if err != nil {
		return nil, fmt.Errorf("序列化批量消息帧失败: %w", err)
	}

	return payload, nil
}

func (s *Connection) sendBatch(batch *MessageBatch) error {
	// 聚合协程在出队后仍读取原切片统计耗时。只复制事件头，正文保持只读共享。
	batch = &MessageBatch{BatchID: batch.BatchID, Messages: s.filterEvents(slices.Clone(batch.Messages))}
	if len(batch.Messages) == 0 {
		return nil
	}
	if batch.BatchID == "" {
		batch.BatchID = uuid.NewString()
	}
	payload, err := s.marshalBatch(batch)
	if err != nil {
		return err
	}

	s.pendingBatch.addPending(batch.BatchID, batch.Messages, s.config.BatchAckTimeoutSeconds)

	return s.write(gorilla.BinaryMessage, payload)
}

func (s *Connection) Start(businessCtx context.Context, handler MessageHandler, onClose, onDispatchDone func(*Connection)) {
	accumulator := NewBatchMessageAccumulator(s.config)
	batchQueue := make(chan *MessageBatch, s.config.BatchReadyQueueSize)

	go func() {
		if onDispatchDone != nil {
			defer onDispatchDone(s)
		}
		s.dispatchLoop(businessCtx, handler)
	}()
	go s.readLoop(onClose)
	go s.accumulateLoop(accumulator, batchQueue)
	go s.sendLoop(batchQueue)
}

func (s *Connection) Close() {
	s.closeOnce.Do(func() {
		// 停止接受新的出站消息；读写循环退出后分别清理自己的队列。
		s.cancel()
		if s.conn != nil {
			_ = s.conn.WriteControl(
				gorilla.CloseMessage,
				gorilla.FormatCloseMessage(gorilla.CloseNormalClosure, ""),
				time.Now().Add(time.Duration(s.config.CloseTimeoutSeconds)*time.Second),
			)
			_ = s.conn.Close()
		}
	})
}

func (s *Connection) Enqueue(message Message) error {
	// 记录时间埋点
	message.outboundEnqueuedAt = time.Now()
	select {
	case <-s.ctx.Done():
		return ErrConnectionClosed
	case s.outbound <- message:
		return nil
	default:
		return ErrOutboundQueueFull
	}
}

func (s *Connection) UserID() string        { return s.identity.UserID }
func (s *Connection) DeviceID() string      { return s.identity.DeviceID }
func (s *Connection) AuthSessionID() string { return s.identity.AuthSessionID }
func (s *Connection) ConnectionID() string  { return s.identity.ConnectionID }

func (s *Connection) Platform() Platform {
	return s.identity.Platform
}

// SetPageHidden 记录页面连续隐藏的起点；重复 hidden 不延长回收期限。
func (s *Connection) SetPageHidden(hidden bool, now time.Time) {
	s.visibilityMu.Lock()
	defer s.visibilityMu.Unlock()
	if s.hiddenReclaim {
		return
	}

	if hidden {
		if s.hiddenSince.IsZero() {
			s.hiddenSince = now
		}
		return
	}
	s.hiddenSince = time.Time{}
}

// CloseIfPageHiddenExpired 原子确认隐藏超时并标记回收，避免可见状态与扫描关闭竞态。
func (s *Connection) CloseIfPageHiddenExpired(now time.Time, timeout time.Duration) bool {
	if timeout <= 0 {
		return false
	}
	s.visibilityMu.Lock()
	if s.hiddenSince.IsZero() || now.Sub(s.hiddenSince) < timeout || s.hiddenReclaim {
		s.visibilityMu.Unlock()
		return false
	}
	s.hiddenReclaim = true
	s.visibilityMu.Unlock()

	s.Close()
	return true
}

func (s *Connection) read() (*Message, error) {
	messageType, data, err := s.conn.ReadMessage()
	if err != nil {
		return nil, err
	}
	if messageType != gorilla.BinaryMessage {
		return nil, fmt.Errorf("不支持的实时通道消息类型：%d", messageType)
	}

	var frame wspb.WsFrame
	if err := proto.Unmarshal(data, &frame); err != nil {
		return nil, err
	}

	_ = s.conn.SetReadDeadline(time.Now().Add(time.Duration(s.config.PongWaitSeconds) * time.Second))
	return &Message{Op: frame.GetOp(), Data: frame.GetData()}, nil
}

func (s *Connection) PushProtobufEvent(op string, payload proto.Message) error {
	encoded, err := proto.Marshal(payload)
	if err != nil {
		return err
	}
	return s.Enqueue(Message{Op: op, Data: encoded})
}

// inbound 仅由 readLoop 关闭，正常断线后继续分发已经接收的消息。
func (s *Connection) dispatchLoop(businessCtx context.Context, handler MessageHandler) {
	if handler == nil {
		return
	}
	for message := range s.inbound {
		handler(businessCtx, s, message.Op, message.Data)
	}
}

func (s *Connection) readLoop(onClose func(*Connection)) {
	defer func() {
		s.Close()
		close(s.inbound)
		if onClose != nil {
			// 执行关闭连接的回调函数
			onClose(s)
		}
	}()

	_ = s.conn.SetReadDeadline(time.Now().Add(time.Duration(s.config.PongWaitSeconds) * time.Second))
	if s.config.MaxMessageSize > 0 {
		s.conn.SetReadLimit(int64(s.config.MaxMessageSize))
	}
	s.conn.SetPongHandler(func(string) error {
		return s.conn.SetReadDeadline(time.Now().Add(time.Duration(s.config.PongWaitSeconds) * time.Second))
	})

	for {
		message, err := s.read()
		// 慢连接直接关闭
		if err != nil {
			return
		}
		if s.ctx.Err() != nil {
			return
		}

		select {
		case <-s.ctx.Done():
			return
		case s.inbound <- *message:
		default:
			// 客户端请求处理不过来，关闭慢连接
			return
		}
	}
}

func (s *Connection) accumulateLoop(
	accumulator *BatchMessageAccumulator,
	batchQueue chan<- *MessageBatch,
) {
	defer close(batchQueue)
	defer s.Close()

	if accumulator == nil {
		log.Printf("WebSocket 聚合器未初始化：connection=%s", s.ConnectionID())
		return
	}
	defer accumulator.stop()

	emitBatch := func(batch *MessageBatch) error {
		if batch == nil {
			return nil
		}
		if err := s.ctx.Err(); err != nil {
			return err
		}

		select {
		case batchQueue <- batch:
			readyAt := time.Now()

			for _, message := range batch.Messages {
				if message.outboundEnqueuedAt.IsZero() {
					continue
				}

				metrics.WSOutboundToReadyDuration.Observe(
					readyAt.Sub(message.outboundEnqueuedAt).Seconds(),
				)
			}

			return nil

		case <-s.ctx.Done():
			// Connection 关闭了，当前批次被 cancel
			return s.ctx.Err()
		}
	}

	for {
		select {
		case <-s.ctx.Done():
			return

		case item, ok := <-s.outbound:
			if !ok || s.ctx.Err() != nil {
				return
			}

			if !s.CanDeliver(item) {
				continue
			}
			for _, batch := range accumulator.Append(item) {
				if err := emitBatch(batch); err != nil {
					if s.ctx.Err() == nil {
						log.Printf("提交 WebSocket 消息批次失败：connection=%s err=%v", s.ConnectionID(), err)
					}
					return
				}
			}

		case <-accumulator.timer.C:
			if err := s.ctx.Err(); err != nil {
				return
			}
			// 一批数据到时间了，依旧封口
			if err := emitBatch(accumulator.flush()); err != nil {
				if s.ctx.Err() == nil {
					log.Printf("提交 WebSocket 定时消息批次失败：connection=%s err=%v", s.ConnectionID(), err)
				}
				return
			}
		}
	}
}

func (s *Connection) sendLoop(
	batchQueue <-chan *MessageBatch,
) {
	defer s.Close()

	if s.config.PingPeriodSeconds <= 0 {
		log.Printf("WebSocket Ping 间隔配置无效：connection=%s", s.ConnectionID())
		return
	}

	pingTicker := time.NewTicker(time.Duration(s.config.PingPeriodSeconds) * time.Second)
	defer pingTicker.Stop()
	s.pendingBatchTimer = time.NewTicker(time.Duration(s.config.BatchRetryIntervalSeconds) * time.Second)
	defer s.pendingBatchTimer.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return

		case batch, ok := <-batchQueue:
			if !ok {
				return
			}
			if err := s.ctx.Err(); err != nil {
				return
			}

			if batch == nil {
				continue
			}

			if err := s.sendBatch(batch); err != nil {
				if s.ctx.Err() == nil {
					log.Printf("发送 WebSocket 消息批次失败：connection=%s err=%v", s.ConnectionID(), err)
				}
				return
			}

		case <-s.pendingBatchTimer.C:
			if err := s.retryTimeoutBatches(time.Now()); err != nil {
				if s.ctx.Err() == nil {
					log.Printf("重发 WebSocket 未确认批次失败：connection=%s err=%v", s.ConnectionID(), err)
				}
				return
			}

		case <-pingTicker.C:
			if err := s.ctx.Err(); err != nil {
				return
			}
			if err := s.write(
				gorilla.PingMessage,
				nil,
			); err != nil {
				if s.ctx.Err() == nil {
					log.Printf("发送 WebSocket Ping 失败：connection=%s err=%v", s.ConnectionID(), err)
				}
				return
			}
		}
	}
}

func (s *Connection) write(messageType int, data []byte) error {
	startedAt := time.Now()
	_ = s.conn.SetWriteDeadline(time.Now().Add(time.Duration(s.config.WriteWaitSeconds) * time.Second))
	err := s.conn.WriteMessage(messageType, data)
	if messageType == gorilla.BinaryMessage {
		metrics.WSBinaryWriteDuration.Observe(time.Since(startedAt).Seconds())
		if err != nil {
			metrics.WSBinaryWriteErrors.Inc()
		} else {
			metrics.WSBinaryWrites.Inc()
			metrics.WSBinaryWritePayloadBytes.Add(float64(len(data)))
		}
	}
	return err
}

func (s *Connection) retryTimeoutBatches(now time.Time) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}

	var due []string
	s.pendingBatch.mu.Lock()
	for batchID, batch := range s.pendingBatch.items {
		if now.Before(batch.nextRetryAt) {
			continue
		}
		if batch.retries >= s.config.BatchMaxRetries {
			delete(s.pendingBatch.items, batchID)
			continue
		}

		batch.retries++
		batch.nextRetryAt = now.Add(time.Duration(s.config.BatchAckTimeoutSeconds) * time.Second)
		due = append(due, batchID)
	}
	s.pendingBatch.mu.Unlock()

	for _, id := range due {
		batch := s.retryBatch(id)
		if batch == nil {
			continue
		}
		payload, err := s.marshalBatch(batch)
		if err != nil {
			return err
		}
		if err := s.ctx.Err(); err != nil {
			return err
		}
		if err := s.write(gorilla.BinaryMessage, payload); err != nil {
			return err
		}
	}
	return nil
}

func (s *Connection) HasGroup(id string) bool { _, ok := s.groups.Load(id); return ok }

// CanDeliver 只读取本机连接状态，不解析正文，也不访问外部服务。
func (s *Connection) CanDeliver(event Message) bool {
	switch {
	case event.GroupID != "":
		if !s.HasGroup(event.GroupID) {
			return false
		}
		if event.membership == nil {
			return true
		}
		// 同一连接退出又重新入群后，不能重发上次入群期间的事件。
		token, ok := s.groups.Load(event.GroupID)
		return ok && token == event.membership
	case event.Op == eventport.TypeMessagePush:
		// 删除好友前已在途的私聊允许投递。后续可携带 SenderID，检查 !s.IsBlocked(event.SenderID)。
		return true
	default:
		// 系统通知及控制事件保持放行。
		return true
	}
}

func (s *Connection) filterEvents(events []Message) []Message {
	kept := events[:0]
	for _, event := range events {
		if s.CanDeliver(event) {
			kept = append(kept, event)
		}
	}
	clear(events[len(kept):])
	return kept
}

// 只有 sendLoop 修改切片。ACK 仅删除映射，序列化和网络写入不持锁。
func (s *Connection) retryBatch(id string) *MessageBatch {
	p := s.pendingBatch
	p.mu.Lock()
	defer p.mu.Unlock()
	item := p.items[id]
	if item == nil {
		return nil
	}
	item.messages = s.filterEvents(item.messages)
	if len(item.messages) == 0 {
		delete(p.items, id)
		return nil
	}
	return &MessageBatch{BatchID: id, Messages: item.messages}
}
