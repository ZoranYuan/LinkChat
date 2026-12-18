package ws

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	gorilla "github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"IM_backend/configs"
	events "IM_backend/core/application/ports/events"
	wspb "IM_backend/core/interfaces/ws/pb"
)

func TestOnlineGroupDelivery(t *testing.T) {
	g := NewGateway(context.Background())
	defer g.cancelNetworkCtx()
	defer g.cancelBusinessCtx()
	register := func(user string) *Connection {
		c := NewConnection(g.networkCtx, nil, ConnectionIdentity{ConnectionID: user, UserID: user}, configs.WebSocketConfig{MaxMessageSendBufferSize: 8})
		g.registerLocked(c)
		t.Cleanup(func() { g.Unregister(c) })
		return c
	}
	a, b := register("1"), register("2")
	g.JoinOnlineGroup("7", "1")
	g.JoinOnlineGroup("7", "2")
	if err := g.DeliverMessageToOnlineGroupMembers("7", events.MessagePushEvent{}, "1"); err != nil {
		t.Fatal(err)
	}
	if len(a.outbound) != 0 || len(b.outbound) != 1 {
		t.Fatal("sender exclusion")
	}
	g.RemoveOnlineMember("7", "2")
	notify := func() {
		if err := g.DeliverGroupMessageNotice("7", events.GroupMessageNoticeEvent{}); err != nil {
			t.Fatal(err)
		}
	}
	notify()
	if len(a.outbound) != 1 || len(b.outbound) != 1 {
		t.Fatal("notice to removed member")
	}
	g.RemoveOnlineGroup("7")
	notify()
	if g.OnlineGroupConnectionCount("7") != 0 {
		t.Fatal("empty group should skip lookup")
	}
}

func TestGroupRemovalDuringHandshake(t *testing.T) {
	g := NewGateway(context.Background())
	defer g.cancelNetworkCtx()
	defer g.cancelBusinessCtx()
	c := NewConnection(g.networkCtx, nil, ConnectionIdentity{ConnectionID: "c", UserID: "2"}, configs.WebSocketConfig{})
	g.beginGroupLoad(c)
	g.RemoveOnlineMember("7", "2")
	g.RemoveOnlineGroup("8")
	g.JoinOnlineGroup("9", "2")
	g.registerLocked(c)
	defer g.Unregister(c)
	g.bindLoadedGroupsLocked(c, []string{"7", "8", "10"})
	if g.OnlineGroupConnectionCount("7") != 0 || g.OnlineGroupConnectionCount("8") != 0 || g.OnlineGroupConnectionCount("9") != 1 || g.OnlineGroupConnectionCount("10") != 1 || len(g.pendingGroups) != 0 {
		t.Fatal("stale handshake snapshot")
	}
}

func TestPendingRevocation(t *testing.T) {
	for _, mode := range []string{"kick", "dissolve"} {
		t.Run(mode, func(t *testing.T) {
			g := NewGateway(context.Background())
			defer g.cancelNetworkCtx()
			defer g.cancelBusinessCtx()
			c := NewConnection(g.networkCtx, nil, ConnectionIdentity{ConnectionID: "c", UserID: "u"}, configs.WebSocketConfig{MaxMessageSendBufferSize: 4})
			g.registerLocked(c)
			defer g.Unregister(c)
			g.BindOnlineGroups(c, []string{"7", "8"})
			for _, id := range []string{"7", "8"} {
				if err := g.DeliverGroupMessageNotice(id, events.GroupMessageNoticeEvent{}); err != nil {
					t.Fatal(err)
				}
			}
			old, keep := <-c.outbound, <-c.outbound
			c.pendingBatch.addPending("mixed", []Message{old, {Op: events.TypeMessagePush}, keep}, 3)
			c.pendingBatch.addPending("empty", []Message{old}, 3)
			if mode == "kick" {
				g.RemoveOnlineMember("7", "u")
			} else {
				g.RemoveOnlineGroup("7")
			}
			if c.HasGroup("7") || c.CanDeliver(old) || !c.HasGroup("8") {
				t.Fatal("membership")
			}
			if mode == "kick" {
				g.JoinOnlineGroup("7", "u")
			}
			batch := c.retryBatch("mixed")
			if batch == nil || batch.BatchID != "mixed" || len(batch.Messages) != 2 || batch.Messages[0].Op != events.TypeMessagePush || batch.Messages[1].GroupID != "8" {
				t.Fatalf("batch=%+v", batch)
			}
			if c.retryBatch("empty") != nil || len(c.pendingBatch.items) != 1 {
				t.Fatal("empty retry retained")
			}
		})
	}
}

func TestRetryWireBatch(t *testing.T) {
	received := make(chan *gorilla.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := gorilla.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		received <- conn
	}))
	defer server.Close()
	peer, _, err := gorilla.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	socket := <-received
	defer socket.Close()
	c := NewConnection(context.Background(), socket, ConnectionIdentity{UserID: "u", ConnectionID: "c"}, configs.WebSocketConfig{WriteWaitSeconds: 2, BatchAckTimeoutSeconds: 3, BatchMaxRetries: 2})
	g := NewGateway(context.Background())
	defer g.cancelNetworkCtx()
	defer g.cancelBusinessCtx()
	g.registerLocked(c)
	defer g.Unregister(c)
	g.BindOnlineGroups(c, []string{"7", "8"})
	read := func() *wspb.EventBatch {
		peer.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, data, err := peer.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		var frame wspb.WsFrame
		if err = proto.Unmarshal(data, &frame); err != nil {
			t.Fatal(err)
		}
		var events wspb.EventBatch
		if err = proto.Unmarshal(frame.Data, &events); err != nil {
			t.Fatal(err)
		}
		return &events
	}
	initial := &MessageBatch{BatchID: "id", Messages: []Message{{GroupID: "7", Op: "removed"}, {Op: events.TypeMessagePush}, {GroupID: "8", Op: "keep"}, {GroupID: "9", Op: "not-member"}}}
	if err := c.sendBatch(initial); err != nil {
		t.Fatal(err)
	}
	if len(read().Frames) != 3 {
		t.Fatal("initial filter")
	}
	g.RemoveOnlineMember("7", "u")
	c.pendingBatch.addPending("empty", []Message{{GroupID: "7", Op: "removed"}}, 3)
	if err := c.retryTimeoutBatches(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	retry := read()
	if retry.BatchId != "id" || len(retry.Frames) != 2 || retry.Frames[0].Op != events.TypeMessagePush || retry.Frames[1].Op != "keep" {
		t.Fatal(retry)
	}
	c.pendingBatch.handleAck("id")
	if len(c.pendingBatch.items) != 0 {
		t.Fatal("retry state leaked")
	}
}

func TestCanDeliverOutboundMixedBatch(t *testing.T) {
	g := NewGateway(context.Background())
	defer g.cancelNetworkCtx()
	defer g.cancelBusinessCtx()
	cfg := configs.WebSocketConfig{MaxMessageSendBufferSize: 4, BatchMaxMessages: 4, BatchMaxBytes: 4096, BatchLingerMilliseconds: 10000}
	c := NewConnection(g.networkCtx, nil, ConnectionIdentity{ConnectionID: "c", UserID: "u"}, cfg)
	g.registerLocked(c)
	defer g.Unregister(c)
	g.BindOnlineGroups(c, []string{"7", "8"})
	for _, group := range []string{"7", "8"} {
		if err := g.DeliverMessageToOnlineGroupMembers(group, events.MessagePushEvent{}, ""); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.DeliverMessageToUser("u", events.MessagePushEvent{}); err != nil {
		t.Fatal(err)
	}
	// ACK 触发立即封包，也验证控制事件不会被误删。
	if err := c.Enqueue(Message{Op: events.TypeMessageSendAck}); err != nil {
		t.Fatal(err)
	}
	g.RemoveOnlineMember("7", "u")
	ready := make(chan *MessageBatch, 1)
	go c.accumulateLoop(NewBatchMessageAccumulator(cfg), ready)
	defer func() {
		c.Close()
		for range ready {
		}
	}()
	select {
	case batch := <-ready:
		if batch == nil || len(batch.Messages) != 3 {
			t.Fatalf("unexpected batch: %+v", batch)
		}
		msgs := batch.Messages
		if msgs[0].GroupID != "8" || msgs[0].Op != events.TypeMessagePush || msgs[1].GroupID != "" || msgs[1].Op != events.TypeMessagePush || msgs[2].Op != events.TypeMessageSendAck {
			t.Fatalf("unexpected delivery order: %+v", msgs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("outbound batch timeout")
	}
}

func TestConversationCreatedDelivery(t *testing.T) {
	g := NewGateway(context.Background())
	defer g.cancelNetworkCtx()
	defer g.cancelBusinessCtx()
	var devices []*Connection
	for _, id := range []string{"a", "a", "b", "other"} {
		c := NewConnection(g.networkCtx, nil, ConnectionIdentity{ConnectionID: id + string(rune('0'+len(devices))), UserID: id}, configs.WebSocketConfig{MaxMessageSendBufferSize: 3})
		g.registerLocked(c)
		defer g.Unregister(c)
		devices = append(devices, c)
	}
	if err := g.DeliverConversationCreated("a", events.ConversationCreatedEvent{ConversationID: "42"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b"} {
		if err := g.DeliverMessageToUser(id, events.MessagePushEvent{ConversationID: "42"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, device := range devices[:2] {
		if len(device.outbound) != 2 {
			t.Fatal("missing creation notice or initial push")
		}
		notice := <-device.outbound
		var body wspb.ConversationCreated
		if notice.Op != "ws:conversation_created" || !device.CanDeliver(notice) || proto.Unmarshal(notice.Data, &body) != nil || body.ConversationId != "42" {
			t.Fatal("invalid conversation notice")
		}
		if (<-device.outbound).Op != events.TypeMessagePush {
			t.Fatal("initial push out of order")
		}
	}
	if len(devices[2].outbound) != 1 || (<-devices[2].outbound).Op != events.TypeMessagePush {
		t.Fatal("acceptor should only receive initial message")
	}
	if len(devices[3].outbound) != 0 {
		t.Fatal("unrelated user notified")
	}
}
