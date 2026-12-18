import { decodeFrame, decodePayload, encodeFrame } from "./protocol.js";

// WS 帧 op 与后端 eventport.TypeXxx 一一对应，统一 ws: 前缀。
const payloadTypes = {
  "ws:message_push": "messagePush",
  "ws:message_send_ack": "messageSendAck",
  "ws:message_read_notice": "messageReadNotice",
  "ws:group_message_notice": "groupMessageNotice",
  "ws:conversation_created": "conversationCreated",
  "ws:friend_request_notice": "friendRequestNotice",
  "ws:error_notice": "errorNotice",
};

const DEVICE_ID_KEY = "im_device_id";

/** 获取或创建当前浏览器设备标识，用于 WebSocket 连接参数。 */
const getDeviceId = () => {
  try {
    const existing = window.localStorage.getItem(DEVICE_ID_KEY);
    if (existing) return existing;
    const generated =
      globalThis.crypto?.randomUUID?.() ||
      `web-${Date.now()}-${Math.random().toString(36).slice(2)}`;
    window.localStorage.setItem(DEVICE_ID_KEY, generated);
    return generated;
  } catch {
    return `web-${Date.now()}-${Math.random().toString(36).slice(2)}`;
  }
};

/** 创建并管理当前用户的 WebSocket 连接、重连和业务帧分发。 */
export function createWsClient(callbacks = {}) {
  let socket = null;
  let authenticated = false;
  let reconnectTimer = 0;
  let reconnectAttempts = 0;
  let manualClose = false;
  let reconnectPreparation = null;
  let visibilityListenerAttached = false;

  const isPageVisible = () =>
    typeof document === "undefined" || document.visibilityState === "visible";

  /** 向上层报告连接状态变化。 */
  const notifyState = (state) => callbacks.onStateChange?.(state);

  /** 重连前只运行一份离线补齐任务，失败时由重连调度再次尝试。 */
  const prepareReconnect = () => {
    if (!callbacks.onBeforeReconnect) return Promise.resolve();
    if (!reconnectPreparation) {
      reconnectPreparation = Promise.resolve()
        .then(() => callbacks.onBeforeReconnect())
        .finally(() => {
          reconnectPreparation = null;
        });
    }
    return reconnectPreparation;
  };

  /** 延迟重连；必须先完成服务端会话快照和离线消息补齐。 */
  const scheduleReconnect = () => {
    if (manualClose || !authenticated || !isPageVisible()) return;
    reconnectAttempts += 1;
    const delay = Math.min(reconnectAttempts * 1000, 5000);
    reconnectTimer = window.setTimeout(async () => {
      if (!isPageVisible()) return;
      try {
        await prepareReconnect();
        if (manualClose || !authenticated || !isPageVisible()) return;
        if (!socket || socket.readyState === WebSocket.CLOSED) open();
      } catch (error) {
        callbacks.onReconnectPreparationError?.(error);
        scheduleReconnect();
      }
    }, delay);
  };

  /** 根据当前页面协议和设备标识生成 WebSocket 地址。 */
  const buildUrl = () => {
    const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
    const params = new URLSearchParams({
      device_id: getDeviceId(),
      platform: "web",
    });
    return `${protocol}//${window.location.host}/api/v1/ws?${params.toString()}`;
  };

  /** 解码单个业务帧，并分发给消息推送、已读或大型群聊通知回调。 */
  const dispatchApplicationFrame = (frame) => {
    const payloadType = payloadTypes[frame.op];
    if (!payloadType) {
      throw new Error(`未知的 WebSocket 事件：${frame.op}`);
    }

    const payload = decodePayload(payloadType, frame.data);

    switch (frame.op) {
      case "ws:message_push":
        return callbacks.onMessagePush(payload);
      case "ws:message_send_ack":
        return callbacks.onMessageSendAck?.(payload);
      case "ws:message_read_notice":
        return callbacks.onMessageReadNotice(payload);
      case "ws:group_message_notice":
        return callbacks.onGroupMessageNotice(payload);
      case "ws:conversation_created":
        return callbacks.onConversationCreated(payload);
      case "ws:friend_request_notice":
        return callbacks.onFriendRequestNotice(payload);
      case "ws:error_notice":
        return callbacks.onErrorNotice(payload);
    }
  };

  /** 按帧顺序触发业务回调，整批处理成功后确认；处理中收到重推时复用同一份任务。 */
  const dispatchFrame = async (event, currentSocket, processingBatches) => {
    if (currentSocket !== socket) return;

    try {
      const frame = decodeFrame(event.data);
      if (frame.op !== "ws:event_batch") {
        throw new Error(`未知的 WebSocket 帧：${frame.op}`);
      }

      const batch = decodePayload("eventBatch", frame.data);
      if (!batch.batchId) {
        throw new Error("事件批次缺少 batchId");
      }

      let processing = processingBatches.get(batch.batchId);
      if (!processing) {
        processing = Promise.allSettled(
          batch.frames.map(async (item) => dispatchApplicationFrame(item)),
        );
        processingBatches.set(batch.batchId, processing);
      }

      try {
        const results = await processing;
        const failure = results.find((item) => item.status === "rejected");
        if (failure) throw failure.reason;

        if (
          currentSocket === socket &&
          currentSocket.readyState === WebSocket.OPEN
        ) {
          currentSocket.send(
            encodeFrame("ws:event_batch_ack", "eventBatchAck", {
              batchId: batch.batchId,
            }),
          );
        }
      } finally {
        if (processingBatches.get(batch.batchId) === processing) {
          processingBatches.delete(batch.batchId);
        }
      }
    } catch (error) {
      if (currentSocket !== socket) return;
      notifyState("error");
      callbacks.onProtocolError?.(error);
    }
  };

  /** 建立一条新的 WebSocket 连接，并注册连接生命周期回调。 */
  const open = () => {
    if (!authenticated || typeof window === "undefined") return;
    window.clearTimeout(reconnectTimer);
    if (socket) {
      socket.onclose = null;
      socket.close();
    }
    notifyState("connecting");
    socket = new WebSocket(buildUrl());
    socket.binaryType = "arraybuffer";
    socket.onopen = () => {
      const recovered = reconnectAttempts > 0;
      reconnectAttempts = 0;
      notifyState("connected");
      reportPageVisibility();
      callbacks.onOpen?.({ recovered });
    };
    const currentSocket = socket;
    const processingBatches = new Map();
    currentSocket.onmessage = (event) => {
      void dispatchFrame(event, currentSocket, processingBatches);
    };
    socket.onerror = (error) => {
      notifyState("error");
      callbacks.onError?.(error);
    };
    socket.onclose = () => {
      if (manualClose || !authenticated) return;
      notifyState("disconnected");
      if (isPageVisible()) scheduleReconnect();
    };
  };

  const reportPageVisibility = () =>
    send("ws:connection_visibility", "connectionVisibilityRequest", { hidden: !isPageVisible() });

  const handleVisibilityChange = () => {
    if (!isPageVisible()) {
      reportPageVisibility();
      return;
    }

    if (socket?.readyState === WebSocket.OPEN) {
      reportPageVisibility();
      return;
    }
    if (socket?.readyState === WebSocket.CONNECTING) return;
    void reconnect();
  };

  const attachVisibilityListener = () => {
    if (visibilityListenerAttached || typeof document === "undefined") return;
    document.addEventListener("visibilitychange", handleVisibilityChange);
    visibilityListenerAttached = true;
  };

  const detachVisibilityListener = () => {
    if (!visibilityListenerAttached || typeof document === "undefined") return;
    document.removeEventListener("visibilitychange", handleVisibilityChange);
    visibilityListenerAttached = false;
  };

  /** 在认证状态允许时启动连接；重复调用不会创建重复连接。 */
  const connect = (nextAuthenticated = true) => {
    const nextState = Boolean(nextAuthenticated);
    if (
      authenticated === nextState &&
      socket &&
      (socket.readyState === 0 || socket.readyState === 1)
    )
      return;

    authenticated = nextState;
    manualClose = false;
    if (authenticated) attachVisibilityListener();
    open();
  };

  /** 主动关闭连接并取消自动重连。 */
  const disconnect = () => {
    manualClose = true;
    authenticated = false;
    detachVisibilityListener();
    window.clearTimeout(reconnectTimer);
    if (socket) {
      socket.onclose = null;
      socket.close();
      socket = null;
    }
    notifyState("disconnected");
  };

  /** 手动重连沿用自动重连前的离线补齐流程。 */
  const reconnect = async () => {
    if (!authenticated || !isPageVisible()) return;
    if (
      socket &&
      (socket.readyState === WebSocket.CONNECTING || socket.readyState === WebSocket.OPEN)
    )
      return;
    manualClose = false;
    window.clearTimeout(reconnectTimer);
    try {
      await prepareReconnect();
      if (
        authenticated &&
        !manualClose &&
        isPageVisible() &&
        (!socket || socket.readyState === WebSocket.CLOSED)
      )
        open();
    } catch (error) {
      callbacks.onReconnectPreparationError?.(error);
      scheduleReconnect();
    }
  };

  /** 将业务请求编码后发送；连接未打开时返回 false。 */
  const send = (op, typeName, payload) => {
    if (!socket || socket.readyState !== WebSocket.OPEN) return false;
    socket.send(encodeFrame(op, typeName, payload));
    return true;
  };

  return {
    connect,
    disconnect,
    reconnect,
    isConnected: () => socket?.readyState === WebSocket.OPEN,
    isConnecting: () => socket?.readyState === WebSocket.CONNECTING,
    sendMessage: (payload) => send("ws:message_send", "messageSendRequest", payload),
    sendMessageRead: (payload) => send("ws:message_read", "messageReadRequest", payload),
    sendGroupEnter: (payload) => send("ws:group_enter", "groupEnterRequest", payload),
  };
}
