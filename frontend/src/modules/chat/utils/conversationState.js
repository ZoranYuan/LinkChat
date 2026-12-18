import { ConversationType } from "../../../constants/conversation.js";

// 登录和重连只从 HTTP 取对端水位。本地同步边界始终属于当前设备。
export function fromConversationSnapshot(remote, local, online = false) {
  const item = {
    ...remote,
    lastContinuousSeq: Number(local?.lastContinuousSeq) || 0,
  };
  if (Number(remote.convType) === ConversationType.PRIVATE_CHAT) {
    // 在线增量刷新列表时，保留 HTTP 请求期间已经收到的更新回执。
    item.readWatermark = Math.max(
      Number(remote.readWatermark) || 0,
      online ? Number(local?.readWatermark) || 0 : 0,
    );
  } else {
    item.readWatermark = 0;
  }
  return item;
}

export const findConversation = (conversations, conversationId) =>
  (conversations || []).find((item) => item.conversationId === conversationId) || null;

export const sortConversations = (conversations = []) =>
  [...conversations].sort((left, right) => {
    const rightTime = Number(right.lastMessage?.sendTime) || 0;
    const leftTime = Number(left.lastMessage?.sendTime) || 0;
    return rightTime - leftTime;
  });

/** 用已确认的新消息更新会话列表的内存预览和未读展示。 */
export const applyMessagesToConversation = (
  conversation,
  messages,
  currentUserId,
) => {
  const message = messages.at(-1);
  if (!message) return;

  // 选中会话时也可能处于后台，只有聊天窗口确认可读后才清零。
  conversation.unread =
    (Number(conversation.unread) || 0) +
    messages.filter(
      (item) =>
        Number(item.seq) > (Number(conversation.latestSeq) || 0) &&
        item.senderId !== currentUserId,
    ).length;
  conversation.latestSeq = Math.max(Number(conversation.latestSeq) || 0, Number(message.seq) || 0);

  // 初始消息可能早于已拉到的最新预览，不能让预览时间倒退。
  if (Number(message.seq) < conversation.latestSeq) return;
  conversation.lastMessage = {
    messageId: message.messageId,
    conversationId: message.conversationId,
    senderId: message.senderId,
    cType: message.cType,
    content: message.content,
    sendTime: message.sendTime,
    status: message.status,
  };
};
