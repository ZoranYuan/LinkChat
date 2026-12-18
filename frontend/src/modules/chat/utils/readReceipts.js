// 只聚合通过阅读条件的水位。延迟发送时不能重新读取会话的最新同步位置。
export function createReadReporter(send) {
  const pendingReadSeq = new Map();
  const lastReportedSeq = new Map();
  const timers = new Map();

  function flush(id) {
    clearTimeout(timers.get(id));
    timers.delete(id);
    const seq = pendingReadSeq.get(id);
    if (!seq) return;
    if (send({ conversationId: id, lastReadSeq: seq })) {
      lastReportedSeq.set(id, seq);
      pendingReadSeq.delete(id);
    }
  }

  function queue(id, seq) {
    if (!id || !Number.isSafeInteger(seq) || seq <= (lastReportedSeq.get(id) || 0)) return;
    pendingReadSeq.set(id, Math.max(pendingReadSeq.get(id) || 0, seq));
    // 固定窗口，后续消息不重置计时器。
    if (!timers.has(id)) timers.set(id, setTimeout(() => flush(id), 300));
  }

  function reconnect(conversations) {
    // 发送成功不等于服务端提交成功。仅在快照仍有未读时重试此前已看过的水位。
    for (const conversation of conversations) {
      const id = conversation.conversationId;
      const sent = lastReportedSeq.get(id);
      if (sent && Number(conversation.unread) > 0 &&
          sent > Number(conversation.latestSeq) - Number(conversation.unread)) {
        lastReportedSeq.delete(id);
        queue(id, sent);
      }
      flush(id);
    }
  }

  function reset() {
    timers.forEach(clearTimeout);
    timers.clear();
    pendingReadSeq.clear();
    lastReportedSeq.clear();
  }

  return { queue, flush, reconnect, reset };
}
