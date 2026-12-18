<script setup>
import {
  ArrowLeft,
  Download,
  FileText,
  Image as ImageIcon,
  Info,
  LoaderCircle,
  Paperclip,
  Pause,
  Play,
  Send,
  Share2,
  Sparkles,
  Users,
  Video,
  X,
} from "@lucide/vue";
import { ElImage } from "element-plus";
import "element-plus/es/components/image/style/css";
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { ConversationType } from "../../constants/conversation.js";
import { MessageType, messageViewType } from "../../constants/message.js";
import AppAvatar from "./AppAvatar.vue";

const props = defineProps({
  conversation: { type: Object, default: null },
  messages: { type: Array, default: () => [] },
  currentUser: { type: Object, required: true },
  connection: { type: String, default: "disconnected" },
  loading: { type: Boolean, default: false },
  hasMore: { type: Boolean, default: false },
  mobile: { type: Boolean, default: false },
  visible: { type: Boolean, default: true },
  shareLoading: { type: Boolean, default: false },
});

const emit = defineEmits([
  "check-read",
  "back",
  "details",
  "assistant",
  "share-group",
  "send",
  "attachment",
  "load-older",
  "retry-message",
  "pause-upload",
  "resume-upload",
  "cancel-upload",
]);

const draft = ref("");
const messageList = ref(null);
const messageContent = ref(null);
const shouldStickToBottom = ref(true);
const fileInput = ref(null);
const imageInput = ref(null);
const BOTTOM_THRESHOLD = 24;
let messageResizeObserver = null;

function atBottom(id) {
  const el = messageList.value;
  return props.visible && props.conversation?.conversationId === id &&
    !!el?.clientHeight && el.scrollHeight - el.scrollTop - el.clientHeight <= BOTTOM_THRESHOLD;
}
defineExpose({ atBottom });

const scrollToBottom = () => {
  if (!messageList.value) return;
  messageList.value.scrollTo({
    top: messageList.value.scrollHeight,
    behavior: "auto",
  });
  emit("check-read");
};

const scheduleScrollToBottom = (force = false) => {
  if (!force && !shouldStickToBottom.value) return;
  nextTick(() => {
    if (!force && !shouldStickToBottom.value) return;
    if (typeof requestAnimationFrame === "function") {
      requestAnimationFrame(scrollToBottom);
    } else {
      scrollToBottom();
    }
  });
};

const handleMessageScroll = () => {
  const element = messageList.value;
  if (!element) return;
  const distance = element.scrollHeight - element.scrollTop - element.clientHeight;
  shouldStickToBottom.value = distance <= BOTTOM_THRESHOLD;
  if (shouldStickToBottom.value) emit("check-read");
};

const observeMessageContent = () => {
  if (messageResizeObserver && messageContent.value) {
    messageResizeObserver.disconnect();
    messageResizeObserver.observe(messageContent.value);
  }
};

const submit = () => {
  const text = draft.value.trim();
  if (!text || props.connection !== "connected") return;
  emit("send", text);
  draft.value = "";
};

const handleEnter = (event) => {
  if (event.isComposing || event.shiftKey) return;
  event.preventDefault();
  submit();
};

const isMine = (message) => message.senderId === props.currentUser.userId;
const isGroup = (conversation) => Number(conversation?.convType) === ConversationType.GROUP;
const conversationDisplayName = (conversation) => conversation?.displayName || "未命名会话";
const memberCount = (conversation) => conversation?.group?.memberCount || 0;
const displayType = (message) => messageViewType(message.cType);

const isMessageRead = (message) => {
  if (!isMine(message)) return false;
  const seq = Number(message.seq) || 0;
  const readWatermark = Number(props.conversation?.readWatermark) || 0;
  return seq > 0 && readWatermark > 0 && seq <= readWatermark;
};

const senderColor = (senderId) => {
  let hash = 0;
  for (const ch of String(senderId || "")) hash = (31 * hash + ch.codePointAt(0)) >>> 0;
  return `var(--tg-avatar-${hash % 6})`;
};

const senderNames = (message) => {
  const peer = props.conversation?.peerUser;
  const isPeer = !!peer && String(peer.userId) === String(message.senderId);
  return {
    username: message.senderUsername || (isPeer ? peer.userName || "" : ""),
    nickname:
      message.senderNickname || (isPeer ? peer.nickName || "" : "") || message.senderUsername || "",
  };
};
const senderName = (message) => {
  const { username, nickname } = senderNames(message);
  return nickname || username || String(message.senderId || "成员").slice(0, 8);
};

const messageKey = (message) =>
  message.clientMsgId || message.messageId || `${message.conversationId}:${message.seq}`;

const lastMineMessageKey = computed(() => {
  for (let i = props.messages.length - 1; i >= 0; i--) {
    const m = props.messages[i];
    if (isMine(m) && displayType(m) !== "system") {
      return messageKey(m);
    }
  }
  return "";
});

const uploadStageText = (message) => {
  switch (message.uploadStage) {
    case "hashing":
      return "计算指纹";
    case "initializing":
      return "初始化";
    case "uploading":
      return "上传中";
    case "completing":
      return "合并中";
    case "paused":
      return "已暂停";
    case "queued":
      return "等待中";
    default:
      return "上传中";
  }
};

const isUploadPending = (message) =>
  !message.error &&
  ["queued", "hashing", "initializing", "uploading", "completing", "paused"].includes(
    message.uploadStage,
  );

const shortFileName = (name) => {
  const value = String(name || "");
  const chars = Array.from(value);
  return chars.length > 18 ? `${chars.slice(0, 18).join("")}...` : value;
};

const fileTypeText = (message) => {
  const contentType = String(message.mimeType || "").toLowerCase();
  if (contentType === "application/pdf") return "PDF";
  if (contentType.includes("word") || contentType.includes("document")) return "Word";
  if (contentType.includes("excel") || contentType.includes("spreadsheet")) return "Excel";
  const fileName = String(message.fileName || "");
  const extension = fileName.includes(".") ? fileName.split(".").pop() : "";
  return extension ? extension.toUpperCase() : "文件";
};

const fileSizeText = (size) => {
  const bytes = Number(size) || 0;
  if (!bytes) return "";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
};

const resolveAttachmentType = (file) => {
  const contentType = String(file?.type || "").toLowerCase();
  if (contentType.startsWith("image/")) return MessageType.IMAGE;
  if (contentType.startsWith("video/")) return MessageType.VIDEO;
  return MessageType.FILE;
};

const selectAttachment = (event) => {
  const file = event.target.files?.[0];
  if (file) emit("attachment", file, resolveAttachmentType(file));
  event.target.value = "";
};

const GROUP_WINDOW_MS = 5 * 60 * 1000;
const gap = (i) => Number(props.messages[i]?.sendTime) - Number(props.messages[i - 1]?.sendTime);
const separate = (i) => i > 0 && gap(i) > GROUP_WINDOW_MS;
const continues = (i) => {
  const prev = props.messages[i - 1];
  const current = props.messages[i];
  return (
    !!prev &&
    displayType(prev) !== "system" &&
    prev.senderId === current.senderId &&
    gap(i) >= 0 &&
    gap(i) <= GROUP_WINDOW_MS
  );
};

const divider = (m) => {
  const date = new Date(Number(m.sendTime));
  const now = new Date();
  const isToday =
    date.getFullYear() === now.getFullYear() &&
    date.getMonth() === now.getMonth() &&
    date.getDate() === now.getDate();
  const hm = date.toLocaleTimeString("zh-CN", {
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  });
  return isToday ? `今天 ${hm}` : `${date.getMonth() + 1}月${date.getDate()}日 ${hm}`;
};

onMounted(() => {
  if (typeof ResizeObserver === "undefined") return;
  messageResizeObserver = new ResizeObserver(() => {
    if (!shouldStickToBottom.value) return;
    if (typeof requestAnimationFrame === "function") {
      requestAnimationFrame(scrollToBottom);
    } else {
      scrollToBottom();
    }
  });
  observeMessageContent();
});

onBeforeUnmount(() => {
  messageResizeObserver?.disconnect();
  messageResizeObserver = null;
});

watch(
  () => props.conversation?.conversationId,
  async () => {
    shouldStickToBottom.value = true;
    await nextTick();
    observeMessageContent();
    scheduleScrollToBottom(true);
  },
);

// 等 DOM 更新并滚到底部再检查，短列表没有 scroll 事件也能上报。
watch(
  [() => props.messages, () => props.messages.length, () => props.loading,
    () => props.connection, () => props.conversation?.lastContinuousSeq],
  () => {
    if (!props.visible || props.loading) return;
    if (shouldStickToBottom.value) scheduleScrollToBottom();
    else emit("check-read");
  },
  { flush: "post" },
);

watch(
  () => props.visible,
  (visible) => {
    if (visible) scheduleScrollToBottom();
  },
);
</script>

<template>
  <section class="tg-chat">
    <template v-if="conversation">
      <header class="tg-chat-head">
        <button v-if="mobile" type="button" class="tg-head-btn" title="返回" @click="emit('back')">
          <ArrowLeft :size="20" />
        </button>
        <div class="tg-head-title" @click="emit('details')">
          <strong class="truncate">{{ conversationDisplayName(conversation) }}</strong>
          <small>
            {{ isGroup(conversation) ? `${memberCount(conversation)} 位成员` : "私聊" }}
          </small>
        </div>

        <div class="tg-head-actions">
          <button
            v-if="isGroup(conversation)"
            type="button"
            class="tg-head-btn"
            title="群聊助手"
            aria-label="群聊助手"
            @click="emit('assistant')"
          >
            <Sparkles :size="19" :stroke-width="1.75" />
          </button>
          <button
            v-if="isGroup(conversation)"
            type="button"
            class="tg-head-btn"
            title="分享群聊"
            aria-label="分享群聊"
            :disabled="shareLoading"
            @click="emit('share-group')"
          >
            <Share2 :size="19" :stroke-width="1.75" />
          </button>
          <button
            type="button"
            class="tg-head-btn"
            title="会话信息"
            aria-label="会话信息"
            @click="emit('details')"
          >
            <Users v-if="isGroup(conversation)" :size="19" :stroke-width="1.75" />
            <Info v-else :size="19" :stroke-width="1.75" />
          </button>
        </div>
      </header>

      <div ref="messageList" class="tg-stream" @scroll="handleMessageScroll">
        <div ref="messageContent" class="tg-stream-inner">
          <button
            v-if="hasMore"
            type="button"
            class="tg-older"
            :disabled="loading"
            @click="emit('load-older')"
          >
            {{ loading ? "加载中…" : "加载更早消息" }}
          </button>

          <p v-if="!messages.length" class="tg-empty-pill">
            {{ loading ? "正在加载消息…" : "暂无消息" }}
          </p>

          <template v-for="(message, index) in messages" :key="messageKey(message)">
            <div v-if="separate(index)" class="tg-date-row">
              <time class="tg-date-pill">{{ divider(message) }}</time>
            </div>

            <div v-if="displayType(message) === 'system'" class="tg-date-row">
              <span class="tg-date-pill">{{ message.content }}</span>
            </div>

            <article
              v-else
              class="tg-msg"
              :class="{
                out: isMine(message),
                in: !isMine(message),
                continued: continues(index),
              }"
            >
              <AppAvatar
                v-if="!isMine(message) && isGroup(conversation) && !continues(index)"
                class="tg-msg-avatar"
                :size="34"
                :uid="message.senderId"
                :src="message.senderAvatar"
                :name="senderName(message)"
              />
              <span
                v-else-if="!isMine(message) && isGroup(conversation)"
                class="tg-avatar-spacer"
              ></span>

              <div class="tg-msg-col">
                <div class="tg-bubble-row">
                  <button
                    v-if="isMine(message) && (message.sendStatus === 'failed' || message.error)"
                    type="button"
                    class="tg-fail-btn"
                    title="发送失败，点击重试"
                    aria-label="重试发送"
                    @click="emit('retry-message', message)"
                  >
                    !
                  </button>
                  <span
                    v-else-if="
                      isMine(message) &&
                      Number(conversation.convType) === ConversationType.PRIVATE_CHAT &&
                      conversation.readWatermark != null &&
                      message.sendStatus === 'completed' && Number(message.seq) > 0 &&
                      !isUploadPending(message) &&
                      messageKey(message) === lastMineMessageKey
                    "
                    class="tg-read-dot"
                    :class="isMessageRead(message) ? 'read' : 'unread'"
                    :title="isMessageRead(message) ? '已读' : '未读'"
                    :aria-label="isMessageRead(message) ? '已读' : '未读'"
                  ></span>

                  <div class="tg-bubble" :class="{ media: displayType(message) !== 'text' }">
                    <div
                      v-if="!isMine(message) && isGroup(conversation) && !continues(index)"
                      class="tg-sender"
                      :style="{ color: senderColor(message.senderId) }"
                    >
                      {{ senderName(message) }}
                    </div>

                    <component
                      :is="message.mediaUrl ? 'a' : 'div'"
                      v-if="displayType(message) === 'file'"
                      class="tg-file"
                      :href="message.mediaUrl || undefined"
                      :target="message.mediaUrl ? '_blank' : undefined"
                      :rel="message.mediaUrl ? 'noreferrer' : undefined"
                    >
                      <span class="tg-file-ico"><FileText :size="20" /></span>
                      <span class="tg-file-meta">
                        <strong class="truncate">{{
                          shortFileName(message.fileName || message.content)
                        }}</strong>
                        <small class="truncate">
                          {{ fileSizeText(message.fileSize) || "文件" }} ·
                          {{ fileTypeText(message) }}
                        </small>
                      </span>
                      <Download v-if="message.mediaUrl" class="tg-file-dl" :size="16" />
                    </component>

                    <div
                      v-else-if="
                        displayType(message) === 'image' || displayType(message) === 'sticker'
                      "
                      class="tg-media"
                    >
                      <ElImage
                        v-if="message.mediaUrl"
                        class="tg-img"
                        :src="message.thumbUrl || message.mediaUrl"
                        :preview-src-list="[message.mediaUrl]"
                        :alt="
                          message.fileName ||
                          (displayType(message) === 'sticker' ? '表情包' : '图片')
                        "
                        fit="contain"
                        preview-teleported
                      />
                      <div v-else class="tg-media-placeholder">
                        <ImageIcon :size="26" />
                      </div>
                      <div v-if="isUploadPending(message)" class="tg-upload-mask">
                        <span>
                          <LoaderCircle class="animate-spin" :size="13" />
                          {{ Number(message.uploadProgress) || 0 }}%
                        </span>
                      </div>
                    </div>

                    <div v-else-if="displayType(message) === 'video'" class="tg-media">
                      <video
                        v-if="message.mediaUrl"
                        class="tg-video"
                        :src="message.mediaUrl"
                        controls
                        preload="metadata"
                      ></video>
                      <div v-else class="tg-media-placeholder">
                        <Video :size="26" />
                      </div>
                      <div v-if="isUploadPending(message)" class="tg-upload-mask">
                        <span>
                          <LoaderCircle class="animate-spin" :size="13" />
                          {{ Number(message.uploadProgress) || 0 }}%
                        </span>
                      </div>
                    </div>

                    <span v-else class="tg-text">{{ message.content }}</span>
                  </div>
                </div>

                <div v-if="isMine(message) && isUploadPending(message)" class="tg-upload-bar">
                  <span>{{ uploadStageText(message) }} {{ Number(message.uploadProgress) || 0 }}%</span>
                  <button
                    v-if="message.uploadStage === 'uploading'"
                    type="button"
                    title="暂停"
                    @click="$emit('pause-upload', message.clientMsgId)"
                  >
                    <Pause :size="12" />
                  </button>
                  <button
                    v-if="message.uploadStage === 'paused'"
                    type="button"
                    title="继续"
                    @click="$emit('resume-upload', message.clientMsgId)"
                  >
                    <Play :size="12" />
                  </button>
                  <button
                    type="button"
                    class="cancel"
                    title="取消"
                    @click="$emit('cancel-upload', message.clientMsgId)"
                  >
                    <X :size="12" />
                  </button>
                </div>
              </div>
            </article>
          </template>
        </div>
      </div>

      <footer class="tg-composer">
        <button
          type="button"
          class="tg-comp-btn"
          title="发送文件"
          aria-label="发送文件"
          @click="fileInput?.click()"
        >
          <Paperclip :size="20" :stroke-width="1.75" />
        </button>
        <button
          type="button"
          class="tg-comp-btn"
          title="发送图片"
          aria-label="发送图片"
          @click="imageInput?.click()"
        >
          <ImageIcon :size="20" :stroke-width="1.75" />
        </button>
        <textarea
          v-model="draft"
          rows="1"
          placeholder="写点什么..."
          aria-label="消息内容"
          @keydown.enter="handleEnter"
        ></textarea>
        <button
          type="button"
          class="tg-send-btn"
          title="发送 (Enter)"
          aria-label="发送"
          :disabled="!draft.trim() || connection !== 'connected'"
          @click="submit"
        >
          <Send :size="19" :stroke-width="1.8" />
        </button>
        <input ref="fileInput" type="file" hidden @change="selectAttachment" />
        <input
          ref="imageInput"
          type="file"
          accept="image/*"
          hidden
          @change="selectAttachment"
        />
      </footer>
    </template>

    <div v-else class="tg-placeholder">
      <span class="tg-date-pill">选择一个聊天开始对话</span>
    </div>
  </section>
</template>

<style scoped>
.tg-chat {
  flex: 1;
  min-width: 0;
  height: 100%;
  display: flex;
  flex-direction: column;
  overflow: hidden;
  background-color: var(--tg-canvas);
  background-image: radial-gradient(rgba(112, 117, 121, 0.08) 1px, transparent 0);
  background-size: 20px 20px;
}

.tg-chat-head {
  flex: none;
  height: var(--tg-header-h);
  padding: 0 12px 0 18px;
  display: flex;
  align-items: center;
  gap: 10px;
  background: var(--tg-surface);
  border-bottom: 1px solid var(--tg-border);
}

.tg-head-title {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
  cursor: pointer;
}

.tg-head-title strong {
  font-size: var(--im-fs-15);
  font-weight: 600;
  line-height: 1.25;
  color: var(--tg-text);
}

.tg-head-title small {
  font-size: var(--im-fs-12);
  color: var(--tg-text-secondary);
  line-height: 1.25;
}

.tg-head-actions {
  display: flex;
  align-items: center;
  gap: 2px;
}

.tg-head-btn {
  width: 36px;
  height: 36px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  color: var(--tg-text-secondary);
}

.tg-head-btn:hover {
  background: var(--tg-surface-hover);
  color: var(--tg-text);
}

.tg-stream {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  overflow-x: hidden;
  padding: 12px 18px;
}

.tg-stream-inner {
  max-width: 820px;
  margin: 0 auto;
  display: flex;
  flex-direction: column;
}

.tg-older {
  align-self: center;
  margin-bottom: 10px;
  padding: 4px 12px;
  border-radius: 999px;
  background: var(--tg-date-pill-bg);
  color: #ffffff;
  font-size: var(--im-fs-12);
}

.tg-empty-pill {
  align-self: center;
  margin: 40px 0;
  padding: 4px 14px;
  border-radius: 999px;
  background: var(--tg-date-pill-bg);
  color: #ffffff;
  font-size: var(--im-fs-13);
}

.tg-date-row {
  display: flex;
  justify-content: center;
  margin: 10px 0;
}

.tg-date-pill {
  padding: 2px 10px;
  border-radius: 999px;
  background: var(--tg-date-pill-bg);
  color: #ffffff;
  font-size: var(--im-fs-12);
  font-weight: 500;
}

.tg-msg {
  display: flex;
  align-items: flex-end;
  gap: 8px;
}

.tg-msg + .tg-msg {
  margin-top: 8px;
}

.tg-msg.continued {
  margin-top: 2px;
}

.tg-msg.out {
  justify-content: flex-end;
}

.tg-avatar-spacer {
  flex: none;
  width: 34px;
}

.tg-msg-col {
  max-width: 72%;
  min-width: 0;
  display: flex;
  flex-direction: column;
}

.tg-msg.out .tg-msg-col {
  align-items: flex-end;
}

.tg-bubble-row {
  display: flex;
  align-items: flex-end;
  gap: 6px;
  max-width: 100%;
}

.tg-fail-btn {
  flex: none;
  width: 18px;
  height: 18px;
  border-radius: 50%;
  background: var(--tg-danger);
  color: #ffffff;
  font-size: 11px;
  font-weight: 700;
  line-height: 18px;
}

.tg-read-dot {
  flex: none;
  width: 8px;
  height: 8px;
  margin-bottom: 4px;
  border-radius: 50%;
}

.tg-read-dot.read {
  background: var(--tg-blue);
}

.tg-read-dot.unread {
  background: var(--tg-surface);
  border: 1.5px solid var(--tg-blue);
}

.tg-bubble {
  position: relative;
  max-width: 100%;
  padding: 8px 12px;
  border-radius: 12px 12px 12px 4px;
  background: var(--tg-bubble-in);
  box-shadow: var(--tg-bubble-shadow);
  color: var(--tg-text);
  overflow-wrap: anywhere;
}

.tg-msg.out .tg-bubble {
  border-radius: 12px 12px 4px 12px;
  background: var(--tg-bubble-out);
}

.tg-bubble.media {
  padding: 4px;
}

.tg-sender {
  font-size: var(--im-fs-13);
  font-weight: 500;
  margin-bottom: 2px;
}

.tg-text {
  white-space: pre-wrap;
  font-size: var(--im-fs-14);
  line-height: 1.45;
}

.tg-file {
  display: flex;
  align-items: center;
  gap: 10px;
  min-width: 210px;
  padding: 4px 6px;
  text-decoration: none;
  color: inherit;
}

.tg-file-ico {
  flex: none;
  width: 40px;
  height: 40px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  background: var(--tg-blue);
  color: #ffffff;
}

.tg-file-meta {
  flex: 1;
  min-width: 0;
  display: grid;
}

.tg-file-meta strong {
  font-size: var(--im-fs-13);
  font-weight: 500;
}

.tg-file-meta small {
  font-size: 11.5px;
  color: var(--tg-text-secondary);
}

.tg-file-dl {
  flex: none;
  color: var(--tg-blue);
}

.tg-media {
  position: relative;
  overflow: hidden;
  border-radius: 8px;
}

.tg-img,
.tg-video {
  display: block;
  max-height: 280px;
  max-width: min(300px, 100%);
  border-radius: 8px;
}

.tg-media-placeholder {
  width: 140px;
  height: 110px;
  display: grid;
  place-items: center;
  background: var(--tg-surface-alt);
  color: var(--tg-text-secondary);
}

.tg-upload-mask {
  position: absolute;
  inset: 0;
  display: grid;
  place-items: center;
  background: rgba(0, 0, 0, 0.35);
}

.tg-upload-mask span {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 4px 10px;
  border-radius: 999px;
  background: rgba(0, 0, 0, 0.65);
  color: #ffffff;
  font-size: 12px;
}

.tg-upload-bar {
  margin-top: 3px;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 11.5px;
  color: var(--tg-text-secondary);
}

.tg-upload-bar button {
  color: var(--tg-blue);
}

.tg-upload-bar .cancel {
  color: var(--tg-danger);
}

.tg-composer {
  flex: none;
  min-height: 48px;
  padding: 6px 10px;
  display: flex;
  align-items: flex-end;
  gap: 4px;
  background: var(--tg-surface);
  border-top: 1px solid var(--tg-border);
}

.tg-comp-btn,
.tg-send-btn {
  flex: none;
  width: 36px;
  height: 36px;
  border-radius: 50%;
  display: grid;
  place-items: center;
}

.tg-comp-btn {
  color: var(--tg-text-secondary);
}

.tg-comp-btn:hover {
  background: var(--tg-surface-hover);
  color: var(--tg-text);
}

.tg-composer textarea {
  flex: 1;
  min-width: 0;
  max-height: 130px;
  padding: 8px 6px;
  border: 0;
  outline: 0;
  resize: none;
  background: transparent;
  color: var(--tg-text);
  font-size: var(--im-fs-14);
  line-height: 1.4;
}

.tg-composer textarea::placeholder {
  color: var(--tg-text-muted);
}

.tg-send-btn {
  color: var(--tg-blue);
}

.tg-send-btn:hover:enabled {
  background: var(--tg-blue-soft);
}

.tg-placeholder {
  margin: auto;
}

@media (max-width: 767px) {
  .tg-chat {
    position: fixed;
    inset: 0;
    z-index: 40;
  }
  .tg-chat-head {
    padding: 0 8px;
  }
  .tg-stream {
    padding: 10px 10px;
  }
}
</style>
