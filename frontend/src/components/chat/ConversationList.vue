<script setup>
import { LoaderCircle, Plus, Search } from "@lucide/vue";
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import { ConversationType } from "../../constants/conversation.js";
import { messageTypeLabel } from "../../constants/message.js";
import AppAvatar from "./AppAvatar.vue";

const props = defineProps({
  conversations: { type: Array, default: () => [] },
  activeId: { type: String, default: "" },
  loading: { type: Boolean, default: false },
  connection: { type: String, default: "disconnected" },
});

defineEmits(["select", "create-group", "retry"]);

const query = ref("");
const filterTab = ref("all");
const searchField = ref(null);

const filterTabs = [
  ["all", "全部"],
  ["unread", "未读"],
  ["group", "群聊"],
];

const handleShortcut = (event) => {
  if (
    (event.metaKey || event.ctrlKey) &&
    event.key.toLowerCase() === "k" &&
    searchField.value?.offsetWidth
  ) {
    event.preventDefault();
    searchField.value.focus();
  }
};

onMounted(() => window.addEventListener("keydown", handleShortcut));
onBeforeUnmount(() => window.removeEventListener("keydown", handleShortcut));

const conversationDisplayName = (conversation) => conversation.displayName || "未命名会话";
const conversationPreview = (conversation) => {
  const lastMessage = conversation.lastMessage;
  if (!lastMessage) return "暂无消息";
  return messageTypeLabel(lastMessage.cType) || lastMessage.content || "暂无消息";
};
const conversationTime = (conversation) => {
  if (!conversation.lastMessage?.sendTime) return "";
  return new Date(Number(conversation.lastMessage.sendTime)).toLocaleTimeString("zh-CN", {
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  });
};

const filtered = computed(() => {
  const keyword = query.value.trim().toLowerCase();
  return props.conversations.filter((item) => {
    if (filterTab.value === "unread" && !(Number(item.unread) > 0)) return false;
    if (filterTab.value === "group" && Number(item.convType) !== ConversationType.GROUP) {
      return false;
    }
    if (!keyword) return true;
    return (
      conversationDisplayName(item).toLowerCase().includes(keyword) ||
      conversationPreview(item).toLowerCase().includes(keyword)
    );
  });
});
</script>

<template>
  <section class="tg-list">
    <div class="tg-search-bar">
      <label class="tg-search-input">
        <Search :size="15" :stroke-width="1.8" />
        <input
          ref="searchField"
          v-model="query"
          type="search"
          placeholder="搜索"
          aria-label="搜索聊天"
        />
      </label>
      <button
        type="button"
        class="tg-add-btn"
        title="新建或加入群聊"
        aria-label="新建或加入群聊"
        @click="$emit('create-group')"
      >
        <Plus :size="19" :stroke-width="1.8" />
      </button>
    </div>

    <div class="tg-tabs" role="tablist" aria-label="会话分类">
      <button
        v-for="[id, label] in filterTabs"
        :key="id"
        type="button"
        role="tab"
        :aria-selected="filterTab === id"
        :class="{ active: filterTab === id }"
        @click="filterTab = id"
      >
        <span>{{ label }}</span>
      </button>
    </div>

    <p v-if="['connecting', 'disconnected'].includes(connection)" class="tg-conn" role="status">
      <span>{{ connection === "connecting" ? "正在连接…" : "连接已断开" }}</span>
      <button v-if="connection === 'disconnected'" type="button" @click="$emit('retry')">
        重试
      </button>
    </p>

    <div class="tg-rows">
      <p v-if="loading" class="tg-empty">
        <LoaderCircle class="inline animate-spin" :size="15" /> 正在同步会话
      </p>
      <p v-else-if="!filtered.length" class="tg-empty">
        {{ query.trim() || filterTab !== "all" ? "没有匹配的聊天" : "暂无聊天" }}
      </p>
      <button
        v-for="c in filtered"
        v-else
        :key="c.conversationId"
        type="button"
        class="tg-row"
        :aria-pressed="c.conversationId === activeId"
        @click="$emit('select', c.conversationId)"
      >
        <AppAvatar
          :size="46"
          :uid="c.group?.groupId || c.peerUser?.userId || c.targetId || c.conversationId"
          :src="c.avatar"
          :name="conversationDisplayName(c)"
          :group="Number(c.convType) === ConversationType.GROUP"
        />
        <span class="tg-row-body">
          <span class="tg-row-line">
            <strong class="truncate">{{ conversationDisplayName(c) }}</strong>
            <time>{{ conversationTime(c) }}</time>
          </span>
          <span class="tg-row-line">
            <span class="tg-preview truncate">{{ conversationPreview(c) }}</span>
            <b v-if="c.unread" class="tg-unread">{{ c.unread > 99 ? "99+" : c.unread }}</b>
          </span>
        </span>
      </button>
    </div>
  </section>
</template>

<style scoped>
.tg-list {
  height: 100%;
  display: flex;
  flex-direction: column;
  background: var(--tg-surface);
}

.tg-search-bar {
  flex: none;
  height: var(--tg-header-h);
  padding: 0 10px 0 12px;
  display: flex;
  align-items: center;
  gap: 8px;
}

.tg-search-input {
  flex: 1;
  min-width: 0;
  height: 34px;
  padding: 0 12px;
  border-radius: 17px;
  background: var(--tg-surface-alt);
  border: 1.5px solid transparent;
  display: flex;
  align-items: center;
  gap: 8px;
  color: var(--tg-text-secondary);
}

.tg-search-input:focus-within {
  background: var(--tg-surface);
  border-color: var(--tg-blue);
}

.tg-search-input input {
  flex: 1;
  min-width: 0;
  border: 0;
  outline: 0;
  background: transparent;
  color: var(--tg-text);
  font-size: var(--im-fs-14);
}

.tg-search-input input::placeholder {
  color: var(--tg-text-muted);
}

.tg-add-btn {
  flex: none;
  width: 34px;
  height: 34px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  color: var(--tg-text-secondary);
}

.tg-add-btn:hover {
  background: var(--tg-surface-hover);
  color: var(--tg-text);
}

.tg-tabs {
  flex: none;
  display: flex;
  align-items: stretch;
  height: 36px;
  padding: 0 8px;
  border-bottom: 1px solid var(--tg-border);
}

.tg-tabs button {
  position: relative;
  flex: 1;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: var(--im-fs-13);
  font-weight: 500;
  color: var(--tg-text-secondary);
}

.tg-tabs button:hover {
  background: var(--tg-surface-hover);
  border-radius: 6px 6px 0 0;
}

.tg-tabs button.active {
  color: var(--tg-blue);
}

.tg-tabs button.active::after {
  content: "";
  position: absolute;
  left: 16%;
  right: 16%;
  bottom: 0;
  height: 2.5px;
  border-radius: 2px 2px 0 0;
  background: var(--tg-blue);
}

.tg-conn {
  padding: 6px 12px;
  background: var(--tg-blue-soft);
  color: var(--tg-blue);
  font-size: var(--im-fs-12);
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.tg-conn button {
  font-weight: 600;
  color: var(--tg-blue);
}

.tg-rows {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  padding: 6px;
}

.tg-row {
  width: 100%;
  height: 62px;
  padding: 0 9px;
  border-radius: 10px;
  display: flex;
  align-items: center;
  gap: 10px;
  text-align: left;
}

.tg-row:hover {
  background: var(--tg-surface-hover);
}

.tg-row[aria-pressed="true"] {
  background: var(--tg-blue);
}

.tg-row-body {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
  gap: 3px;
}

.tg-row-line {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

strong {
  font-size: var(--im-fs-14);
  font-weight: 500;
  color: var(--tg-text);
}

time {
  flex: none;
  font-size: var(--im-fs-11);
  color: var(--tg-text-muted);
}

.tg-preview {
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
}

.tg-unread {
  flex: none;
  min-width: 20px;
  height: 20px;
  padding: 0 6px;
  border-radius: 10px;
  background: var(--tg-blue);
  color: #ffffff;
  font-size: 11px;
  font-weight: 600;
  line-height: 20px;
  text-align: center;
}

.tg-row[aria-pressed="true"] strong,
.tg-row[aria-pressed="true"] .tg-preview,
.tg-row[aria-pressed="true"] time {
  color: #ffffff;
}

.tg-row[aria-pressed="true"] .tg-preview,
.tg-row[aria-pressed="true"] time {
  opacity: 0.88;
}

.tg-row[aria-pressed="true"] .tg-unread {
  background: #ffffff;
  color: var(--tg-blue);
}

.tg-empty {
  padding: 28px 16px;
  text-align: center;
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
}
</style>
