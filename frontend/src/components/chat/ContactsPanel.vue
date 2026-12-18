<script setup>
import {
  ArrowLeft,
  Check,
  ChevronDown,
  ChevronRight,
  Copy,
  MessageCircle,
  Search,
  Trash2,
  UserPlus,
  X,
} from "@lucide/vue";
import { computed, reactive, ref, watch } from "vue";
import { messageTips } from "../../utils/messageTips.js";
import BaseModal from "../common/BaseModal.vue";
import AppAvatar from "./AppAvatar.vue";

const props = defineProps({
  loading: Boolean,
  loadError: String,
  processing: String,
  contacts: { type: Array, default: () => [] },
  requests: { type: Array, default: () => [] },
  onAddFriend: { type: Function, default: null },
});

const emit = defineEmits(["open-chat", "handle-request", "delete-friend", "reload"]);

const query = ref("");
const showAdd = ref(false);
const adding = ref(false);
const requestsExpanded = ref(false);
const addForm = reactive({ keyword: "", message: "你好，我想加你为好友" });
const selectedId = ref(null);

watch(
  () => props.requests.length,
  (count) => {
    if (count > 0) requestsExpanded.value = true;
  },
  { immediate: true },
);

const filteredContacts = computed(() => {
  const keyword = query.value.trim().toLowerCase();
  return props.contacts.filter(
    (item) =>
      !keyword ||
      item.name.toLowerCase().includes(keyword) ||
      item.username?.toLowerCase().includes(keyword),
  );
});

const selected = computed(() => props.contacts.find((c) => c.id === selectedId.value));

const submitRequest = async () => {
  if (adding.value || !addForm.keyword.trim()) return;
  adding.value = true;
  try {
    if (typeof props.onAddFriend !== "function") return;
    const succeeded = await props.onAddFriend({ ...addForm });
    if (succeeded === false) return;
    showAdd.value = false;
    addForm.keyword = "";
  } finally {
    adding.value = false;
  }
};

const copyAccount = async (account) => {
  try {
    await navigator.clipboard.writeText(String(account || ""));
    messageTips.success("账号已复制");
  } catch {
    messageTips.error("复制失败");
  }
};
</script>

<template>
  <section class="tg-contacts">
    <aside class="tg-contacts-list" :class="{ chosen: selected }">
      <header class="tg-list-head">
        <h1>联系人</h1>
        <button
          type="button"
          class="tg-add-icon"
          title="添加好友"
          aria-label="添加好友"
          @click="showAdd = true"
        >
          <UserPlus :size="19" :stroke-width="1.8" />
        </button>
      </header>

      <div class="tg-search-wrap">
        <label class="tg-search-input">
          <Search :size="15" :stroke-width="1.8" />
          <input
            v-model="query"
            type="search"
            placeholder="搜索联系人"
            aria-label="搜索联系人"
          />
        </label>
      </div>

      <div class="tg-scroll">
        <button
          type="button"
          class="tg-req-toggle"
          :aria-expanded="requestsExpanded"
          @click="requestsExpanded = !requestsExpanded"
        >
          <component :is="requestsExpanded ? ChevronDown : ChevronRight" :size="16" />
          <span>新的好友申请</span>
          <b v-if="requests.length" class="tg-req-count">{{ requests.length }}</b>
        </button>

        <div v-if="requestsExpanded" class="tg-req-list">
          <p v-if="loading" class="tg-tip">正在加载…</p>
          <p v-else-if="loadError" class="tg-tip">
            {{ loadError }}
            <button type="button" class="tg-link" @click="emit('reload')">重试</button>
          </p>
          <p v-else-if="!requests.length" class="tg-tip">暂无新申请</p>
          <article v-for="r in requests" v-else :key="r.requestId" class="tg-req-row">
            <AppAvatar
              :size="38"
              :uid="r.applicantId || r.applicantUserId"
              :name="r.applicantNickName || '新联系人'"
              :src="r.applicantAvatar"
            />
            <div class="tg-req-meta">
              <strong class="truncate">{{ r.applicantNickName || "新联系人" }}</strong>
              <small class="truncate" :title="r.message">{{ r.message }}</small>
            </div>
            <button
              type="button"
              class="tg-req-btn ok"
              title="同意"
              :disabled="!!processing"
              @click="emit('handle-request', r, true)"
            >
              <Check :size="16" />
            </button>
            <button
              type="button"
              class="tg-req-btn no"
              title="拒绝"
              :disabled="!!processing"
              @click="emit('handle-request', r, false)"
            >
              <X :size="16" />
            </button>
          </article>
        </div>

        <div class="tg-group-label">全部联系人 · {{ filteredContacts.length }}</div>

        <p v-if="!filteredContacts.length" class="tg-tip">
          {{ query ? "没有匹配的联系人" : "暂无联系人" }}
        </p>

        <div v-else class="tg-rows">
          <button
            v-for="c in filteredContacts"
            :key="c.id"
            type="button"
            class="tg-contact-row"
            :aria-pressed="selectedId === c.id"
            @click="selectedId = c.id"
          >
            <AppAvatar :size="42" :uid="c.id" :src="c.avatar" :name="c.name" />
            <span class="tg-contact-meta">
              <strong class="truncate">{{ c.name }}</strong>
              <small v-if="c.online" class="online">在线</small>
              <small v-else-if="c.username && c.username !== c.name" class="truncate">
                {{ c.username }}
              </small>
            </span>
          </button>
        </div>
      </div>
    </aside>

    <div class="tg-detail-stage" :class="{ empty: !selected }">
      <div v-if="selected" class="tg-info-sheet">
        <header class="tg-sheet-head">
          <button type="button" class="tg-back-btn" aria-label="返回" @click="selectedId = null">
            <ArrowLeft :size="19" />
          </button>
          <AppAvatar :size="60" :uid="selected.id" :name="selected.name" :src="selected.avatar" />
          <div class="tg-sheet-title">
            <h2 class="truncate">{{ selected.name }}</h2>
            <span v-if="selected.online" class="online">在线</span>
            <span v-else-if="selected.username">@{{ selected.username }}</span>
          </div>
        </header>

        <div class="tg-sheet-rows">
          <div class="tg-sheet-row">
            <span class="k">账号</span>
            <span class="v">
              <span class="truncate">{{ selected.username || selected.id }}</span>
              <button
                type="button"
                class="tg-copy-btn"
                title="复制账号"
                aria-label="复制账号"
                @click="copyAccount(selected.username || selected.id)"
              >
                <Copy :size="15" />
              </button>
            </span>
          </div>
        </div>

        <div class="tg-sheet-actions">
          <button type="button" class="tg-sheet-btn primary" @click="emit('open-chat', selected)">
            <MessageCircle :size="17" />发送消息
          </button>
          <button
            type="button"
            class="tg-sheet-btn danger"
            @click="emit('delete-friend', { id: selected.id, name: selected.name })"
          >
            <Trash2 :size="17" />删除好友
          </button>
        </div>
      </div>

      <span v-else class="tg-empty-pill">选择联系人查看资料</span>
    </div>

    <BaseModal
      :open="showAdd"
      title="添加好友"
      subtitle="输入对方的手机号或用户名发送申请"
      :width="390"
      :busy="adding"
      @close="showAdd = false"
    >
      <form id="add-friend-form" class="tg-modal-form" @submit.prevent="submitRequest">
        <label class="tg-modal-field">
          <span>手机号或用户名</span>
          <input
            v-model.trim="addForm.keyword"
            required
            autofocus
            placeholder="请输入手机号或用户名"
          />
        </label>
        <label class="tg-modal-field">
          <span>申请留言</span>
          <input v-model.trim="addForm.message" required maxlength="60" />
        </label>
      </form>
      <template #footer>
        <button type="button" class="tg-text-btn" :disabled="adding" @click="showAdd = false">
          取消
        </button>
        <button
          type="submit"
          form="add-friend-form"
          class="tg-text-btn primary"
          :disabled="adding || !addForm.keyword.trim()"
        >
          {{ adding ? "发送中…" : "发送申请" }}
        </button>
      </template>
    </BaseModal>
  </section>
</template>

<style scoped>
.tg-contacts {
  flex: 1;
  min-width: 0;
  height: 100%;
  display: flex;
  background: var(--tg-canvas);
}

.tg-contacts-list {
  flex: 0 0 300px;
  width: 300px;
  height: 100%;
  display: flex;
  flex-direction: column;
  background: var(--tg-surface);
  border-right: 1px solid var(--tg-border);
}

.tg-list-head {
  flex: none;
  height: var(--tg-header-h);
  padding: 0 10px 0 16px;
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.tg-list-head h1 {
  font-size: var(--im-fs-16);
  font-weight: 600;
  color: var(--tg-text);
}

.tg-add-icon {
  width: 34px;
  height: 34px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  color: var(--tg-blue);
}

.tg-add-icon:hover {
  background: var(--tg-blue-soft);
}

.tg-search-wrap {
  flex: none;
  padding: 0 12px 10px;
  border-bottom: 1px solid var(--tg-border);
}

.tg-search-input {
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

.tg-scroll {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
}

.tg-req-toggle {
  width: 100%;
  height: 42px;
  padding: 0 14px;
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: var(--im-fs-13);
  font-weight: 500;
  color: var(--tg-text);
  border-bottom: 1px solid var(--tg-border);
}

.tg-req-toggle:hover {
  background: var(--tg-surface-hover);
}

.tg-req-count {
  margin-left: auto;
  min-width: 19px;
  height: 19px;
  padding: 0 6px;
  border-radius: 10px;
  background: var(--tg-danger);
  color: #ffffff;
  font-size: 11px;
  font-weight: 600;
  line-height: 19px;
  text-align: center;
}

.tg-req-list {
  background: var(--tg-band);
  border-bottom: 1px solid var(--tg-border);
}

.tg-req-row {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 8px 12px;
}

.tg-req-meta {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
}

.tg-req-meta strong {
  font-size: var(--im-fs-13);
  font-weight: 500;
}

.tg-req-meta small {
  font-size: 12px;
  color: var(--tg-text-secondary);
}

.tg-req-btn {
  width: 28px;
  height: 28px;
  border-radius: 50%;
  display: grid;
  place-items: center;
}

.tg-req-btn.ok {
  color: var(--tg-blue);
}

.tg-req-btn.ok:hover {
  background: var(--tg-blue-soft);
}

.tg-req-btn.no {
  color: var(--tg-danger);
}

.tg-req-btn.no:hover {
  background: var(--tg-danger-soft);
}

.tg-group-label {
  padding: 10px 14px 4px;
  font-size: var(--im-fs-12);
  color: var(--tg-text-secondary);
}

.tg-tip {
  padding: 14px;
  text-align: center;
  font-size: var(--im-fs-12);
  color: var(--tg-text-secondary);
}

.tg-link {
  color: var(--tg-blue);
  margin-left: 4px;
}

.tg-rows {
  padding: 4px 6px;
}

.tg-contact-row {
  width: 100%;
  height: 56px;
  padding: 0 9px;
  border-radius: 10px;
  display: flex;
  align-items: center;
  gap: 10px;
  text-align: left;
}

.tg-contact-row:hover {
  background: var(--tg-surface-hover);
}

.tg-contact-row[aria-pressed="true"] {
  background: var(--tg-blue);
}

.tg-contact-meta {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
}

.tg-contact-meta strong {
  font-size: var(--im-fs-14);
  font-weight: 500;
  color: var(--tg-text);
}

.tg-contact-meta small {
  font-size: var(--im-fs-12);
  color: var(--tg-text-secondary);
}

.tg-contact-meta small.online {
  color: var(--tg-online);
}

.tg-contact-row[aria-pressed="true"] strong,
.tg-contact-row[aria-pressed="true"] small {
  color: #ffffff !important;
}

.tg-detail-stage {
  flex: 1;
  min-width: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 24px;
  overflow: auto;
}

.tg-info-sheet {
  width: 100%;
  max-width: 400px;
  background: var(--tg-surface);
  border-radius: 10px;
  box-shadow: var(--tg-bubble-shadow);
  overflow: hidden;
}

.tg-sheet-head {
  display: flex;
  align-items: center;
  gap: 14px;
  padding: 20px;
  border-bottom: 1px solid var(--tg-border);
}

.tg-back-btn {
  display: none;
}

.tg-sheet-title {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
  gap: 3px;
}

.tg-sheet-title h2 {
  font-size: var(--im-fs-18);
  font-weight: 600;
}

.tg-sheet-title span {
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
}

.tg-sheet-title span.online {
  color: var(--tg-online);
}

.tg-sheet-rows {
  padding: 4px 20px;
  border-bottom: 1px solid var(--tg-border);
}

.tg-sheet-row {
  height: 44px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  font-size: var(--im-fs-14);
}

.tg-sheet-row .k {
  color: var(--tg-text-secondary);
}

.tg-sheet-row .v {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
}

.tg-copy-btn {
  width: 28px;
  height: 28px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  color: var(--tg-text-secondary);
}

.tg-copy-btn:hover {
  background: var(--tg-surface-hover);
  color: var(--tg-blue);
}

.tg-sheet-actions {
  padding: 8px 0;
}

.tg-sheet-btn {
  width: 100%;
  height: 44px;
  padding: 0 20px;
  display: flex;
  align-items: center;
  gap: 14px;
  font-size: var(--im-fs-14);
  font-weight: 500;
}

.tg-sheet-btn:hover {
  background: var(--tg-surface-hover);
}

.tg-sheet-btn.primary {
  color: var(--tg-blue);
}

.tg-sheet-btn.danger {
  color: var(--tg-danger);
}

.tg-empty-pill {
  padding: 4px 14px;
  border-radius: 999px;
  background: var(--tg-date-pill-bg);
  color: #ffffff;
  font-size: var(--im-fs-13);
}

.tg-modal-form {
  display: grid;
  gap: 14px;
}

.tg-modal-field {
  display: grid;
  gap: 5px;
}

.tg-modal-field span {
  font-size: var(--im-fs-12);
  color: var(--tg-text-secondary);
}

.tg-modal-field input {
  height: 38px;
  padding: 0 12px;
  border-radius: 8px;
  border: 1px solid var(--tg-border-strong);
  background: var(--tg-surface);
  color: var(--tg-text);
  font-size: var(--im-fs-14);
  outline: 0;
}

.tg-modal-field input:focus {
  border-color: var(--tg-blue);
}

.tg-text-btn {
  height: 34px;
  padding: 0 14px;
  border-radius: 6px;
  font-size: var(--im-fs-14);
  font-weight: 500;
  color: var(--tg-text-secondary);
}

.tg-text-btn:hover {
  background: var(--tg-surface-hover);
}

.tg-text-btn.primary {
  color: var(--tg-blue);
}

.tg-text-btn.primary:hover {
  background: var(--tg-blue-soft);
}

@media (max-width: 767px) {
  .tg-contacts-list {
    flex: 1 1 100%;
    width: 100%;
    border-right: 0;
  }
  .chosen,
  .tg-detail-stage.empty {
    display: none;
  }
  .tg-back-btn {
    display: grid;
    place-items: center;
    width: 34px;
    height: 34px;
    border-radius: 50%;
    color: var(--tg-text-secondary);
  }
}
</style>
