<script setup>
import { LogOut, Pencil, RefreshCw, Trash2, UserMinus, X } from "@lucide/vue";
import { computed, onMounted, ref } from "vue";
import { ConversationType } from "../../constants/conversation.js";
import { useChatStore } from "../../modules/chat/chatStore.js";
import { getGroupMembers, kickMember, renameGroup } from "../../services/http/api.js";
import { messageTips } from "../../utils/messageTips.js";
import ConfirmDialog from "../common/ConfirmDialog.vue";
import AppAvatar from "./AppAvatar.vue";

const props = defineProps({ conversation: { type: Object, default: null } });
const emit = defineEmits(["close", "clear", "delete-friend", "exit"]);

const chat = useChatStore();
const groupId =
  Number(props.conversation?.convType) === ConversationType.GROUP
    ? props.conversation.group?.groupId || props.conversation.targetId
    : "";

const roster = ref(null);
const owner = computed(
  () => !!roster.value && roster.value.ownerUserId === chat.state.currentUser.userId,
);
const pending = ref(null);
const busy = ref(false);
const editing = ref(false);
const name = ref("");
const loading = ref(false);
const loadError = ref("");

async function reload() {
  loading.value = true;
  loadError.value = "";
  try {
    const data = await getGroupMembers(groupId);
    roster.value = data;
    name.value = data.groupName;
    chat.syncGroupDetails(groupId, data.groupName, data.members.length);
  } catch (error) {
    roster.value = null;
    loadError.value = error.message || "成员列表加载失败";
  } finally {
    loading.value = false;
  }
}

onMounted(() => {
  if (groupId) void reload();
});

async function saveName() {
  if (!name.value.trim() || busy.value) return;
  busy.value = true;
  try {
    await renameGroup(groupId, name.value.trim());
    editing.value = false;
    messageTips.success("群名已更新");
    await reload();
  } catch (error) {
    messageTips.error(error.message);
  } finally {
    busy.value = false;
  }
}

function ask(member) {
  if (member) {
    pending.value = {
      title: "移出成员",
      label: "移出",
      member,
      text:
        "确定将「" + (member.name || member.userId) + "」移出群聊？对方将无法继续收发群消息。",
    };
  } else {
    pending.value = owner.value
      ? {
          title: "解散群聊",
          label: "解散群聊",
          dissolve: true,
          text:
            "确定解散「" +
            roster.value.groupName +
            "」？所有成员将失去群聊访问权限，操作无法撤销。",
        }
      : {
          title: "退出群聊",
          label: "退出群聊",
          text: "确定退出「" + roster.value.groupName + "」？",
        };
  }
}

async function confirmAction() {
  const action = pending.value;
  if (!action || busy.value) return;
  busy.value = true;
  try {
    if (action.member) {
      await kickMember(groupId, action.member.userId);
      pending.value = null;
      messageTips.success("已移出群成员");
      await reload();
    } else {
      await chat.exitGroup(groupId, action.dissolve);
      pending.value = null;
      emit("exit");
      messageTips.success(action.dissolve ? "群聊已解散" : "已退出群聊");
    }
  } catch (error) {
    messageTips.error(error.message);
  } finally {
    busy.value = false;
  }
}
</script>

<template>
  <aside v-if="conversation" class="tg-drawer">
    <header class="tg-drawer-head">
      <strong>{{ Number(conversation.convType) === ConversationType.GROUP ? "群聊信息" : "用户信息" }}</strong>
      <button type="button" class="tg-icon-btn" title="关闭" @click="$emit('close')">
        <X :size="19" />
      </button>
    </header>

    <div class="tg-drawer-scroll">
      <section class="tg-profile-block">
        <AppAvatar
          :size="62"
          :uid="conversation.group?.groupId || conversation.peerUser?.userId || conversation.targetId"
          :name="conversation.displayName"
          :src="conversation.avatar"
          :group="Number(conversation.convType) === ConversationType.GROUP"
        />
        <div class="tg-profile-meta">
          <strong class="truncate">{{ conversation.displayName || "未命名会话" }}</strong>
          <span>
            {{
              Number(conversation.convType) === ConversationType.GROUP
                ? `${conversation.group?.memberCount || 0} 位成员`
                : "私聊"
            }}
          </span>
        </div>
      </section>

      <div class="tg-band"></div>

      <template v-if="Number(conversation.convType) === ConversationType.GROUP">
        <section class="tg-section">
          <div class="tg-section-head">
            <span>群聊设置</span>
            <button v-if="owner && !editing" type="button" class="tg-link-btn" :disabled="busy" @click="editing = true">
              <Pencil :size="13" />修改群名
            </button>
          </div>
          <form v-if="editing" class="tg-rename-form" @submit.prevent="saveName">
            <input v-model="name" aria-label="群名" maxlength="32" required />
            <button type="submit" class="tg-link-btn" :disabled="busy || !name.trim()">保存</button>
            <button
              type="button"
              class="tg-link-btn muted"
              :disabled="busy"
              @click="
                editing = false;
                name = roster.groupName;
              "
            >
              取消
            </button>
          </form>
          <p v-if="conversation.group?.description" class="tg-desc">
            {{ conversation.group.description }}
          </p>
        </section>

        <div class="tg-band"></div>

        <section class="tg-section">
          <div class="tg-section-head">
            <span>成员 {{ roster ? `(${roster.members.length})` : "" }}</span>
            <button
              v-if="roster"
              type="button"
              class="tg-link-btn"
              :disabled="busy || editing"
              @click="reload"
            >
              <RefreshCw :size="13" />刷新
            </button>
          </div>

          <p v-if="loading" class="tg-muted" role="status">正在加载成员…</p>
          <p v-else-if="loadError" class="tg-muted" role="alert">
            {{ loadError }}
            <button type="button" class="tg-link-btn" @click="reload">重试</button>
          </p>
          <ul v-else-if="roster" class="tg-member-list">
            <li v-for="person in roster.members" :key="person.userId">
              <AppAvatar :size="34" :uid="person.userId" :name="person.name || person.userId" />
              <span class="truncate">{{ person.name || person.userId }}</span>
              <small v-if="person.userId === roster.ownerUserId">群主</small>
              <button
                v-else-if="owner && person.role === 1"
                type="button"
                class="tg-kick-btn"
                :disabled="busy"
                @click="ask(person)"
              >
                移出
              </button>
            </li>
          </ul>
        </section>

        <div class="tg-band"></div>
      </template>

      <section class="tg-actions">
        <button
          v-if="Number(conversation.convType) === ConversationType.PRIVATE_CHAT && conversation.targetId"
          type="button"
          class="tg-action-row danger"
          @click="$emit('delete-friend', { id: conversation.targetId, name: conversation.displayName })"
        >
          <UserMinus :size="18" :stroke-width="1.75" />
          <span>删除好友</span>
        </button>

        <button type="button" class="tg-action-row danger" @click="$emit('clear')">
          <Trash2 :size="18" :stroke-width="1.75" />
          <span>清空本地聊天记录</span>
        </button>

        <button
          v-if="roster"
          type="button"
          class="tg-action-row danger"
          :disabled="busy || loading"
          @click="ask()"
        >
          <LogOut :size="18" :stroke-width="1.75" />
          <span>{{ owner ? "解散群聊" : "退出群聊" }}</span>
        </button>
      </section>
    </div>

    <ConfirmDialog
      :open="!!pending"
      :title="pending?.title"
      :description="pending?.text"
      :confirm-label="pending?.label"
      :loading="busy"
      @cancel="pending = null"
      @confirm="confirmAction"
    />
  </aside>
</template>

<style scoped>
.tg-drawer {
  flex: 1 1 auto;
  min-width: 0;
  min-height: 0;
  display: flex;
  flex-direction: column;
  background: var(--tg-surface);
  overflow: hidden;
}

.tg-drawer-head {
  flex: none;
  height: var(--tg-header-h);
  padding: 0 10px 0 18px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  border-bottom: 1px solid var(--tg-border);
}

.tg-drawer-head strong {
  font-size: var(--im-fs-15);
  font-weight: 600;
  color: var(--tg-text);
}

.tg-icon-btn {
  width: 34px;
  height: 34px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  color: var(--tg-text-secondary);
}

.tg-icon-btn:hover {
  background: var(--tg-surface-hover);
  color: var(--tg-text);
}

.tg-drawer-scroll {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
}

.tg-profile-block {
  display: flex;
  align-items: center;
  gap: 14px;
  padding: 18px;
}

.tg-profile-meta {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
  gap: 3px;
}

.tg-profile-meta strong {
  font-size: var(--im-fs-16);
  font-weight: 600;
  color: var(--tg-text);
}

.tg-profile-meta span {
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
}

.tg-band {
  height: 8px;
  background: var(--tg-band);
  border-top: 1px solid var(--tg-border);
  border-bottom: 1px solid var(--tg-border);
}

.tg-section {
  padding: 14px 18px;
}

.tg-section-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 10px;
  font-size: var(--im-fs-13);
  font-weight: 600;
  color: var(--tg-blue);
}

.tg-link-btn {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: var(--im-fs-12);
  font-weight: 500;
  color: var(--tg-blue);
}

.tg-link-btn.muted {
  color: var(--tg-text-secondary);
}

.tg-rename-form {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 10px;
}

.tg-rename-form input {
  flex: 1;
  min-width: 0;
  height: 32px;
  padding: 0 8px;
  border-radius: 6px;
  border: 1px solid var(--tg-blue);
  background: var(--tg-surface);
  color: var(--tg-text);
  font-size: var(--im-fs-13);
  outline: 0;
}

.tg-desc {
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
  line-height: 1.5;
}

.tg-muted {
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
}

.tg-member-list {
  list-style: none;
  padding: 0;
  display: flex;
  flex-direction: column;
  gap: 2px;
  max-height: 36vh;
  overflow-y: auto;
}

.tg-member-list li {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 6px 4px;
  border-radius: 8px;
}

.tg-member-list li span {
  flex: 1;
  min-width: 0;
  font-size: var(--im-fs-14);
  color: var(--tg-text);
}

.tg-member-list li small {
  font-size: var(--im-fs-12);
  color: var(--tg-blue);
}

.tg-kick-btn {
  font-size: var(--im-fs-12);
  color: var(--tg-danger);
  padding: 3px 8px;
  border-radius: 6px;
}

.tg-kick-btn:hover {
  background: var(--tg-danger-soft);
}

.tg-actions {
  padding: 8px 0;
}

.tg-action-row {
  width: 100%;
  height: 44px;
  padding: 0 18px;
  display: flex;
  align-items: center;
  gap: 14px;
  font-size: var(--im-fs-14);
  text-align: left;
}

.tg-action-row:hover {
  background: var(--tg-surface-hover);
}

.tg-action-row.danger {
  color: var(--tg-danger);
}
</style>
