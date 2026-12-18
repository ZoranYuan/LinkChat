<script setup>
import { LoaderCircle, MessageCircle, Plus, UserRound, Users } from "@lucide/vue";
import { storeToRefs } from "pinia";
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from "vue";
import { useRouter } from "vue-router";
import AppRail from "../components/chat/AppRail.vue";
import ChatPanel from "../components/chat/ChatPanel.vue";
import ContactsPanel from "../components/chat/ContactsPanel.vue";
import ConversationDetails from "../components/chat/ConversationDetails.vue";
import ConversationList from "../components/chat/ConversationList.vue";
import FriendNoticeBadge from "../components/chat/FriendNoticeBadge.vue";
import GroupAssistantPanel from "../components/chat/GroupAssistantPanel.vue";
import ProfilePanel from "../components/chat/ProfilePanel.vue";
import BaseModal from "../components/common/BaseModal.vue";
import ConfirmDialog from "../components/common/ConfirmDialog.vue";
import { useResponsive } from "../composables/useResponsive.js";
import { ConversationType } from "../constants/conversation.js";
import { useChatStore } from "../modules/chat/chatStore.js";
import { findUserByPhoneOrUsername, getGroupInviteCode } from "../services/http/api.js";
import { messageTips } from "../utils/messageTips.js";

const router = useRouter();
const { isMobile } = useResponsive();
const chatStore = useChatStore();
const { activeConversation, activeMessages } = storeToRefs(chatStore);
const {
  state,
  loadWorkspace,
  updateProfile,
  selectConversation,
  loadOlderMessages,
  sendMessage,
  sendAttachment,
  retryMessage,
  sendMessageRead,
  flushMessageRead,
  clearConversation,
  handleFriendRequest,
  fetchPendingRequests,
  refreshFriends,
  deleteFriend,
  addFriendRequest,
  startConversation,
  createGroup,
  joinGroup,
  retryConnection,
  pauseUpload,
  resumeUpload,
  cancelUpload,
  logout,
} = chatStore;

const activeSection = ref("conversations");
const mobileChatOpen = ref(false);
const groupSidePanel = ref("");
const groupDialogOpen = ref(false);
const groupMode = ref("create");
const groupSubmitting = ref(false);
const clearConfirmOpen = ref(false);
const inviteDialogOpen = ref(false);
const inviteLoading = ref(false);
const inviteCode = ref("");
const inviteGroupName = ref("");

const loadError = ref("");
const groupForm = reactive({ groupName: "", description: "", avatar: "", inviteCode: "" });

const initialize = async () => {
  loadError.value = "";
  try {
    await loadWorkspace();
  } catch (error) {
    loadError.value = error.message;
    messageTips.error({ title: "数据加载失败", message: error.message });
  }
};

const requests = ref([]);
const requestsLoading = ref(false);
const requestsError = ref("");
const processingRequest = ref("");
let requestLoad = 0;

const reloadRequests = async () => {
  const load = ++requestLoad;
  requestsLoading.value = true;
  requestsError.value = "";
  try {
    const rows = await fetchPendingRequests();
    if (load === requestLoad && activeSection.value === "contacts") requests.value = rows;
  } catch (error) {
    if (load === requestLoad) {
      requests.value = [];
      requestsError.value = error.message || "申请列表加载失败";
    }
  } finally {
    if (load === requestLoad) requestsLoading.value = false;
  }
};

watch(activeSection, (section) => {
  if (section !== "contacts") {
    requestLoad++;
    requests.value = [];
    requestsError.value = "";
    requestsLoading.value = false;
  }
});

const deleteTarget = ref(null);
const deleting = ref(false);
const confirmDelete = async () => {
  if (deleting.value || !deleteTarget.value) return;
  deleting.value = true;
  const target = deleteTarget.value;
  const wasActive =
    Number(activeConversation.value?.convType) === ConversationType.PRIVATE_CHAT &&
    activeConversation.value?.targetId === target.id;
  try {
    const refreshed = await deleteFriend(target.id);
    deleteTarget.value = null;
    if (wasActive && !activeConversation.value) {
      groupSidePanel.value = "";
      mobileChatOpen.value = false;
    }
    if (refreshed) messageTips.success("已删除好友");
    else messageTips.warning("好友已删除，列表刷新失败，请稍后刷新");
  } catch (error) {
    messageTips.error(error.message);
  } finally {
    deleting.value = false;
  }
};

const chooseSection = (section) => {
  if (section === "contacts") {
    state.friendNoticeCount = 0;
    void reloadRequests();
    void refreshFriends().catch((error) => messageTips.error(error.message));
  }
  activeSection.value = section;
  mobileChatOpen.value = false;
  groupSidePanel.value = "";
};

const chooseConversation = async (id) => {
  mobileChatOpen.value = true;
  groupSidePanel.value = "";
  try {
    await selectConversation(id);
    groupSidePanel.value = "";
  } catch (error) {
    messageTips.error({ title: "消息加载失败", message: error.message });
  }
};

const handleSend = (text) => {
  try {
    sendMessage(text);
  } catch (error) {
    messageTips.warning(error.message);
  }
};

const handleAttachment = async (file, cType) => {
  try {
    await sendAttachment(file, cType);
  } catch (error) {
    messageTips.error({ title: "发送失败", message: error.message });
  }
};

const handleRetryMessage = async (message) => {
  try {
    await retryMessage(message);
  } catch (error) {
    messageTips.error({ title: "重试失败", message: error.message });
  }
};

const handleContact = async (contact) => {
  try {
    const conversation = await startConversation(contact);
    activeSection.value = "conversations";
    mobileChatOpen.value = true;
    return conversation;
  } catch (error) {
    messageTips.info(error.message);
  }
};

const handleRequest = async (request, accepted) => {
  if (processingRequest.value || requestsLoading.value) return;
  processingRequest.value = request.requestId;
  try {
    await handleFriendRequest(request.requestId, accepted);
    messageTips.success(accepted ? "已同意好友申请" : "已拒绝好友申请");
  } catch (error) {
    messageTips.error(error.message);
  } finally {
    await reloadRequests();
    processingRequest.value = "";
  }
};

const handleAddFriend = async (form) => {
  try {
    const user = await findUserByPhoneOrUsername(form.keyword);
    if (!user?.userId) throw new Error("未找到该用户");
    const result = await addFriendRequest({
      peerUserId: user.userId,
      message: form.message,
    });
    if (Number(result?.status) === 2) {
      await Promise.all([reloadRequests(), loadWorkspace()]);
      messageTips.success("已成为好友");
    } else {
      messageTips.success("好友申请已发送");
    }
    return true;
  } catch (error) {
    messageTips.error(error.message);
    return false;
  }
};

const initializeGroupConversation = async (group) => {
  const conversation = state.conversations.find(
    (item) =>
      item.conversationId === group.conversationId ||
      (Number(item.convType) === ConversationType.GROUP && item.targetId === group.groupId),
  );
  if (!conversation) throw new Error("群聊已处理，但未找到对应会话，请重新加载会话列表。");

  groupDialogOpen.value = false;
  activeSection.value = "conversations";
  mobileChatOpen.value = true;
  groupSidePanel.value = "";
  await selectConversation(conversation.conversationId);
};

const submitGroup = async () => {
  if (groupSubmitting.value) return;
  groupSubmitting.value = true;
  try {
    if (groupMode.value === "create") {
      if (!groupForm.groupName.trim()) throw new Error("请输入群聊名称。");
      const group = await createGroup(groupForm);
      await initializeGroupConversation(group);
      messageTips.success("群聊创建成功");
    } else {
      if (!groupForm.inviteCode.trim()) throw new Error("请输入邀请码。");
      const group = await joinGroup(groupForm.inviteCode);
      await initializeGroupConversation(group);
      messageTips.success("已加入群聊");
    }
  } catch (error) {
    messageTips.error(error.message);
  } finally {
    groupSubmitting.value = false;
  }
};

const confirmClear = async () => {
  try {
    await clearConversation(activeConversation.value.conversationId);
    clearConfirmOpen.value = false;
    groupSidePanel.value = "";
    messageTips.success("本地聊天记录已清空");
  } catch (error) {
    messageTips.error({ title: "清空失败", message: error.message });
  }
};

const handleLogout = () => {
  logout();
  messageTips.success("已退出登录");
  void router.replace("/login");
};

const openDetails = () => {
  groupSidePanel.value = groupSidePanel.value === "details" ? "" : "details";
};

const openGroupAssistant = () => {
  groupSidePanel.value = groupSidePanel.value === "assistant" ? "" : "assistant";
};

const closeGroupSidePanel = () => {
  groupSidePanel.value = "";
};

const createGroupInvite = async () => {
  if (inviteLoading.value) return;
  const conversation = activeConversation.value;
  const groupId = conversation?.group?.groupId || conversation?.targetId;
  if (Number(conversation?.convType) !== ConversationType.GROUP || !groupId) return;

  inviteLoading.value = true;
  try {
    inviteCode.value = await getGroupInviteCode(groupId);
    inviteGroupName.value = conversation.displayName || "群聊";
    inviteDialogOpen.value = true;
  } catch (error) {
    messageTips.error({ title: "邀请码生成失败", message: error.message });
  } finally {
    inviteLoading.value = false;
  }
};

const copyGroupInviteCode = async () => {
  try {
    await navigator.clipboard.writeText(inviteCode.value);
    messageTips.success("邀请码已复制");
  } catch {
    messageTips.error("复制失败，请手动复制邀请码");
  }
};

watch(isMobile, (mobile) => {
  if (mobile && groupSidePanel.value === "details") closeGroupSidePanel();
});

const chatVisible = computed(() =>
  activeSection.value === "conversations" && (!isMobile.value || mobileChatOpen.value),
);
const chatPanel = ref(null);

function canMarkConversationRead(conversationId) {
  return !!conversationId && chatVisible.value &&
    state.activeConversationId === conversationId &&
    !state.historyLoading && !document.hidden && document.hasFocus() &&
    chatPanel.value?.atBottom(conversationId);
}

function checkRead() {
  const id = state.activeConversationId;
  if (!canMarkConversationRead(id)) return;
  // 未确认的本地消息可能排在正式消息的后面。
  const last = activeMessages.value.findLast((message) => Number(message.seq) > 0);
  if (last) sendMessageRead(id, last.seq);
}

watch(chatVisible, (visible) => {
  if (!visible) flushMessageRead(state.activeConversationId);
}, { flush: "sync" });

onMounted(() => {
  window.addEventListener("focus", checkRead);
  document.addEventListener("visibilitychange", checkRead);
  initialize();
});
onBeforeUnmount(() => {
  window.removeEventListener("focus", checkRead);
  document.removeEventListener("visibilitychange", checkRead);
  flushMessageRead(state.activeConversationId);
});
</script>

<template>
  <main class="app-shell">
    <AppRail
      :unread="state.conversations.reduce((sum, c) => sum + Number(c.unread || 0), 0)"
      :friend-notice-count="state.friendNoticeCount"
      :active-section="activeSection"
      :current-user="state.currentUser"
      @select="chooseSection"
      @logout="handleLogout"
    />

    <section class="workspace">
      <aside
        v-if="activeSection === 'conversations'"
        class="list-column"
        :class="{ 'mobile-hidden': mobileChatOpen }"
      >
        <ConversationList
          :conversations="state.conversations"
          :active-id="state.activeConversationId"
          :loading="state.loading"
          :connection="state.connection"
          @select="chooseConversation"
          @retry="retryConnection"
          @create-group="groupDialogOpen = true"
        />
        <div v-if="loadError" class="load-error">
          <strong>暂时无法同步数据</strong>
          <span>{{ loadError }}</span>
          <button type="button" @click="initialize">重新加载</button>
        </div>
      </aside>

      <ContactsPanel
        v-if="activeSection === 'contacts'"
        :contacts="state.contacts"
        :requests="requests"
        :loading="requestsLoading"
        :load-error="requestsError"
        :processing="processingRequest"
        :on-add-friend="handleAddFriend"
        @reload="reloadRequests"
        @delete-friend="deleteTarget = $event"
        @open-chat="handleContact"
        @handle-request="handleRequest"
      />

      <ProfilePanel
        v-if="activeSection === 'profile'"
        :current-user="state.currentUser"
        :save-profile="updateProfile"
        @logout="handleLogout"
      />

      <div
        v-show="chatVisible"
        class="chat-stage"
      >
        <ChatPanel
          ref="chatPanel"
          :visible="chatVisible"
          @check-read="checkRead"
          :conversation="activeConversation"
          :messages="activeMessages"
          :share-loading="inviteLoading"
          :current-user="state.currentUser"
          :connection="state.connection"
          :loading="state.historyLoading"
          :has-more="state.historyHasMore[state.activeConversationId]"
          :mobile="isMobile"
          @back="mobileChatOpen = false"
          @details="openDetails"
          @share-group="createGroupInvite"
          @send="handleSend"
          @attachment="handleAttachment"
          @retry-message="handleRetryMessage"
          @assistant="openGroupAssistant"
          @pause-upload="pauseUpload"
          @resume-upload="resumeUpload"
          @cancel-upload="cancelUpload"
          @load-older="loadOlderMessages"
        />

        <div
          v-if="groupSidePanel && isMobile"
          class="drawer-backdrop"
          @click="closeGroupSidePanel"
        ></div>

        <Transition name="drawer-slide">
          <div v-if="groupSidePanel" class="side-drawer">
            <ConversationDetails
              v-if="groupSidePanel === 'details'"
              :key="activeConversation?.conversationId"
              :conversation="activeConversation"
              @exit="
                closeGroupSidePanel();
                mobileChatOpen = false;
              "
              @close="closeGroupSidePanel"
              @clear="clearConfirmOpen = true"
              @delete-friend="deleteTarget = $event"
            />
            <GroupAssistantPanel
              v-else-if="
                groupSidePanel === 'assistant' &&
                Number(activeConversation?.convType) === ConversationType.GROUP
              "
              key="group-assistant"
              :conversation="activeConversation"
              @close="closeGroupSidePanel"
            />
          </div>
        </Transition>
      </div>
    </section>

    <nav v-if="!mobileChatOpen" class="mobile-nav" aria-label="移动端导航">
      <button
        type="button"
        :class="{ active: activeSection === 'conversations' }"
        @click="chooseSection('conversations')"
      >
        <MessageCircle :size="20" :stroke-width="1.65" /><span>消息</span>
      </button>
      <button
        type="button"
        :class="{ active: activeSection === 'contacts' }"
        @click="chooseSection('contacts')"
      >
        <span class="mobile-icon-wrap">
          <Users :size="20" :stroke-width="1.65" />
          <FriendNoticeBadge :count="state.friendNoticeCount" />
        </span>
        <span>通讯录</span>
      </button>
      <button
        type="button"
        class="mobile-fab"
        title="新建群聊"
        @click="groupDialogOpen = true"
      >
        <Plus :size="20" />
      </button>
      <button
        type="button"
        :class="{ active: activeSection === 'profile' }"
        @click="chooseSection('profile')"
      >
        <UserRound :size="20" :stroke-width="1.65" /><span>设置</span>
      </button>
    </nav>

    <teleport to="body">
      <Transition name="fade">
        <div v-if="state.loading" class="loading-overlay" role="status" aria-live="polite">
          <div class="loading-box">
            <LoaderCircle class="animate-spin" :size="24" />
            <span>正在加载会话…</span>
          </div>
        </div>
      </Transition>
    </teleport>

    <BaseModal
      :open="inviteDialogOpen"
      title="分享群聊"
      subtitle="将邀请码发送给想邀请的成员"
      :width="380"
      @close="inviteDialogOpen = false"
    >
      <p class="invite-group-name truncate">{{ inviteGroupName }}</p>
      <div class="invite-code-box">
        <code class="truncate">{{ inviteCode }}</code>
        <button type="button" class="btn-primary" @click="copyGroupInviteCode">复制邀请码</button>
      </div>
    </BaseModal>

    <BaseModal
      :open="groupDialogOpen"
      title="群聊"
      subtitle="创建新群聊或使用邀请码加入"
      :width="420"
      :busy="groupSubmitting"
      @close="groupDialogOpen = false"
    >
      <div class="modal-tabs">
        <button
          type="button"
          :class="{ active: groupMode === 'create' }"
          @click="groupMode = 'create'"
        >
          创建群聊
        </button>
        <button
          type="button"
          :class="{ active: groupMode === 'join' }"
          @click="groupMode = 'join'"
        >
          邀请码加入
        </button>
      </div>

      <form id="group-modal-form" class="modal-form" @submit.prevent="submitGroup">
        <template v-if="groupMode === 'create'">
          <label class="modal-field">
            <span>群聊名称</span>
            <input
              v-model.trim="groupForm.groupName"
              maxlength="32"
              placeholder="请输入群聊名称"
            />
          </label>
          <label class="modal-field">
            <span>群聊说明</span>
            <textarea
              v-model.trim="groupForm.description"
              rows="3"
              maxlength="120"
              placeholder="简要说明群聊用途（选填）"
            ></textarea>
          </label>
        </template>
        <label v-else class="modal-field">
          <span>邀请码</span>
          <input v-model.trim="groupForm.inviteCode" placeholder="请输入群聊邀请码" />
        </label>
      </form>

      <template #footer>
        <button
          type="button"
          class="btn-secondary"
          :disabled="groupSubmitting"
          @click="groupDialogOpen = false"
        >
          取消
        </button>
        <button
          type="submit"
          form="group-modal-form"
          class="btn-primary"
          :disabled="groupSubmitting"
        >
          {{ groupSubmitting ? "处理中…" : groupMode === "create" ? "创建" : "加入" }}
        </button>
      </template>
    </BaseModal>

    <ConfirmDialog
      :open="!!deleteTarget"
      title="删除好友"
      confirm-label="删除好友"
      :description="
        '确定删除好友「' +
        (deleteTarget?.name || '') +
        '」吗？双方将无法继续私聊，历史消息会保留。'
      "
      :loading="deleting"
      @cancel="deleteTarget = null"
      @confirm="confirmDelete"
    />
    <ConfirmDialog
      v-model:open="clearConfirmOpen"
      title="清空聊天记录"
      description="仅清除当前浏览器中已加载的消息，不会删除服务端历史记录。"
      confirm-label="确认清空"
      @confirm="confirmClear"
    />
  </main>
</template>

<style scoped>
.app-shell {
  display: flex;
  width: 100vw;
  height: 100dvh;
  overflow: hidden;
  background: var(--tg-surface);
}

.workspace {
  position: relative;
  flex: 1;
  min-width: 0;
  min-height: 0;
  display: flex;
  overflow: hidden;
  background: var(--tg-surface);
}

.list-column {
  position: relative;
  flex: 0 0 300px;
  width: 300px;
  min-width: 0;
  height: 100%;
  overflow: hidden;
  background: var(--tg-surface);
  border-right: 1px solid var(--tg-border);
}

.load-error {
  position: absolute;
  inset: 10px 10px auto;
  z-index: 10;
  display: grid;
  gap: 4px;
  padding: 10px 12px;
  border-radius: 8px;
  background: var(--tg-danger-soft);
  color: var(--tg-danger);
  font-size: var(--im-fs-13);
}

.load-error button {
  width: fit-content;
  color: var(--tg-blue);
  font-weight: 500;
}

.chat-stage {
  flex: 1;
  min-width: 0;
  min-height: 0;
  height: 100%;
  display: flex;
  overflow: hidden;
}

.side-drawer {
  flex: 0 0 320px;
  width: 320px;
  min-width: 0;
  height: 100%;
  display: flex;
  overflow: hidden;
  background: var(--tg-surface);
  border-left: 1px solid var(--tg-border);
}

.drawer-backdrop {
  position: fixed;
  inset: 0;
  z-index: 44;
  background: rgba(15, 23, 42, 0.28);
}

.drawer-slide-enter-active,
.drawer-slide-leave-active {
  transition:
    opacity 150ms var(--ease-ui),
    transform 160ms var(--ease-ui);
}

.drawer-slide-enter-from,
.drawer-slide-leave-to {
  opacity: 0;
  transform: translateX(12px);
}

.loading-overlay {
  position: fixed;
  inset: 0;
  z-index: 90;
  display: grid;
  place-items: center;
  background: rgba(249, 250, 251, 0.72);
  backdrop-filter: blur(2px);
}

.loading-box {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 10px;
  color: var(--tg-blue);
  font-size: var(--im-fs-13);
}

.loading-box span {
  color: var(--tg-text-secondary);
}

.invite-group-name {
  margin-bottom: 10px;
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
}

.invite-code-box {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 8px 8px 8px 12px;
  border-radius: 8px;
  background: var(--tg-blue-soft);
}

.invite-code-box code {
  flex: 1;
  min-width: 0;
  font-size: var(--im-fs-16);
  font-weight: 600;
  letter-spacing: 0.12em;
  color: var(--tg-blue);
}

.modal-tabs {
  display: flex;
  border-bottom: 1px solid var(--tg-border);
  margin-bottom: 14px;
}

.modal-tabs button {
  flex: 1;
  height: 36px;
  font-size: var(--im-fs-13);
  font-weight: 500;
  color: var(--tg-text-secondary);
  border-bottom: 2px solid transparent;
}

.modal-tabs button.active {
  color: var(--tg-blue);
  border-bottom-color: var(--tg-blue);
}

.modal-form {
  display: grid;
  gap: 14px;
}

.modal-field {
  display: grid;
  gap: 5px;
}

.modal-field span {
  font-size: var(--im-fs-12);
  color: var(--tg-text-secondary);
}

.modal-field input,
.modal-field textarea {
  width: 100%;
  border-radius: 8px;
  border: 1px solid var(--tg-border-strong);
  background: var(--tg-surface);
  color: var(--tg-text);
  font-size: var(--im-fs-14);
  outline: none;
}

.modal-field input {
  height: 38px;
  padding: 0 12px;
}

.modal-field textarea {
  padding: 8px 12px;
  resize: vertical;
}

.modal-field input:focus,
.modal-field textarea:focus {
  border-color: var(--tg-blue);
}

.btn-primary,
.btn-secondary {
  height: 34px;
  padding: 0 14px;
  border-radius: 6px;
  font-size: var(--im-fs-14);
  font-weight: 500;
  white-space: nowrap;
}

.btn-primary {
  background: var(--tg-blue);
  color: #ffffff;
}

.btn-primary:hover:enabled {
  background: var(--tg-blue-hover);
}

.btn-secondary {
  color: var(--tg-text-secondary);
}

.btn-secondary:hover {
  background: var(--tg-surface-hover);
  color: var(--tg-text);
}

.mobile-nav {
  display: none;
}

@media (max-width: 1150px) {
  .side-drawer {
    position: absolute;
    inset: 0 0 0 auto;
    z-index: 45;
  }
}

@media (max-width: 767px) {
  .workspace {
    display: block;
    padding-bottom: 62px;
  }
  .list-column {
    width: 100%;
    border-right: 0;
  }
  .list-column.mobile-hidden {
    display: none;
  }
  .side-drawer {
    position: fixed;
    inset: 0;
    width: 100%;
    border: 0;
  }
  .mobile-nav {
    position: fixed;
    left: 0;
    right: 0;
    bottom: 0;
    z-index: 30;
    height: 62px;
    padding: 0 16px env(safe-area-inset-bottom);
    display: flex;
    align-items: center;
    justify-content: space-around;
    background: var(--bg-card);
    border-top: 1px solid var(--border-hairline);
  }
  .mobile-nav button {
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 3px;
    font-size: 11px;
    color: var(--text-secondary);
  }
  .mobile-nav button.active {
    color: var(--brand-600);
  }
  .mobile-icon-wrap {
    position: relative;
  }
  .mobile-fab {
    width: 40px;
    height: 40px;
    border-radius: 50%;
    justify-content: center;
    background: var(--brand-600) !important;
    color: #ffffff !important;
  }
}
</style>
