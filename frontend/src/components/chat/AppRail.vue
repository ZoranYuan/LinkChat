<script setup>
import { LogOut, MessageCircle, Moon, Settings, Sun, Users } from "@lucide/vue";
import { useTheme } from "../../composables/useTheme.js";
import AppAvatar from "./AppAvatar.vue";
import BrandMark from "./BrandMark.vue";
import FriendNoticeBadge from "./FriendNoticeBadge.vue";

defineProps({
  unread: Number,
  friendNoticeCount: Number,
  activeSection: { type: String, required: true },
  currentUser: { type: Object, required: true },
});

defineEmits(["select", "logout"]);

const { theme, toggle } = useTheme();

const items = [
  ["conversations", "聊天", MessageCircle],
  ["contacts", "联系人", Users],
  ["profile", "设置", Settings],
];
</script>

<template>
  <aside class="tg-rail">
    <div class="tg-rail-brand" title="LinkChat">
      <BrandMark :size="30" />
    </div>

    <nav aria-label="主要导航">
      <button
        v-for="[id, label, icon] in items"
        :key="id"
        type="button"
        class="tg-rail-item"
        :aria-label="label"
        :aria-current="activeSection === id ? 'page' : undefined"
        @click="$emit('select', id)"
      >
        <span class="tg-rail-icon">
          <component :is="icon" :size="21" :stroke-width="1.7" />
          <FriendNoticeBadge v-if="id === 'contacts'" :count="friendNoticeCount" />
          <b v-if="id === 'conversations' && unread" class="tg-rail-badge">
            {{ unread > 99 ? "99+" : unread }}
          </b>
        </span>
        <span class="tg-rail-label">{{ label }}</span>
      </button>
    </nav>

    <div class="tg-rail-bottom">
      <button
        type="button"
        class="tg-util-btn"
        :title="theme === 'dark' ? '浅色模式' : '夜间模式'"
        :aria-label="theme === 'dark' ? '浅色模式' : '夜间模式'"
        @click="toggle"
      >
        <component :is="theme === 'dark' ? Sun : Moon" :size="19" :stroke-width="1.7" />
      </button>
      <button
        type="button"
        class="tg-util-btn"
        title="退出登录"
        aria-label="退出登录"
        @click="$emit('logout')"
      >
        <LogOut :size="19" :stroke-width="1.7" />
      </button>
      <button
        type="button"
        class="tg-avatar-btn"
        title="个人设置"
        aria-label="个人设置"
        @click="$emit('select', 'profile')"
      >
        <AppAvatar
          :size="32"
          :uid="currentUser.userId"
          :src="currentUser.avatar"
          :name="currentUser.nickName || currentUser.name || currentUser.username"
        />
      </button>
    </div>
  </aside>
</template>

<style scoped>
.tg-rail {
  flex: 0 0 66px;
  width: 66px;
  display: flex;
  flex-direction: column;
  align-items: center;
  padding: 12px 0 14px;
  background: var(--tg-rail-bg);
  border-right: 1px solid var(--tg-border);
  color: var(--tg-rail-icon);
  user-select: none;
}

.tg-rail-brand {
  margin-bottom: 14px;
}

nav {
  width: 100%;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 4px;
  margin-bottom: auto;
}

.tg-rail-item {
  width: 54px;
  padding: 8px 0 6px;
  border-radius: 10px;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 3px;
  color: var(--tg-rail-icon);
}

.tg-rail-item:hover {
  background: var(--tg-surface-hover);
  color: var(--tg-text);
}

.tg-rail-item[aria-current="page"] {
  background: var(--tg-rail-active-bg);
  color: var(--tg-rail-active);
}

.tg-rail-icon {
  position: relative;
  display: inline-flex;
}

.tg-rail-label {
  font-size: 11px;
  line-height: 1.1;
  font-weight: 500;
}

.tg-rail-badge {
  position: absolute;
  top: -5px;
  right: -9px;
  min-width: 16px;
  height: 16px;
  padding: 0 4px;
  border-radius: 999px;
  background: var(--tg-blue);
  color: #ffffff;
  font-size: 10px;
  font-weight: 600;
  line-height: 16px;
  text-align: center;
}

.tg-rail-bottom {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 8px;
}

.tg-util-btn {
  width: 36px;
  height: 36px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  color: var(--tg-rail-icon);
}

.tg-util-btn:hover {
  background: var(--tg-surface-hover);
  color: var(--tg-text);
}

.tg-avatar-btn {
  margin-top: 2px;
  border-radius: 50%;
}

@media (max-width: 767px) {
  .tg-rail {
    display: none;
  }
}
</style>
