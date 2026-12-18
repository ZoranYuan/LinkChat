<script setup>
import { LoaderCircle, LogOut, Moon, Palette, ShieldCheck, Sun, UserRound } from "@lucide/vue";
import { computed, reactive, ref, watch } from "vue";
import { FONT_SCALE_MAX, FONT_SCALE_MIN, useFontScale } from "../../composables/useFontScale.js";
import { useTheme } from "../../composables/useTheme.js";
import { messageTips } from "../../utils/messageTips.js";
import AppAvatar from "./AppAvatar.vue";

const props = defineProps({
  currentUser: { type: Object, required: true },
  saveProfile: { type: Function, required: true },
});
const emit = defineEmits(["logout"]);

const activeNav = ref("profile");
const saving = ref(false);
const errorMessage = ref("");
const form = reactive({ username: "", nickName: "", avatar: "" });

const sectionProfile = ref(null);
const sectionAppearance = ref(null);
const sectionSecurity = ref(null);

const navItems = [
  ["profile", "个人资料", UserRound],
  ["appearance", "外观与显示", Palette],
  ["security", "账号与退出", ShieldCheck],
];

const scrollToSection = (id) => {
  activeNav.value = id;
  const map = {
    profile: sectionProfile.value,
    appearance: sectionAppearance.value,
    security: sectionSecurity.value,
  };
  map[id]?.scrollIntoView({ behavior: "smooth", block: "start" });
};

const syncForm = (user) => {
  form.username = user?.username || "";
  form.nickName = user?.nickName || "";
  form.avatar = user?.avatar || "";
};

watch(
  () => props.currentUser,
  (user) => syncForm(user),
  { immediate: true },
);

const { fontScale, setScale } = useFontScale();
const { theme, setTheme } = useTheme();

const sizes = [
  ["小", FONT_SCALE_MIN],
  ["标准", 1],
  ["大", FONT_SCALE_MAX],
];

const selectedScale = computed(() =>
  sizes.reduce(
    (closest, item) =>
      Math.abs(item[1] - fontScale.value) < Math.abs(closest - fontScale.value) ? item[1] : closest,
    1,
  ),
);

const isDirty = computed(
  () =>
    form.username.trim() !== (props.currentUser.username || "") ||
    form.nickName.trim() !== (props.currentUser.nickName || ""),
);

const submit = async () => {
  if (!isDirty.value || saving.value) return;
  saving.value = true;
  errorMessage.value = "";
  try {
    await props.saveProfile({
      username: form.username.trim(),
      nickName: form.nickName.trim(),
      avatar: form.avatar.trim(),
    });
    messageTips.success("资料已保存");
  } catch (error) {
    errorMessage.value = error?.message || "资料保存失败";
  } finally {
    saving.value = false;
  }
};
</script>

<template>
  <section class="tg-settings">
    <aside class="tg-settings-nav">
      <header class="tg-nav-head">
        <h1>设置</h1>
      </header>
      <nav aria-label="设置分类">
        <button
          v-for="[id, label, icon] in navItems"
          :key="id"
          type="button"
          :class="{ active: activeNav === id }"
          @click="scrollToSection(id)"
        >
          <component :is="icon" :size="18" :stroke-width="1.75" />
          <span>{{ label }}</span>
        </button>
      </nav>
    </aside>

    <div class="tg-settings-main">
      <div class="tg-settings-inner">
        <section ref="sectionProfile" class="tg-card">
          <div class="tg-card-head">个人资料</div>
          <div class="tg-user-row">
            <AppAvatar
              :size="56"
              :uid="currentUser.userId"
              :name="currentUser.nickName || currentUser.name || currentUser.username"
              :src="currentUser.avatar"
            />
            <div class="tg-user-meta">
              <strong class="truncate">
                {{ currentUser.nickName || currentUser.name || currentUser.username }}
              </strong>
              <span class="truncate">{{ currentUser.username || currentUser.userId }}</span>
            </div>
          </div>

          <form class="tg-form" @submit.prevent="submit">
            <label class="tg-input-row">
              <span>昵称</span>
              <input v-model="form.nickName" maxlength="64" autocomplete="nickname" />
            </label>
            <label class="tg-input-row">
              <span>用户名</span>
              <input v-model="form.username" maxlength="16" autocomplete="username" />
            </label>
            <p v-if="errorMessage" class="tg-err">{{ errorMessage }}</p>
            <div class="tg-form-foot">
              <button type="submit" class="tg-save-btn" :disabled="!isDirty || saving">
                <LoaderCircle v-if="saving" class="animate-spin" :size="15" />
                <span v-else>保存修改</span>
              </button>
            </div>
          </form>
        </section>

        <section ref="sectionAppearance" class="tg-card">
          <div class="tg-card-head">外观与显示</div>
          <div class="tg-opt-row">
            <span>主题</span>
            <div class="tg-seg">
              <button type="button" :aria-pressed="theme === 'light'" @click="setTheme('light')">
                <Sun :size="14" />浅色
              </button>
              <button type="button" :aria-pressed="theme === 'dark'" @click="setTheme('dark')">
                <Moon :size="14" />夜间
              </button>
            </div>
          </div>
          <div class="tg-opt-row">
            <span>字体大小</span>
            <div class="tg-seg">
              <button
                v-for="[label, value] in sizes"
                :key="label"
                type="button"
                :aria-pressed="selectedScale === value"
                @click="setScale(value)"
              >
                {{ label }}
              </button>
            </div>
          </div>
        </section>

        <section ref="sectionSecurity" class="tg-card">
          <div class="tg-card-head">账号</div>
          <button type="button" class="tg-logout-row" @click="emit('logout')">
            <LogOut :size="17" :stroke-width="1.75" />
            <span>退出登录</span>
          </button>
        </section>
      </div>
    </div>
  </section>
</template>

<style scoped>
.tg-settings {
  flex: 1;
  min-width: 0;
  height: 100%;
  display: flex;
  background: var(--tg-band);
}

.tg-settings-nav {
  flex: 0 0 240px;
  width: 240px;
  height: 100%;
  background: var(--tg-surface);
  border-right: 1px solid var(--tg-border);
}

.tg-nav-head {
  height: var(--tg-header-h);
  padding: 0 18px;
  display: flex;
  align-items: center;
  border-bottom: 1px solid var(--tg-border);
}

.tg-nav-head h1 {
  font-size: var(--im-fs-16);
  font-weight: 600;
}

.tg-settings-nav nav {
  padding: 8px;
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.tg-settings-nav button {
  height: 40px;
  padding: 0 12px;
  border-radius: 8px;
  display: flex;
  align-items: center;
  gap: 12px;
  font-size: var(--im-fs-14);
  color: var(--tg-text);
}

.tg-settings-nav button:hover {
  background: var(--tg-surface-hover);
}

.tg-settings-nav button.active {
  background: var(--tg-blue);
  color: #ffffff;
}

.tg-settings-main {
  flex: 1;
  min-width: 0;
  height: 100%;
  overflow-y: auto;
}

.tg-settings-inner {
  max-width: 560px;
  margin: 0 auto;
  padding: 24px 20px 40px;
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.tg-card {
  background: var(--tg-surface);
  border: 1px solid var(--tg-border);
  border-radius: 10px;
  overflow: hidden;
}

.tg-card-head {
  padding: 12px 18px 8px;
  font-size: var(--im-fs-13);
  font-weight: 600;
  color: var(--tg-blue);
}

.tg-user-row {
  display: flex;
  align-items: center;
  gap: 14px;
  padding: 6px 18px 16px;
  border-bottom: 1px solid var(--tg-border);
}

.tg-user-meta {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.tg-user-meta strong {
  font-size: var(--im-fs-16);
  font-weight: 600;
}

.tg-user-meta span {
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
}

.tg-form {
  padding: 12px 18px 16px;
  display: grid;
  gap: 12px;
}

.tg-input-row {
  display: grid;
  gap: 5px;
}

.tg-input-row span {
  font-size: var(--im-fs-12);
  color: var(--tg-text-secondary);
}

.tg-input-row input {
  height: 38px;
  padding: 0 12px;
  border-radius: 8px;
  border: 1px solid var(--tg-border-strong);
  background: var(--tg-surface);
  color: var(--tg-text);
  font-size: var(--im-fs-14);
  outline: 0;
}

.tg-input-row input:focus {
  border-color: var(--tg-blue);
}

.tg-err {
  font-size: var(--im-fs-12);
  color: var(--tg-danger);
}

.tg-form-foot {
  display: flex;
  justify-content: flex-end;
}

.tg-save-btn {
  height: 36px;
  padding: 0 16px;
  border-radius: 8px;
  background: var(--tg-blue);
  color: #ffffff;
  font-size: var(--im-fs-13);
  font-weight: 500;
  display: inline-flex;
  align-items: center;
  justify-content: center;
}

.tg-save-btn:hover:enabled {
  background: var(--tg-blue-hover);
}

.tg-opt-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 12px 18px;
  font-size: var(--im-fs-14);
}

.tg-opt-row + .tg-opt-row {
  border-top: 1px solid var(--tg-border);
}

.tg-seg {
  display: inline-flex;
  gap: 2px;
  padding: 2px;
  border-radius: 8px;
  background: var(--tg-surface-alt);
}

.tg-seg button {
  min-width: 56px;
  height: 30px;
  padding: 0 10px;
  border-radius: 6px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 4px;
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
}

.tg-seg button[aria-pressed="true"] {
  background: var(--tg-surface);
  color: var(--tg-blue);
  font-weight: 500;
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.08);
}

.tg-logout-row {
  width: 100%;
  height: 46px;
  padding: 0 18px;
  display: flex;
  align-items: center;
  gap: 12px;
  font-size: var(--im-fs-14);
  font-weight: 500;
  color: var(--tg-danger);
}

.tg-logout-row:hover {
  background: var(--tg-danger-soft);
}

@media (max-width: 820px) {
  .tg-settings-nav {
    display: none;
  }
}
</style>
