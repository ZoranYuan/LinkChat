<script setup>
import { Eye, EyeOff } from "@lucide/vue";
import { computed, reactive, ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import BrandMark from "../components/chat/BrandMark.vue";
import { useChatStore } from "../modules/chat/chatStore.js";
import { messageTips } from "../utils/messageTips.js";

const route = useRoute();
const router = useRouter();
const { authenticate } = useChatStore();

const mode = ref("login");
const showPassword = ref(false);
const submitting = ref(false);
const form = reactive({ account: "", password: "", reconfirmPassword: "", remember: true });
const errors = reactive({ account: "", password: "", reconfirmPassword: "", submit: "" });

const title = computed(() => (mode.value === "login" ? "登录 LinkChat" : "注册 LinkChat"));
const subtitle = computed(() =>
  mode.value === "login" ? "请输入账号和密码以继续使用" : "使用 11 位手机号创建新账号",
);

const validate = () => {
  errors.account =
    mode.value === "register"
      ? /^1\d{10}$/.test(form.account)
        ? ""
        : "注册请输入 11 位手机号"
      : form.account.trim()
        ? ""
        : "请输入手机号或用户名";
  errors.password = form.password.length >= 6 ? "" : "密码至少需要 6 位";
  errors.reconfirmPassword =
    mode.value === "register" && form.reconfirmPassword !== form.password
      ? "两次输入的密码不一致"
      : "";
  errors.submit = "";
  return !errors.account && !errors.password && !errors.reconfirmPassword;
};

const submit = async () => {
  if (submitting.value) return;
  if (!validate()) return;
  submitting.value = true;
  try {
    await authenticate({ mode: mode.value, ...form });
    if (mode.value === "register") {
      messageTips.success("注册成功，请登录");
      mode.value = "login";
      form.password = "";
      form.reconfirmPassword = "";
      return;
    }
    router.replace(typeof route.query.redirect === "string" ? route.query.redirect : "/chat");
  } catch (error) {
    errors.submit = error.message;
    messageTips.error({
      title: mode.value === "login" ? "登录失败" : "注册失败",
      message: error.message,
    });
  } finally {
    submitting.value = false;
  }
};

watch(mode, () => {
  errors.account = "";
  errors.password = "";
  errors.reconfirmPassword = "";
  errors.submit = "";
});
</script>

<template>
  <main class="tg-auth">
    <form class="tg-auth-box" @submit.prevent="submit">
      <div class="tg-auth-logo">
        <BrandMark :size="80" />
      </div>

      <h1>{{ title }}</h1>
      <p class="tg-auth-sub">{{ subtitle }}</p>

      <div class="tg-field">
        <input
          v-model.trim="form.account"
          :type="mode === 'login' ? 'text' : 'tel'"
          autocomplete="username"
          :aria-label="mode === 'login' ? '手机号或用户名' : '手机号'"
          :placeholder="mode === 'login' ? '手机号或用户名' : '11 位手机号'"
        />
        <p v-if="errors.account" class="tg-err">{{ errors.account }}</p>
      </div>

      <div class="tg-field">
        <div class="tg-pwd">
          <input
            v-model="form.password"
            :type="showPassword ? 'text' : 'password'"
            :autocomplete="mode === 'login' ? 'current-password' : 'new-password'"
            aria-label="密码"
            placeholder="密码"
          />
          <button
            type="button"
            class="tg-eye"
            :aria-label="showPassword ? '隐藏密码' : '显示密码'"
            @click="showPassword = !showPassword"
          >
            <component :is="showPassword ? EyeOff : Eye" :size="17" />
          </button>
        </div>
        <p v-if="errors.password" class="tg-err">{{ errors.password }}</p>
      </div>

      <div v-if="mode === 'register'" class="tg-field">
        <input
          v-model="form.reconfirmPassword"
          :type="showPassword ? 'text' : 'password'"
          autocomplete="new-password"
          aria-label="确认密码"
          placeholder="确认密码"
        />
        <p v-if="errors.reconfirmPassword" class="tg-err">{{ errors.reconfirmPassword }}</p>
      </div>

      <label v-if="mode === 'login'" class="tg-check">
        <input v-model="form.remember" type="checkbox" />
        <span>保持登录状态</span>
      </label>

      <p v-if="errors.submit" role="alert" class="tg-err">{{ errors.submit }}</p>

      <button class="tg-submit" type="submit" :disabled="submitting">
        {{ submitting ? "请稍候…" : mode === "login" ? "下一步" : "创建账号" }}
      </button>

      <button
        type="button"
        class="tg-switch"
        :disabled="submitting"
        @click="mode = mode === 'login' ? 'register' : 'login'"
      >
        {{ mode === "login" ? "还没有账号？创建新账号" : "已有账号？返回登录" }}
      </button>
    </form>
  </main>
</template>

<style scoped>
.tg-auth {
  width: 100vw;
  height: 100dvh;
  display: grid;
  place-items: center;
  padding: 24px;
  background: var(--tg-surface);
  overflow: auto;
}

.tg-auth-box {
  width: 100%;
  max-width: 360px;
  display: flex;
  flex-direction: column;
  align-items: center;
}

.tg-auth-logo {
  margin-bottom: 24px;
}

h1 {
  font-size: var(--im-fs-24);
  font-weight: 600;
  color: var(--tg-text);
  text-align: center;
}

.tg-auth-sub {
  margin: 8px 0 28px;
  font-size: var(--im-fs-14);
  color: var(--tg-text-secondary);
  text-align: center;
}

.tg-field {
  width: 100%;
  margin-bottom: 14px;
}

.tg-field input {
  display: block;
  width: 100%;
  height: 46px;
  padding: 0 14px;
  border-radius: 10px;
  border: 1px solid var(--tg-border-strong);
  background: var(--tg-surface);
  color: var(--tg-text);
  font-size: var(--im-fs-15);
  outline: 0;
}

.tg-field input::placeholder {
  color: var(--tg-text-muted);
}

.tg-field input:focus {
  border-color: var(--tg-blue);
  box-shadow: 0 0 0 1px var(--tg-blue);
}

.tg-pwd {
  position: relative;
}

.tg-pwd input {
  padding-right: 44px;
}

.tg-eye {
  position: absolute;
  right: 4px;
  top: 4px;
  width: 38px;
  height: 38px;
  border-radius: 8px;
  display: grid;
  place-items: center;
  color: var(--tg-text-secondary);
}

.tg-eye:hover {
  color: var(--tg-text);
}

.tg-check {
  align-self: flex-start;
  display: inline-flex;
  align-items: center;
  gap: 8px;
  margin: 2px 0 10px;
  font-size: var(--im-fs-14);
  color: var(--tg-text);
  accent-color: var(--tg-blue);
  cursor: pointer;
}

.tg-err {
  width: 100%;
  margin-top: 5px;
  font-size: var(--im-fs-12);
  color: var(--tg-danger);
}

.tg-submit {
  width: 100%;
  height: 46px;
  margin-top: 10px;
  border-radius: 10px;
  background: var(--tg-blue);
  color: #ffffff;
  font-size: var(--im-fs-15);
  font-weight: 500;
}

.tg-submit:hover:enabled {
  background: var(--tg-blue-hover);
}

.tg-switch {
  margin-top: 16px;
  height: 38px;
  padding: 0 16px;
  border-radius: 8px;
  font-size: var(--im-fs-14);
  font-weight: 500;
  color: var(--tg-blue);
}

.tg-switch:hover {
  background: var(--tg-blue-soft);
}
</style>
