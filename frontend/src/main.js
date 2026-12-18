import { createPinia } from "pinia";
import { createApp } from "vue";
import App from "./App.vue";
import router from "./router";
import { useTheme } from "./composables/useTheme.js";
import { useFontScale } from "./composables/useFontScale.js";
import "element-plus/theme-chalk/base.css";
import "./styles/main.css";
// 让 Element Plus 组件跟随主题主色
import "./styles/element-theme.css";

// 启动时应用已保存的主题与字号，避免首屏闪烁
useTheme().init();
useFontScale().init();

createApp(App).use(createPinia()).use(router).mount("#app");
