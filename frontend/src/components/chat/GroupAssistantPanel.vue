<script setup>
import MarkdownIt from "markdown-it";
import { Send, Sparkles, Square, X } from "@lucide/vue";
import { computed, onBeforeUnmount, reactive, ref, watch } from "vue";
import { streamGroupAgent } from "../../services/http/api.js";

const props = defineProps({ conversation: { type: Object, default: null } });
defineEmits(["close"]);

const groupId = computed(
  () => props.conversation?.group?.groupId || props.conversation?.targetId || "",
);
const messages = ref([]);
const question = ref("");
const feed = ref(null);
const thread = ref(null);

watch(
  thread,
  (element, _, onCleanup) => {
    if (!element) return;
    const observer = new ResizeObserver(() => {
      if (feed.value) feed.value.scrollTop = feed.value.scrollHeight;
    });
    observer.observe(element);
    onCleanup(() => observer.disconnect());
  },
  { flush: "post" },
);

const isStreaming = ref(false);
let activeController = null;

const toolLabels = {
  get_unread_messages: "读取未读消息",
  search_messages: "检索群聊消息",
  sync_group_messages: "同步群聊消息",
};

const markdown = new MarkdownIt({ html: false, breaks: true });
markdown.disable("image");

watch(
  () => {
    const last = messages.value.at(-1);
    return [last?.content, last?.activity, last?.error, last?.status, last?.tools.length];
  },
  () => {
    if (feed.value) feed.value.scrollTop = feed.value.scrollHeight;
  },
  { flush: "post" },
);

const stopRequest = () => {
  activeController?.abort();
};

watch(groupId, () => {
  stopRequest();
  activeController = null;
  messages.value = [];
  isStreaming.value = false;
});

onBeforeUnmount(stopRequest);

const runTask = async (body, prompt) => {
  if (!groupId.value || isStreaming.value) return;

  const assistantMessage = reactive({
    role: "assistant",
    content: "",
    status: "streaming",
    activity: "正在连接群聊助手…",
    error: "",
    tools: [],
  });
  if (prompt) messages.value.push({ role: "user", content: prompt });
  messages.value.push(assistantMessage);

  const controller = new AbortController();
  activeController = controller;
  isStreaming.value = true;
  let terminalEventReceived = false;

  try {
    await streamGroupAgent(
      groupId.value,
      body,
      ({ event, data }) => {
        switch (event) {
          case "connected":
            assistantMessage.activity = "助手已连接";
            break;
          case "token":
            assistantMessage.content += String(data.content ?? "");
            assistantMessage.activity = "";
            break;
          case "tool_start": {
            const name = String(data.name ?? "");
            assistantMessage.tools.push({ name, status: "running" });
            assistantMessage.activity = `${toolLabels[name] || name || "工具"}中…`;
            break;
          }
          case "tool_end": {
            const name = String(data.name ?? "");
            const tool = [...assistantMessage.tools]
              .reverse()
              .find((item) => item.name === name && item.status === "running");
            if (tool) tool.status = "done";
            assistantMessage.activity = "正在整理回答…";
            break;
          }
          case "compress":
            assistantMessage.activity = "正在整理较早的对话…";
            break;
          case "completed":
            terminalEventReceived = true;
            assistantMessage.status = "completed";
            assistantMessage.activity = "";
            break;
          case "error":
            terminalEventReceived = true;
            assistantMessage.status = "failed";
            assistantMessage.error = String(data.message ?? "助手处理失败");
            assistantMessage.activity = "";
            break;
        }
      },
      controller.signal,
    );

    if (!terminalEventReceived) {
      assistantMessage.status = "interrupted";
      assistantMessage.activity = "";
      assistantMessage.error = "连接意外结束，本轮回答未完成。";
    }
  } catch (error) {
    if (controller.signal.aborted) {
      assistantMessage.status = "interrupted";
      assistantMessage.activity = "";
      assistantMessage.error = "本轮已停止。";
    } else {
      assistantMessage.status = "failed";
      assistantMessage.activity = "";
      assistantMessage.error = error.message || "群聊助手连接失败";
    }
  } finally {
    if (activeController === controller) {
      activeController = null;
      isStreaming.value = false;
    }
  }
};

const submitQuestion = () => {
  const text = question.value.trim();
  if (!text || isStreaming.value) return;
  question.value = "";
  runTask({ task: "chat", question: text }, text);
};

const submitSummary = () => runTask({ task: "summary" }, "总结群聊未读消息");

const retryMessage = (message) => {
  if (message.role !== "assistant" || message.status === "completed" || isStreaming.value) return;
  const previous = messages.value[messages.value.indexOf(message) - 1];
  if (previous?.role === "user" && previous.content === "总结群聊未读消息") {
    submitSummary();
    return;
  }
  const prompt = previous?.role === "user" ? previous.content : "";
  if (prompt) runTask({ task: "chat", question: prompt }, "");
};
</script>

<template>
  <aside v-if="conversation" class="tg-agent">
    <header class="tg-agent-head">
      <Sparkles :size="18" class="tg-agent-ico" />
      <strong class="truncate">群聊助手</strong>
      <button
        type="button"
        class="tg-summary-link"
        :disabled="isStreaming || !groupId"
        @click="submitSummary"
      >
        总结未读
      </button>
      <button type="button" class="tg-icon-btn" title="关闭" @click="$emit('close')">
        <X :size="19" />
      </button>
    </header>

    <div ref="feed" class="tg-agent-feed">
      <div v-if="messages.length === 0" class="tg-agent-empty">
        <p>可总结「{{ conversation.displayName }}」的未读消息，或直接检索讨论内容。</p>
        <button
          type="button"
          class="tg-primary-btn"
          :disabled="isStreaming || !groupId"
          @click="submitSummary"
        >
          总结群聊未读消息
        </button>
      </div>

      <div v-else ref="thread" class="tg-agent-thread">
        <article v-for="(message, index) in messages" :key="index" class="tg-agent-turn">
          <div v-if="message.role === 'user'" class="tg-agent-user">
            {{ message.content }}
          </div>
          <div v-else class="tg-agent-bot">
            <div v-if="message.tools.length" class="tg-tool-tags">
              <span v-for="(tool, toolIndex) in message.tools" :key="`${tool.name}-${toolIndex}`">
                {{ toolLabels[tool.name] || tool.name
                }}{{ tool.status === "running" ? "中…" : " · 完成" }}
              </span>
            </div>
            <div v-if="message.content" class="tg-md" v-html="markdown.render(message.content)" />
            <p v-else-if="message.status === 'streaming'" class="tg-status">
              {{ message.activity || "正在生成回答…" }}
            </p>
            <p
              v-if="message.status === 'streaming' && message.content && message.activity"
              class="tg-status"
            >
              {{ message.activity }}
            </p>
            <p v-if="message.error" class="tg-err">{{ message.error }}</p>
            <button
              v-if="['failed', 'interrupted'].includes(message.status)"
              type="button"
              class="tg-retry"
              :disabled="isStreaming"
              @click="retryMessage(message)"
            >
              再试一次
            </button>
          </div>
        </article>
      </div>
    </div>

    <form class="tg-agent-input" @submit.prevent="submitQuestion">
      <textarea
        v-model="question"
        rows="1"
        maxlength="2000"
        placeholder="问问群聊助手..."
        :disabled="isStreaming || !groupId"
        @keydown.enter.exact.prevent="submitQuestion"
      ></textarea>
      <button
        v-if="isStreaming"
        type="button"
        class="tg-send-btn stop"
        title="停止"
        @click="stopRequest"
      >
        <Square :size="15" />
      </button>
      <button
        v-else
        type="submit"
        class="tg-send-btn"
        title="发送"
        :disabled="!question.trim() || !groupId"
      >
        <Send :size="18" />
      </button>
    </form>
  </aside>
</template>

<style scoped>
.tg-agent {
  flex: 1 1 auto;
  min-width: 0;
  min-height: 0;
  display: flex;
  flex-direction: column;
  background: var(--tg-surface);
  overflow: hidden;
  overflow-wrap: anywhere;
}

.tg-agent-head {
  flex: none;
  height: var(--tg-header-h);
  padding: 0 10px 0 16px;
  display: flex;
  align-items: center;
  gap: 8px;
  border-bottom: 1px solid var(--tg-border);
}

.tg-agent-ico {
  flex: none;
  color: var(--tg-blue);
}

.tg-agent-head strong {
  flex: 1;
  min-width: 0;
  font-size: var(--im-fs-15);
  font-weight: 600;
}

.tg-summary-link {
  flex: none;
  padding: 4px 8px;
  border-radius: 6px;
  font-size: var(--im-fs-12);
  font-weight: 500;
  color: var(--tg-blue);
}

.tg-summary-link:hover:enabled {
  background: var(--tg-blue-soft);
}

.tg-icon-btn {
  flex: none;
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

.tg-agent-feed {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  padding: 14px;
  background: var(--tg-canvas);
}

.tg-agent-empty {
  padding: 16px;
  border-radius: 10px;
  background: var(--tg-surface);
  box-shadow: var(--tg-bubble-shadow);
  display: grid;
  gap: 12px;
}

.tg-agent-empty p {
  font-size: var(--im-fs-13);
  color: var(--tg-text-secondary);
  line-height: 1.5;
}

.tg-primary-btn {
  height: 36px;
  border-radius: 8px;
  background: var(--tg-blue);
  color: #ffffff;
  font-size: var(--im-fs-13);
  font-weight: 500;
}

.tg-primary-btn:hover:enabled {
  background: var(--tg-blue-hover);
}

.tg-agent-thread {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.tg-agent-turn {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.tg-agent-user {
  align-self: flex-end;
  max-width: 88%;
  padding: 7px 11px;
  border-radius: 12px 12px 4px 12px;
  background: var(--tg-bubble-out);
  box-shadow: var(--tg-bubble-shadow);
  font-size: var(--im-fs-13);
  white-space: pre-wrap;
}

.tg-agent-bot {
  padding: 10px 12px;
  border-radius: 12px 12px 12px 4px;
  background: var(--tg-surface);
  box-shadow: var(--tg-bubble-shadow);
}

.tg-tool-tags {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  margin-bottom: 6px;
}

.tg-tool-tags span {
  padding: 2px 7px;
  border-radius: 999px;
  background: var(--tg-surface-alt);
  color: var(--tg-text-secondary);
  font-size: 11px;
}

.tg-status {
  font-size: var(--im-fs-12);
  color: var(--tg-text-secondary);
}

.tg-err {
  margin-top: 6px;
  font-size: var(--im-fs-12);
  color: var(--tg-danger);
}

.tg-retry {
  margin-top: 6px;
  font-size: var(--im-fs-12);
  font-weight: 500;
  color: var(--tg-blue);
}

.tg-md {
  font-size: var(--im-fs-13);
  line-height: 1.55;
  color: var(--tg-text);
}

.tg-md :deep(* + :is(p, ul, ol, pre, blockquote, h1, h2, h3)) {
  margin-top: 0.6em;
}

.tg-md :deep(ul) {
  list-style: disc;
  padding-left: 1.3em;
}

.tg-md :deep(ol) {
  list-style: decimal;
  padding-left: 1.3em;
}

.tg-md :deep(code) {
  background: var(--tg-surface-alt);
  padding: 0.1em 0.3em;
  border-radius: 4px;
}

.tg-agent-input {
  flex: none;
  min-height: 48px;
  padding: 6px 8px 6px 14px;
  display: flex;
  align-items: flex-end;
  gap: 6px;
  border-top: 1px solid var(--tg-border);
  background: var(--tg-surface);
}

.tg-agent-input textarea {
  flex: 1;
  min-width: 0;
  max-height: 100px;
  padding: 8px 0;
  border: 0;
  outline: 0;
  resize: none;
  background: transparent;
  font-size: var(--im-fs-14);
  line-height: 1.4;
}

.tg-agent-input textarea::placeholder {
  color: var(--tg-text-muted);
}

.tg-send-btn {
  flex: none;
  width: 36px;
  height: 36px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  color: var(--tg-blue);
}

.tg-send-btn:hover:enabled {
  background: var(--tg-blue-soft);
}

.tg-send-btn.stop {
  color: var(--tg-danger);
}
</style>
