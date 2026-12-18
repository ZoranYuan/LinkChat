<script setup>
import BaseModal from "./BaseModal.vue";

const props = defineProps({
  open: { type: Boolean, default: false },
  title: { type: String, default: "确认操作" },
  description: { type: String, default: "请确认是否继续执行当前操作。" },
  confirmLabel: { type: String, default: "确认" },
  cancelLabel: { type: String, default: "取消" },
  loading: { type: Boolean, default: false },
});

const emit = defineEmits(["update:open", "confirm", "cancel"]);

const closeDialog = () => {
  if (props.loading) return;
  emit("update:open", false);
  emit("cancel");
};
</script>

<template>
  <BaseModal :open="open" :title="title" :width="360" :busy="loading" @close="closeDialog">
    <p class="confirm-desc">{{ description }}</p>
    <template #footer>
      <button type="button" class="tg-text-btn" :disabled="loading" @click="closeDialog">
        {{ cancelLabel }}
      </button>
      <button type="button" class="tg-text-btn danger" :disabled="loading" @click="$emit('confirm')">
        {{ loading ? "处理中…" : confirmLabel }}
      </button>
    </template>
  </BaseModal>
</template>

<style scoped>
.confirm-desc {
  font-size: var(--im-fs-14);
  line-height: 1.5;
  color: var(--tg-text-secondary);
}

.tg-text-btn {
  height: 34px;
  padding: 0 14px;
  border-radius: 6px;
  font-size: var(--im-fs-14);
  font-weight: 500;
  color: var(--tg-blue);
}

.tg-text-btn:hover {
  background: var(--tg-blue-soft);
}

.tg-text-btn.danger {
  color: var(--tg-danger);
}

.tg-text-btn.danger:hover {
  background: var(--tg-danger-soft);
}
</style>
