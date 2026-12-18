<script setup>
import { X } from "@lucide/vue";
import { onBeforeUnmount, onMounted } from "vue";

const props = defineProps({
  open: { type: Boolean, default: false },
  title: { type: String, default: "" },
  subtitle: { type: String, default: "" },
  width: { type: Number, default: 390 },
  busy: { type: Boolean, default: false },
});

const emit = defineEmits(["close"]);

const requestClose = () => {
  if (props.busy) return;
  emit("close");
};

const onKeydown = (event) => {
  if (event.key === "Escape" && props.open) requestClose();
};

onMounted(() => window.addEventListener("keydown", onKeydown));
onBeforeUnmount(() => window.removeEventListener("keydown", onKeydown));
</script>

<template>
  <teleport to="body">
    <transition name="tg-modal">
      <div
        v-if="open"
        class="tg-backdrop"
        role="dialog"
        aria-modal="true"
        :aria-label="title"
        @click.self="requestClose"
      >
        <section class="tg-dialog" :style="{ maxWidth: width + 'px' }">
          <header v-if="title" class="tg-dialog-head">
            <div class="tg-dialog-titles">
              <h2>{{ title }}</h2>
              <p v-if="subtitle">{{ subtitle }}</p>
            </div>
            <button
              type="button"
              class="tg-close-btn"
              title="关闭"
              aria-label="关闭"
              :disabled="busy"
              @click="requestClose"
            >
              <X :size="18" />
            </button>
          </header>
          <div class="tg-dialog-body">
            <slot />
          </div>
          <footer v-if="$slots.footer" class="tg-dialog-foot">
            <slot name="footer" />
          </footer>
        </section>
      </div>
    </transition>
  </teleport>
</template>

<style scoped>
.tg-backdrop {
  position: fixed;
  inset: 0;
  z-index: 80;
  display: grid;
  place-items: center;
  padding: 16px;
  background: rgba(0, 0, 0, 0.36);
}

.tg-dialog {
  width: 100%;
  background: var(--tg-surface);
  border-radius: 10px;
  box-shadow: var(--tg-shadow-modal);
  overflow: hidden;
}

.tg-dialog-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
  padding: 18px 20px 12px;
}

.tg-dialog-titles h2 {
  font-size: var(--im-fs-16);
  font-weight: 600;
  color: var(--tg-text);
}

.tg-dialog-titles p {
  margin-top: 3px;
  font-size: var(--im-fs-12);
  color: var(--tg-text-secondary);
}

.tg-close-btn {
  flex: none;
  width: 30px;
  height: 30px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  color: var(--tg-text-secondary);
}

.tg-close-btn:hover {
  background: var(--tg-surface-hover);
  color: var(--tg-text);
}

.tg-dialog-body {
  padding: 4px 20px 18px;
}

.tg-dialog-foot {
  display: flex;
  justify-content: flex-end;
  gap: 8px;
  padding: 10px 16px 14px;
}

.tg-modal-enter-active,
.tg-modal-leave-active {
  transition: opacity 120ms ease;
}

.tg-modal-enter-from,
.tg-modal-leave-to {
  opacity: 0;
}
</style>
