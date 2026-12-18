<script setup>
import { Plus, Search } from "@lucide/vue";
import { ref, onMounted, onBeforeUnmount } from "vue";
defineProps({ title: String, action: String, placeholder: String });
defineEmits(["add"]);
const query = defineModel();
const field = ref(null);
function shortcut(event) {
  if (
    (event.metaKey || event.ctrlKey) &&
    event.key.toLowerCase() === "k" &&
    field.value?.offsetWidth
  ) {
    event.preventDefault();
    field.value.focus();
  }
}
onMounted(() => window.addEventListener("keydown", shortcut));
onBeforeUnmount(() => window.removeEventListener("keydown", shortcut));
</script>
<template>
  <header>
    <h1>{{ title }}</h1>
    <button type="button" :title="action" :aria-label="action" @click="$emit('add')">
      <Plus :size="18" />
    </button>
  </header>
  <label
    ><Search :size="15" /><input
      ref="field"
      type="search"
      v-model="query"
      :placeholder="placeholder"
      :aria-label="placeholder"
    /><kbd>⌘ K</kbd></label
  >
</template>
<style scoped>
header,
label {
  display: flex;
  align-items: center;
  flex: none;
  justify-content: space-between;
}
header {
  height: 56px;
  padding: 0 14px;
  font-size: var(--im-fs-16);
  font-weight: 600;
}
button {
  display: grid;
  place-items: center;
  width: 28px;
  height: 28px;
  border-radius: 6px;
}
button:hover,
label {
  background: var(--surface-hover);
}
label {
  margin: 0 12px 10px;
  height: 32px;
  border-radius: 6px;
  padding: 0 9px;
  gap: 6px;
  color: var(--text-tertiary);
  font-size: var(--im-fs-13);
}
label:focus-within {
  outline: 1px solid var(--im-primary);
}
input {
  flex: 1;
  min-width: 0;
  color: var(--text-primary);
  outline: none;
}
input::placeholder {
  color: var(--text-tertiary);
}
kbd {
  flex: none;
  white-space: nowrap;
  font: inherit;
  font-size: var(--stamp);
  opacity: 0.75;
}
</style>
