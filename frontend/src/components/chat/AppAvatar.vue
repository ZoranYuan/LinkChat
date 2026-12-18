<script setup>
import { computed, ref, watch } from "vue";
import { Users } from "@lucide/vue";

const props = defineProps({
  uid: [String, Number],
  name: String,
  src: String,
  group: Boolean,
  size: { type: Number, default: 44 },
});

const broken = ref(false);
watch(
  () => props.src,
  () => (broken.value = false),
);

const bucket = computed(() => {
  let hash = 0;
  for (const char of String(props.uid || props.name || "")) {
    hash = (31 * hash + char.codePointAt(0)) >>> 0;
  }
  return hash % 6;
});
</script>

<template>
  <span
    class="tg-avatar"
    :style="{
      width: size + 'px',
      height: size + 'px',
      backgroundColor: `var(--tg-avatar-${bucket})`,
      fontSize: Math.max(12, Math.round(size * 0.4)) + 'px',
    }"
    aria-hidden="true"
  >
    <img v-if="src && !broken" :src="src" alt="" @error="broken = true" />
    <Users v-else-if="group" :size="Math.round(size * 0.46)" :stroke-width="1.8" />
    <template v-else>{{ Array.from(name || "我")[0] }}</template>
  </span>
</template>

<style scoped>
.tg-avatar {
  flex: none;
  display: grid;
  place-items: center;
  border-radius: 50%;
  overflow: hidden;
  color: #ffffff;
  font-weight: 500;
  user-select: none;
}

img {
  width: 100%;
  height: 100%;
  object-fit: cover;
}
</style>
