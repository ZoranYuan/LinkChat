<script setup>
defineProps({
  size: { type: Number, default: 32 },
});
</script>

<template>
  <svg
    viewBox="0 0 40 40"
    :width="size"
    :height="size"
    aria-label="LinkChat"
    class="brand-svg"
  >
    <rect width="40" height="40" rx="11" fill="var(--tg-blue)" />
    <path
      d="M11 14.5C11 12.01 13.01 10 15.5 10H23.5C25.99 10 28 12.01 28 14.5V19C28 21.49 25.99 23.5 23.5 23.5H17.6L13 26.8V23.1C11.78 22.25 11 20.73 11 19V14.5Z"
      fill="none"
      stroke="#FFFFFF"
      stroke-width="2.2"
      stroke-linejoin="round"
      stroke-linecap="round"
    />
    <path
      d="M17.5 26.8H23.8L28 29.8V26.4C29.25 25.65 30 24.3 30 22.8V18.5"
      fill="none"
      stroke="#FFFFFF"
      stroke-width="2.2"
      stroke-linejoin="round"
      stroke-linecap="round"
      opacity="0.82"
    />
  </svg>
</template>

<style scoped>
.brand-svg {
  flex: none;
  display: block;
}
</style>
