<script setup>
defineProps({ count: { type: Number, required: true } });
</script>

<template>
  <span v-if="count > 0" class="friend-notice" :aria-label="count + ' 条新好友申请通知'">
    {{ count > 99 ? "99+" : count }}
  </span>
</template>

<style scoped>
.friend-notice {
  position: absolute;
  top: -4px;
  right: -4px;
  min-width: 16px;
  height: 16px;
  padding: 0 4px;
  border-radius: 999px;
  background: var(--tg-danger);
  color: #ffffff;
  font-size: 10px;
  font-weight: 600;
  line-height: 16px;
  text-align: center;
  pointer-events: none;
}
</style>
