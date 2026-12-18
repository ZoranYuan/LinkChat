<template>
  <div id="message-host" />
</template>

<style scoped>
#message-host :deep(.el-message) {
  --el-message-bg-color: var(--im-surface);
  --el-message-border-color: var(--im-border);
  --el-message-padding: 10px 14px;
  max-width: min(440px, calc(100vw - 32px));
  border-radius: var(--radius-xl);
  box-shadow: var(--im-shadow-md);
  transition-duration: 160ms;
}
#message-host :deep(.el-message--info) { --el-message-text-color: var(--im-text-muted); }
#message-host :deep(.el-message--success) { --el-message-text-color: var(--im-success); }
#message-host :deep(.el-message--error) { --el-message-text-color: var(--im-danger); }
#message-host :deep(.el-message--warning) { --el-message-text-color: var(--el-color-warning); }
#message-host :deep(.el-message__content) {
  min-width: 0;
  color: var(--im-text);
  font-size: var(--im-fs-14);
  line-height: 1.5;
  overflow-wrap: anywhere;
}
#message-host :deep(.el-message__icon) { flex: none; font-size: 17px; }
@media (prefers-reduced-motion: reduce) {
  #message-host :deep(.el-message) { transition: none; }
}
</style>
