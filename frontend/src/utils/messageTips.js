import { ElMessage } from "element-plus";
import "element-plus/es/components/message/style/css";

function normalizeOptions(input, fallbackType = "info") {
  if (typeof input === "string") input = { message: input };

  const {
    title = "",
    message = "",
    duration = fallbackType === "error" ? 4000 : 3000,
    grouping = true,
    type = fallbackType,
  } = input || {};

  return {
    appendTo: document.getElementById("message-host") || document.body,
    message: title && message && title !== message ? `${title}：${message}` : title || message,
    type,
    duration,
    grouping,
  };
}

function show(input, fallbackType = "info") {
  return ElMessage(normalizeOptions(input, fallbackType));
}

export const messageTips = {
  success(input) {
    return show(input, "success");
  },
  error(input) {
    return show(input, "error");
  },
  warning(input) {
    return show(input, "warning");
  },
  info(input) {
    return show(input, "info");
  },
};
