import axios from "axios";

const api = axios.create({
  baseURL: "/",
  timeout: 30000,
});

api.interceptors.request.use((config) => {
  const token = localStorage.getItem("token");
  if (token) {
    config.headers.Authorization = `Bearer ${token}`;
  }
  return config;
});

export interface ApiBusinessError extends Error {
  responseData?: unknown;
}

interface ValidationErrorItem {
  loc?: Array<string | number>;
  msg?: string;
}

interface AxiosLikeError {
  code?: string;
  message?: string;
  request?: unknown;
  response?: {
    status?: number;
    data?: {
      detail?: string | ValidationErrorItem[];
      message?: string;
    };
  };
}

function formatValidationLoc(loc?: Array<string | number>): string {
  if (!Array.isArray(loc) || loc.length === 0) return "";
  // 去掉 FastAPI 默认的 body/query/path 前缀，仅保留业务字段路径
  const parts =
    loc.length > 1 && (loc[0] === "body" || loc[0] === "query" || loc[0] === "path")
      ? loc.slice(1)
      : loc;
  return parts.reduce<string>((acc, part) => {
    if (typeof part === "number") {
      return `${acc}[${part}]`;
    }
    return acc ? `${acc}.${part}` : String(part);
  }, "");
}

/**
 * 统一提取后端业务错误、422 参数校验错误与网络/超时异常的可读文案。
 */
export function extractApiErrorMessage(err: unknown, fallback = "请求失败"): string {
  const maybeErr = err as AxiosLikeError | null | undefined;
  if (!maybeErr) return fallback;

  const responseData = maybeErr.response?.data;
  if (responseData && typeof responseData === "object") {
    const { detail, message: dataMessage } = responseData;
    if (Array.isArray(detail) && detail.length > 0) {
      const msgs = detail
        .map((item) => {
          const cleanMsg = (item?.msg || "").replace(/^Value error,\s*/i, "").trim();
          if (!cleanMsg) return "";
          const fieldPath = formatValidationLoc(item?.loc);
          return fieldPath ? `${fieldPath}: ${cleanMsg}` : cleanMsg;
        })
        .filter(Boolean);
      if (msgs.length > 0) return msgs.join("；");
    }
    if (typeof detail === "string" && detail.trim()) {
      return detail.trim();
    }
    if (typeof dataMessage === "string" && dataMessage.trim()) {
      return dataMessage.trim();
    }
  }

  const rawMsg = typeof maybeErr.message === "string" ? maybeErr.message.trim() : "";

  if (maybeErr.code === "ECONNABORTED" || /timeout/i.test(rawMsg)) {
    return "请求超时，请检查网络连接或稍后重试";
  }

  if (!maybeErr.response && (maybeErr.code === "ERR_NETWORK" || rawMsg === "Network Error" || maybeErr.request)) {
    return "网络连接失败，请检查后端服务是否正常运行或网络是否畅通";
  }

  const status = maybeErr.response?.status;
  if (typeof status === "number") {
    if (status === 401) return "登录状态已失效，请重新登录";
    if (status === 403) return "无权限执行此操作";
    if (status === 404) return "请求的接口或资源不存在";
    if (status === 413) return "提交的数据过大，超出服务端限制";
    if (status >= 500) return `服务端异常（HTTP ${status}），请稍后重试或查看服务日志`;
    return `请求失败（HTTP ${status}）`;
  }

  return rawMsg || fallback;
}

api.interceptors.response.use(
  (res) => {
    if (res.data?.success === false) {
      const msg =
        typeof res.data.message === "string" && res.data.message.trim()
          ? res.data.message.trim()
          : "请求失败";
      const err = new Error(msg) as ApiBusinessError;
      err.responseData = res.data.data;
      return Promise.reject(err);
    }
    return res;
  },
  (err) => {
    if (err?.response?.status === 401) {
      localStorage.removeItem("token");
      localStorage.removeItem("username");
      window.location.href = "/login";
    }
    // 保留原始 AxiosError 结构（response / code 等），仅规范化可读 message
    if (err && typeof err === "object") {
      err.message = extractApiErrorMessage(err, err.message || "请求失败");
    }
    return Promise.reject(err);
  }
);

export default api;
