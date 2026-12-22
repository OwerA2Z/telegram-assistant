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

api.interceptors.response.use(
  (res) => {
    if (res.data?.success === false) {
      const err = new Error(res.data.message || "请求失败") as ApiBusinessError;
      err.responseData = res.data.data;
      return Promise.reject(err);
    }
    return res;
  },
  (err) => {
    if (err.response?.status === 401) {
      localStorage.removeItem("token");
      localStorage.removeItem("username");
      window.location.href = "/login";
    }
    return Promise.reject(err);
  }
);

export default api;
